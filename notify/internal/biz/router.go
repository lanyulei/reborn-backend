package biz

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"time"

	"github.com/lanyulei/reborn/backend/kit/idgen"
)

// RouterTx 是 router 批事务内可用的写原语（data 层以 pgx.Tx 实现）：批内全部
// 写与事件声明同事务，崩溃即整体回滚、事件仍 pending（无租约、零丢失）。
type RouterTx interface {
	// MarkEvents 一批事件终态：publish_state=1 + status（routed/suppressed/failed），
	// 单语句。
	MarkEvents(ctx context.Context, marks []EventMark) error
	// DeferEvent 瞬时错误：publish_attempts+1、next_publish_time 后移，事件仍 pending。
	DeferEvent(ctx context.Context, eventID string, createTime time.Time, next time.Time) error
	// InsertDispatches 批量插入发送任务（next_retry_time=now()，立即可领）。
	InsertDispatches(ctx context.Context, dispatches []*Dispatch) error
	// FailAggregatedEvents 把一个聚合窗口内归入组 (bizID, groupKey) 的全部事件由
	// routed 改标 failed（汇总发不出去时用），返回改标条数。组不保存成员列表，成员由
	// 事件行还原：同 biz + group_key、create_time ≥ since（窗口首事件时刻）、状态
	// routed 且没有自己的 dispatch（走非聚合路由正常下发的同键事件有 dispatch，不受
	// 影响）。
	FailAggregatedEvents(ctx context.Context, bizID, groupKey string, since time.Time) (int64, error)
	// UpsertAggGroups 按排序后的键依次 upsert 聚合组，返回每键当前是否处于抑制期。
	UpsertAggGroups(ctx context.Context, increments []AggIncrement) (map[string]AggVerdict, error)
	// ListSubscribers 事务内解析订阅者。
	ListSubscribers(ctx context.Context, bizID, eventType string) ([]Subscriber, error)
	// LookupUserContacts 按用户 ID 集合取邮箱与手机号（显式收件里的用户 ID；停用 / 已删、或两者都没有的不返回）。
	LookupUserContacts(ctx context.Context, userIDs []string) (map[string]UserContact, error)
}

// EventSource 待处理事件源（PG 骨干：FOR UPDATE SKIP LOCKED 声明一批 pending
// 事件并在同一事务内回调 fn；fn 返回 nil 提交，否则整批回滚）。NATS 骨干实现
// 后续按同接口接入。
type EventSource interface {
	ProcessPending(ctx context.Context, limit int, fn func(ctx context.Context, tx RouterTx, events []*Event) error) (int, error)
}

// EventMark 事件终态标记（批末一次性提交）。
type EventMark struct {
	ID         string
	CreateTime time.Time
	Status     int32
}

// AggIncrement 聚合组一次批内增量（同键事件合并后）。
type AggIncrement struct {
	Key            string // biz|group_key
	BizID          string
	EventType      string
	RouteID        string
	FirstEventID   string
	FirstEventTime time.Time
	Count          int
	Samples        []AggSample
	WindowS        int32
	MaxWindow      time.Duration
}

// AggVerdict upsert 返回：Suppressed=组处于抑制期（事件置 suppressed）。
type AggVerdict struct {
	Suppressed bool
}

// AggKey 聚合组主键 = biz|group_key（varchar(191)）。
func AggKey(bizID, groupKey string) string { return bizID + "|" + groupKey }

// maxAggSamples 聚合样本上限（jsonb 体积受控）。
const maxAggSamples = 20

// maxAggKeyLen notify_agg_group.group_key 的列宽（varchar(191)，按字符计；这里按字节判更保守）。
const maxAggKeyLen = 191

// lazyPayload 一个事件 payload 的按需解码：至多解码一次，选路的 tag_match 与测试事件识别共用
// 结果。此前两处各自无条件 json.Unmarshal（≤32KB），绝大多数事件两者都用不上。
type lazyPayload struct {
	ev      *Event
	obj     map[string]any
	decoded bool
}

func (p *lazyPayload) object() map[string]any {
	if !p.decoded {
		p.obj, p.decoded = p.ev.PayloadObject(), true
	}
	return p.obj
}

// 测试事件标记键在原始 JSON 里的两种可能写法的特征：字面量 "test"，或带 \u 转义的键
// （如 "\u0074est"；其余转义序列解不出字母）。
var (
	testKeyLiteral = []byte(`"test"`)
	unicodeEscape  = []byte(`\u`)
)

// mayCarryTestKey 报告原始 payload 是否可能含顶层键 test：是「解码后有 test 键」的必要条件
// （键要么字面写作 "test"，要么含 \u 转义），不满足即可断定不是测试事件、无需解码。
func mayCarryTestKey(raw []byte) bool {
	return bytes.Contains(raw, testKeyLiteral) || bytes.Contains(raw, unicodeEscape)
}

// testedChannel 连通性测试事件（core 的「渠道连通性测试」直插，payload 恒带 test=true 与被测渠道
// channel_id）要测的渠道；非测试事件返回空串。原始字节不可能含 test 键时不解码。
func testedChannel(p *lazyPayload) string {
	if !mayCarryTestKey(p.ev.Payload) {
		return ""
	}
	obj := p.object()
	if obj == nil {
		return ""
	}
	if t, ok := obj["test"].(bool); !ok || !t {
		return ""
	}
	id, _ := obj["channel_id"].(string)
	return id
}

// onlyTestedChannel 测试事件只保留被测渠道的目标（被测渠道不在命中路由里时结果为空，事件按
// 「无目标」记 failed，可在控制台看到）；非测试事件原样返回。
func onlyTestedChannel(testing string, targets []Target) []Target {
	if testing == "" {
		return targets
	}
	out := make([]Target, 0, len(targets))
	for _, t := range targets {
		if t.ChannelID == testing {
			out = append(out, t)
		}
	}
	return out
}

// RouterOptions router 用例参数。
type RouterOptions struct {
	MaxRouteAttempts int32
	MaxAggWindow     time.Duration
}

// RouterUsecase 路由用例：对声明的一批事件做 静默 → 选路 → 聚合或生成 dispatch
// → 状态门。单事件错误分级（配置错误→failed；瞬时错误→延后重试；DB 错误→
// 整批回滚），不让一条毒事件卡住整批（评审 #2）。
type RouterUsecase struct {
	source EventSource
	cfg    *ConfigCache
	opts   RouterOptions
	log    *slog.Logger
}

// NewRouterUsecase new a RouterUsecase.
func NewRouterUsecase(source EventSource, cfg *ConfigCache, logger *slog.Logger) *RouterUsecase {
	return &RouterUsecase{source: source, cfg: cfg, log: logger, opts: RouterOptions{MaxRouteAttempts: 5, MaxAggWindow: 5 * time.Minute}}
}

// WithOptions 覆盖参数（装配时由 conf 注入）。
func (uc *RouterUsecase) WithOptions(opts RouterOptions) *RouterUsecase {
	if opts.MaxRouteAttempts > 0 {
		uc.opts.MaxRouteAttempts = opts.MaxRouteAttempts
	}
	if opts.MaxAggWindow > 0 {
		uc.opts.MaxAggWindow = opts.MaxAggWindow
	}
	return uc
}

// RouteOnce 声明并处理一批事件；返回处理条数（0 = 空闲）。
func (uc *RouterUsecase) RouteOnce(ctx context.Context, limit int) (int, error) {
	snap := uc.cfg.Current()
	if snap == nil {
		return 0, errors.New("config snapshot not loaded")
	}
	return uc.source.ProcessPending(ctx, limit, func(ctx context.Context, tx RouterTx, events []*Event) error {
		return uc.processBatch(ctx, tx, snap, events)
	})
}

// transientError 标记瞬时错误（订阅者查询失败等）：事件延后重试而非 failed。
type transientError struct{ err error }

func (e transientError) Error() string { return e.err.Error() }
func (e transientError) Unwrap() error { return e.err }

func (uc *RouterUsecase) processBatch(ctx context.Context, tx RouterTx, snap *Snapshot, events []*Event) error {
	now := time.Now().UTC()
	subscriberCache := make(map[string][]Subscriber)
	loadSubscribers := func(bizID, eventType string) ([]Subscriber, error) {
		key := bizID + "\x00" + eventType
		if subs, ok := subscriberCache[key]; ok {
			return subs, nil
		}
		subs, err := tx.ListSubscribers(ctx, bizID, eventType)
		if err != nil {
			return nil, transientError{fmt.Errorf("list subscribers: %w", err)}
		}
		subscriberCache[key] = subs
		return subs, nil
	}

	// 显式收件里的用户 ID 批内一次性解析（评审：避免逐事件查询）。
	var userIDs []string
	for _, ev := range events {
		userIDs = append(userIDs, UserIDs(ev.Recipients)...)
	}
	users := map[string]UserContact{}
	if len(userIDs) > 0 {
		var err error
		if users, err = tx.LookupUserContacts(ctx, userIDs); err != nil {
			return fmt.Errorf("lookup recipient users: %w", err) // DB 级错误：整批回滚重试
		}
	}

	var dispatches []*Dispatch
	aggs := make(map[string]*AggIncrement)
	aggEvents := make(map[string][]*Event)     // key → 本批归入该组的事件（等 upsert 裁决后定状态）
	marks := make([]EventMark, 0, len(events)) // 终态批末单语句提交
	mark := func(ev *Event, status int32) {
		marks = append(marks, EventMark{ID: ev.ID, CreateTime: ev.CreateTime, Status: status})
	}

	for _, ev := range events {
		if snap.Silenced(ev.BizID, ev.EventType, ev.Severity, now) {
			mark(ev, EventStatusSuppressed)
			continue
		}
		payload := lazyPayload{ev: ev}
		route := snap.matchRoute(ev.BizID, ev.EventType, ev.Severity, payload.object)
		if route == nil {
			uc.log.WarnContext(ctx, "event has no matching route", "event_id", ev.ID, "biz", ev.BizID, "event_type", ev.EventType)
			mark(ev, EventStatusFailed)
			continue
		}
		// 连通性测试事件（payload.test=true，带被测渠道 channel_id）只投递被测渠道且不进聚合：否则
		// 命中路由的全部启用渠道都会真实投递——路由绑了通配模式时，测 A 渠道会把测试消息发到别的
		// 群机器人与外部 webhook。
		testing := testedChannel(&payload)
		aggKey := ""
		// 带显式收件人的事件不进聚合：汇总按路由解析目标（固定收件 / 订阅者），组里各条事件自己的收件人不会被
		// 带上——点名发给申请人的结果通知会就此丢失。
		if route.AggregateWindowS > 0 && ev.GroupKey != "" && testing == "" && len(ev.Recipients) == 0 {
			aggKey = AggKey(ev.BizID, ev.GroupKey)
		}
		if len(aggKey) > maxAggKeyLen {
			// 组键 biz|group_key 最长 64+1+128=193，超出 notify_agg_group.group_key 的列宽（191）。
			// 聚合 upsert 会以 22001 让整批路由事务回滚、该事件永远卡在待路由队列最前。这类事件
			// 退化为逐条分发（不聚合），只影响超长键自身。
			uc.log.WarnContext(ctx, "aggregate key exceeds column width, routing without aggregation",
				"event_id", ev.ID, "biz", ev.BizID, "group_key_len", len(ev.GroupKey))
			aggKey = ""
		}
		if aggKey != "" {
			key := aggKey
			inc, ok := aggs[key]
			if !ok {
				inc = &AggIncrement{
					Key: key, BizID: ev.BizID, EventType: ev.EventType, RouteID: route.ID,
					FirstEventID: ev.ID, FirstEventTime: ev.CreateTime,
					WindowS: route.AggregateWindowS, MaxWindow: uc.opts.MaxAggWindow,
				}
				aggs[key] = inc
			}
			inc.Count++
			if len(inc.Samples) < maxAggSamples {
				inc.Samples = append(inc.Samples, AggSample{EventID: ev.ID, Title: ev.Title, Severity: ev.Severity, CreateTime: ev.CreateTime})
			}
			aggEvents[key] = append(aggEvents[key], ev)
			continue
		}
		var subs []Subscriber
		if route.Recipient.Subscription {
			var err error
			if subs, err = loadSubscribers(ev.BizID, ev.EventType); err != nil {
				if derr := uc.deferEvent(ctx, tx, ev, now, err, mark); derr != nil {
					return derr
				}
				continue
			}
		}
		explicit := ClassifyRecipients(ev.Recipients, users)
		if explicit != nil && len(explicit.Unresolved) > 0 {
			uc.log.WarnContext(ctx, "explicit recipients unresolved", "event_id", ev.ID, "recipients", explicit.Unresolved)
		}
		// 测试事件先把路由收窄到被测渠道再解析：短信 / 语音按号码跨渠道去重，先解析再过滤的话，被测渠道排在同类型
		// 渠道后面时它的目标已经被前面的渠道「去重」掉了。
		resolveRoute := route
		if testing != "" {
			narrowed := *route
			narrowed.ChannelIDs = nil
			for _, id := range route.ChannelIDs {
				if id == testing {
					narrowed.ChannelIDs = []string{id}
				}
			}
			resolveRoute = &narrowed
		}
		resolved, invalid := ResolveTargetsReport(snap, resolveRoute, explicit, subs)
		if len(invalid) > 0 {
			uc.log.WarnContext(ctx, "phone recipients skipped: not a valid number", "event_id", ev.ID, "route_id", route.ID, "numbers", invalid)
		}
		targets := onlyTestedChannel(testing, resolved)
		if len(targets) == 0 {
			uc.log.WarnContext(ctx, "route resolved no targets", "event_id", ev.ID, "route_id", route.ID)
			mark(ev, EventStatusFailed)
			continue
		}
		ds, err := buildDispatches(ev.ID, targets, now, nil)
		if err != nil {
			return err
		}
		dispatches = append(dispatches, ds...)
		mark(ev, EventStatusRouted)
	}

	if len(aggs) > 0 {
		keys := make([]string, 0, len(aggs))
		for k := range aggs {
			keys = append(keys, k)
		}
		sort.Strings(keys) // 确定锁序，消除副本间交叉死锁（评审 #1）
		incs := make([]AggIncrement, 0, len(keys))
		for _, k := range keys {
			incs = append(incs, *aggs[k])
		}
		verdicts, err := tx.UpsertAggGroups(ctx, incs)
		if err != nil {
			return err
		}
		for _, k := range keys {
			status := EventStatusRouted
			if verdicts[k].Suppressed {
				status = EventStatusSuppressed
			}
			for _, ev := range aggEvents[k] {
				mark(ev, status)
			}
		}
	}
	if len(dispatches) > 0 {
		if err := tx.InsertDispatches(ctx, dispatches); err != nil {
			return err
		}
	}
	return tx.MarkEvents(ctx, marks)
}

// deferEvent 瞬时错误延后：publish_attempts ≥ 上限转 failed（经 mark 批末提交）。
func (uc *RouterUsecase) deferEvent(ctx context.Context, tx RouterTx, ev *Event, now time.Time, cause error, mark func(*Event, int32)) error {
	if ev.PublishAttempts+1 >= uc.opts.MaxRouteAttempts {
		uc.log.ErrorContext(ctx, "event routing failed after retries", "event_id", ev.ID, "error", cause)
		mark(ev, EventStatusFailed)
		return nil
	}
	shift := min(max(ev.PublishAttempts, 0), 4)
	backoff := time.Duration(1<<shift) * 5 * time.Second // 5s,10s,20s,40s,80s
	uc.log.WarnContext(ctx, "event routing deferred", "event_id", ev.ID, "attempt", ev.PublishAttempts+1, "error", cause)
	return tx.DeferEvent(ctx, ev.ID, ev.CreateTime, now.Add(backoff))
}

// buildDispatches 为目标集合生成发送任务（id UUIDv7，send_key 含 dispatch id）。
func buildDispatches(eventID string, targets []Target, now time.Time, content *DispatchContent) ([]*Dispatch, error) {
	var raw []byte
	if content != nil {
		var err error
		if raw, err = EncodeContent(content); err != nil {
			return nil, fmt.Errorf("encode dispatch content: %w", err)
		}
	}
	out := make([]*Dispatch, 0, len(targets))
	for _, t := range targets {
		id, err := idgen.NewID()
		if err != nil {
			return nil, err
		}
		out = append(out, &Dispatch{
			ID: id, EventID: eventID, ChannelID: t.ChannelID, Recipient: t.Recipient, UserID: t.UserID,
			Content: raw, Status: DispatchPending, Attempts: 0, NextRetryTime: now,
			SendKey: SendKey(eventID, t.ChannelID, t.Recipient, id), CreateTime: now,
		})
	}
	return out, nil
}
