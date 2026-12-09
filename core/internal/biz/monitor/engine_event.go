package biz

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/events"

	"github.com/lanyulei/reborn/backend/kit/workq"

	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	notifyevents "github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 平台自监控事件的派发：评估引擎检测到数据源持续不可用 / 规则持续评估失败（及其恢复）时写
// monitor_engine_event，这里把它派发为 monitor.engine.* 通知事件。

const (
	// enginePagePath 引擎状态页（数据源类事件的详情链接）；规则类事件链接到规则页并打开该规则（前端路由 /monitor/rule?ruleId=）。
	enginePagePath = "/monitor/engine"
	rulePathPrefix = "/monitor/rule?ruleId="
	// engineDedupPrefix / engineGroupPrefix 通知事件的去重键与聚合键前缀。
	engineDedupPrefix = "monitor:engine:"
	engineGroupPrefix = "monitor:engine:"
	// 丢弃原因（记入 last_error）。
	dropEngineUnknownType = "未知的自监控事件类型"
	dropEngineBadDetail   = "事件内容无法解析"
)

// engineEventMeta 各类自监控事件的通知级别与标题前缀。故障类按「严重」，恢复类按「提示」。
var engineEventMeta = map[string]struct {
	severity int32
	title    string
}{
	mc.EventEngineDatasourceDown: {mc.SeverityCritical, "数据源持续不可用"},
	mc.EventEngineDatasourceUp:   {mc.SeverityInfo, "数据源已恢复"},
	mc.EventEngineRuleFailing:    {mc.SeverityCritical, "告警规则持续评估失败"},
	mc.EventEngineRuleRecovered:  {mc.SeverityInfo, "告警规则评估已恢复"},
}

// EngineEvent 自监控事件发件箱的一行（monitor_engine_event，引擎写入、core 派发）。Detail 是
// monitorcontract.EngineEventPayload 的 JSON。
type EngineEvent struct {
	ID       string
	Type     string
	ObjectID string
	DedupKey string
	Detail   []byte
	Attempts int32
}

// EngineEventRepo 自监控事件发件箱仓储。core 只允许改 status / attempts / last_error / done_time。
// 语义同 OutboxRepo：行锁 SKIP LOCKED 领取、失败退避、次数用尽丢弃。
type EngineEventRepo interface {
	// ClaimTx 在事务内领取一条可派发的待派发行（最早入箱的在前）；没有返回 nil。
	ClaimTx(ctx context.Context, tx txrun.Tx, exclude []string) (*EngineEvent, error)
	// FinishTx 在事务内把行置为已派发 / 已丢弃（reason 记入 last_error）。
	FinishTx(ctx context.Context, tx txrun.Tx, id string, status int32, reason string) error
	// Fail 独立语句记一次失败；失败次数达到 monitorcontract.OutboxMaxAttempts 时置为已丢弃并返回 true。
	Fail(ctx context.Context, id, reason string) (dropped bool, err error)
	// SettleRelayedTx 总线消费者处理完一条已发布（OutboxRelayed）的行后置终态；行已不在是空操作。
	SettleRelayedTx(ctx context.Context, tx txrun.Tx, id string, status int32, reason string) error
}

// EventGate 事件总线的消费门闩（由 data 层实现）：处理器在业务事务里先过门闩，重复投递直接按成功处理。
type EventGate interface {
	Consume(ctx context.Context, tx txrun.Tx, consumer, eventID string) (bool, error)
}

// EngineEventUsecase 把自监控事件派发为通知事件（后台循环 monitor-engine-notify）。多实例安全：每行在
// 自己的事务里处理（行锁领取、同事务写通知事件并置为已派发），notify 的去重键是第二道保险。
type EngineEventUsecase struct {
	txm      TxManager
	repo     EngineEventRepo
	audience EngineAudience
	events   EventWriter
	log      *slog.Logger
	siteURL  string
}

// NewEngineEventUsecase new an EngineEventUsecase.
func NewEngineEventUsecase(txm TxManager, repo EngineEventRepo, audience EngineAudience, events EventWriter, logger *slog.Logger,
	c *conf.Monitor,
) (*EngineEventUsecase, error) {
	siteURL, err := normalizeSiteURL(c.GetSiteUrl())
	if err != nil {
		return nil, err
	}
	return &EngineEventUsecase{txm: txm, repo: repo, audience: audience, events: events, log: logger, siteURL: siteURL}, nil
}

// Run 处理一批自监控事件，返回处理（派发或丢弃）的行数。error 的含义同 DispatchUsecase.Run。
func (uc *EngineEventUsecase) Run(ctx context.Context) (int, error) {
	// 收件人一轮只解析一次（按配置的角色取可用用户）；没有待派发的行时不解析。
	var recipients [][]string
	return workq.Drain(ctx, uc.txm.WithinTx, dispatchDrain("monitor engine event dispatch"), workq.RowHandler[EngineEvent, txrun.Tx]{
		Claim: uc.repo.ClaimTx,
		ID:    func(ev *EngineEvent) string { return ev.ID },
		Process: func(ctx context.Context, tx txrun.Tx, ev *EngineEvent) error {
			if recipients == nil {
				var err error
				if recipients, err = uc.resolveAudience(ctx); err != nil {
					return err
				}
			}
			return uc.process(ctx, tx, ev, recipients)
		},
		Fail: uc.fail,
	})
}

func (uc *EngineEventUsecase) fail(ctx context.Context, ev *EngineEvent, cause error) error {
	return workq.RecordFailure(ctx, uc.log, "monitor engine event",
		[]any{"event_id", ev.ID, "type", ev.Type, "object_id", ev.ObjectID, "attempts", ev.Attempts + 1},
		cause, func(ctx context.Context, reason string) (bool, error) { return uc.repo.Fail(ctx, ev.ID, reason) })
}

// process 在事务内派发一行；recipients 为按 maxEventRecipients 分好片的收件人（单个 nil 片 = 不指定）。
// process 轮询循环的一行：写通知事件后置为已派发；不可恢复的行置为已丢弃。
func (uc *EngineEventUsecase) process(ctx context.Context, tx txrun.Tx, ev *EngineEvent, recipients [][]string) error {
	status, reason, err := uc.notify(ctx, tx, ev, recipients)
	if err != nil {
		return err
	}
	return uc.repo.FinishTx(ctx, tx, ev.ID, status, reason)
}

// notify 把一条自监控事件写成通知事件（每个收件人分片一条）。返回该行应置的终态：已派发，或已丢弃及原因
// （不认识的类型、内容不合法——不可恢复，逐条留痕）。
func (uc *EngineEventUsecase) notify(ctx context.Context, tx txrun.Tx, ev *EngineEvent, recipients [][]string) (int32, string, error) {
	drop := func(reason string) (int32, string, error) {
		uc.log.WarnContext(ctx, "monitor engine event dropped", "event_id", ev.ID, "type", ev.Type, "object_id", ev.ObjectID, "reason", reason)
		return mc.OutboxDropped, reason, nil
	}
	meta, ok := engineEventMeta[ev.Type]
	if !ok {
		return drop(dropEngineUnknownType)
	}
	var p mc.EngineEventPayload
	if err := json.Unmarshal(ev.Detail, &p); err != nil {
		return drop(dropEngineBadDetail)
	}
	if p.ObjectID == "" {
		p.ObjectID = ev.ObjectID
	}
	if p.ObjectType == "" {
		p.ObjectType = mc.EngineObjectDatasource
		if ev.Type == mc.EventEngineRuleFailing || ev.Type == mc.EventEngineRuleRecovered {
			p.ObjectType = mc.EngineObjectRule
		}
	}
	p.URL = uc.siteURL + enginePagePath
	if p.ObjectType == mc.EngineObjectRule {
		p.URL = uc.siteURL + rulePathPrefix + p.ObjectID
	}
	body := notifyevents.MonitorEngine{Event: ev.Type, EngineEventPayload: p}
	title := meta.title
	if p.ObjectName != "" {
		title += "：" + p.ObjectName
	}
	title = truncateBytes(truncate(title, maxTitleRunes), maxTitleBytes)
	// 去重键：引擎的 dedup_key 可达 160 字节，超过 notify 的 128 字节上限，取其摘要（稳定、同一次故障同键）。
	sum := sha256.Sum256([]byte(ev.DedupKey))
	dedup := engineDedupPrefix + hex.EncodeToString(sum[:16])
	for i, chunk := range recipients {
		key := dedup
		if i > 0 {
			key += ":" + strconv.Itoa(i)
		}
		if _, err := uc.events.NotifyEvent(ctx, tx, biznotify.Notice{
			BizID: mc.NotifyBizID, Severity: meta.severity, Title: title, Payload: body,
			GroupKey: engineGroupPrefix + strings.ReplaceAll(ev.ObjectID, "-", ""), DedupKey: key, Recipients: chunk,
		}); err != nil {
			return 0, "", err
		}
	}
	return mc.OutboxDone, "", nil
}

// resolveAudience 按配置的角色取可用用户并分片；没有配置收件角色时返回一个空分片（不带收件人写一条，交由
// 通知路由的固定收件人与订阅者）。
func (uc *EngineEventUsecase) resolveAudience(ctx context.Context) ([][]string, error) {
	users, err := uc.audience.UserIDs(ctx)
	if err != nil {
		return nil, fmt.Errorf("resolve engine event audience: %w", err)
	}
	recipients := [][]string{nil}
	if users = uniq(users); len(users) > 0 {
		recipients = slices.Collect(slices.Chunk(users, maxEventRecipients))
	}
	return recipients, nil
}

// EngineEventConsumer 事件总线上 reborn.monitor.engine.event 的消费者（消费者名 core-monitor-engine-event）：
// 监控引擎的 relay 把自监控事件发到总线后，这里在一个事务里过消费门闩、写通知事件、把引擎表上的行置终态。
// 与轮询循环（EngineEventUsecase.Run）互斥靠行状态：relay 发布过的行是 OutboxRelayed，轮询循环只领
// OutboxPending（core 未接入总线时才连带领取 OutboxRelayed）。
type EngineEventConsumer struct {
	uc   *EngineEventUsecase
	gate EventGate

	mu         sync.Mutex
	recipients [][]string
	resolvedAt time.Time
}

// EngineEventConsumerName 消费者（durable）名。
const EngineEventConsumerName = "core-monitor-engine-event"

// audienceTTL 消费者缓存收件人的时长（轮询循环是每轮解析一次；这里按时间）。
const audienceTTL = time.Minute

// NewEngineEventConsumer new an EngineEventConsumer.
func NewEngineEventConsumer(uc *EngineEventUsecase, gate EventGate) *EngineEventConsumer {
	return &EngineEventConsumer{uc: uc, gate: gate}
}

// Handle implements eventbus.Handler。载荷解不出来是永久失败（进死信）；写通知失败按暂时性失败重投。
func (c *EngineEventConsumer) Handle(ctx context.Context, ev *eventbus.Event) error {
	var p events.MonitorEngineEvent
	if err := json.Unmarshal(ev.Payload, &p); err != nil || p.ID == "" || p.Type == "" {
		return fmt.Errorf("%w: monitor engine event payload: %v", eventbus.ErrDrop, err)
	}
	recipients, err := c.audience(ctx)
	if err != nil {
		return err
	}
	row := &EngineEvent{ID: p.ID, Type: p.Type, ObjectID: p.ObjectID, DedupKey: p.DedupKey, Detail: p.Detail}
	return c.uc.txm.WithinTx(ctx, func(tx txrun.Tx) error {
		fresh, err := c.gate.Consume(ctx, tx, EngineEventConsumerName, ev.ID)
		if err != nil {
			return err
		}
		if !fresh {
			return nil
		}
		status, reason, err := c.uc.notify(ctx, tx, row, recipients)
		if err != nil {
			return err
		}
		return c.uc.repo.SettleRelayedTx(ctx, tx, row.ID, status, reason)
	})
}

func (c *EngineEventConsumer) audience(ctx context.Context) ([][]string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.recipients != nil && time.Since(c.resolvedAt) < audienceTTL {
		return c.recipients, nil
	}
	recipients, err := c.uc.resolveAudience(ctx)
	if err != nil {
		return nil, err
	}
	c.recipients, c.resolvedAt = recipients, time.Now()
	return recipients, nil
}
