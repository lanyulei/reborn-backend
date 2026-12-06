package biz

import (
	"bytes"
	"context"
	"slices"
	"sort"
	"text/template"
	"time"

	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
)

// 事件流触发器：按游标读某个业务域的事件流（告警事件、新建的工单……），匹配上的事件入队一次运行。
//
// 与故障触发（在故障域的事务里同步入队）不同，事件流的生产方不在 core 的请求路径上（告警由评估引擎写库），所以由后台
// 循环拉取：每个触发器记着自己读到的位置（游标），一个事务里「锁触发器行 → 读游标之后的事件 → 入队 → 推进游标」，
// 多实例安全、事件不漏不重（运行另有去重键兜底）。
//
// 新接一种事件来源只需要：在组合根实现 EventFeed 并登记到 EventFeeds（键即触发器类型），触发器的校验、冷却、模板渲染、
// 入队都是现成的。
const (
	// TriggerAlert 告警触发；TriggerTicket 工单创建触发。
	TriggerAlert  = "alert"
	TriggerTicket = "ticket"
	// feedTriggerBatch 一轮每种来源最多处理的触发器数；feedEventBatch 每个触发器一轮最多读的事件数。
	feedTriggerBatch = 50
	feedEventBatch   = 50
	// minFeedCooldown 事件流触发器的最小冷却：一个触发器一轮（也即一个冷却期内）至多入队一次运行，防告警风暴刷满队列。
	minFeedCooldown = 60
	// feedCatchUpWindow 游标落后超过这么久就不再回放（过期的事件没有处理价值，补跑只会在恢复的瞬间堆一批运行）。
	feedCatchUpWindow = time.Hour
	// feedIdleAdvance 没有新事件时游标停留超过这么久就往前带到「现在 - feedLag」；feedLag 留给事件时间早于提交时间的情况。
	feedIdleAdvance = 10 * time.Minute
	feedLag         = 5 * time.Minute
)

// FeedEvent 事件流里的一个事件（模板渲染的数据）。
type FeedEvent struct {
	// ID 事件标识（运行的锚点 ID）；Time 事件时间（游标）。
	ID   string
	Time time.Time
	// Severity 级别：告警为告警级别（1 提示 – 4 致命），工单为优先级（1–4）；触发器的 severities 过滤按它。
	Severity int32
	// Title 一句话标题；URL 详情页地址（可空）。
	Title string
	URL   string
	// Fields 其余可在模板里用 {{index .Fields "名字"}} 引用的字段（告警的规则名与标签、工单的编号与模板名等）。
	Fields map[string]string
}

// FeedCursor 读取位置：(事件时间, 事件 ID)。
type FeedCursor struct {
	Time time.Time
	ID   string
}

// EventFeed 一种事件来源（组合根按业务域实现）。
type EventFeed interface {
	// After (Time, ID) 严格大于 cursor 的事件，按该序升序，至多 limit 条。
	After(ctx context.Context, cursor FeedCursor, limit int) ([]*FeedEvent, error)
}

// EventFeeds 触发器类型 → 事件来源。nil / 缺某个键 = 该类型不可用（新建这类触发器会被拒绝）。
type EventFeeds map[string]EventFeed

// FeedTrigger 领取到的事件流触发器（行已锁）。Cursor 为 nil 表示还没读过。
type FeedTrigger struct {
	Trigger   Trigger
	AgentName string
	Cursor    *FeedCursor
}

// FeedFire 一个触发器这一轮的结果：新的游标、要入队的运行（至多一个）。
type FeedFire struct {
	Cursor FeedCursor
	Run    *Run
}

// feedKinds 本部署可用的事件流触发器类型（升序，稳定遍历）：登记了来源的业务事件流，加上 Agent 接力（装配了才有）。
func (uc *TriggerUsecase) feedKinds() []string {
	out := make([]string, 0, len(uc.d.Feeds)+1)
	for k, v := range uc.d.Feeds {
		if v != nil {
			out = append(out, k)
		}
	}
	if uc.d.Chain != nil {
		out = append(out, TriggerAgent)
	}
	sort.Strings(out)
	return out
}

// feedSource 一种事件流触发器怎么取事件、怎么判定是否接受、怎么构造运行。业务事件流（告警 / 工单）与 Agent 接力
// 共用同一套「锁行 → 读游标后的事件 → 至多入队一条 → 推进游标」的骨架，差别只在这三处。
type feedSource struct {
	events  func(ctx context.Context, t *Trigger, cursor FeedCursor, limit int) ([]*FeedEvent, error)
	accepts func(t *Trigger, ev *FeedEvent) bool
	build   func(t *Trigger, ev *FeedEvent) (*Run, error)
}

// sourceFor 某种触发器类型的事件来源。
func (uc *TriggerUsecase) sourceFor(kind string) feedSource {
	if kind == TriggerAgent {
		return feedSource{events: uc.chainEvents, accepts: chainAccepts, build: chainRun}
	}
	feed := uc.d.Feeds[kind]
	return feedSource{
		events: func(ctx context.Context, _ *Trigger, cursor FeedCursor, limit int) ([]*FeedEvent, error) {
			return feed.After(ctx, cursor, limit)
		},
		accepts: func(t *Trigger, ev *FeedEvent) bool {
			return len(t.Severities) == 0 || slices.Contains(t.Severities, ev.Severity)
		},
		build: feedRun,
	}
}

// feedRun 由一条业务事件构造运行：提示模板渲染、锚点为该事件。
func feedRun(t *Trigger, ev *FeedEvent) (*Run, error) {
	prompt, err := renderFeedPrompt(t.Prompt, ev)
	if err != nil {
		return nil, err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	return &Run{
		ID: id, AgentID: t.AgentID, TriggerID: t.ID, Kind: t.Kind, Status: RunPending, Prompt: prompt,
		AnchorType: t.Kind, AnchorID: ev.ID, DedupKey: t.Kind + ":" + ev.ID + ":" + t.ID,
	}, nil
}

// FireFeeds 后台循环：各事件来源各处理一轮。返回入队的运行数（n>0 立即续跑）；某个来源出错不影响别的来源，错误合并返回。
func (uc *TriggerUsecase) FireFeeds(ctx context.Context) (int, error) {
	total := 0
	var first error
	for _, kind := range uc.feedKinds() {
		src := uc.sourceFor(kind)
		n, err := uc.d.Repo.FireFeed(ctx, kind, feedTriggerBatch, func(ft *FeedTrigger) (*FeedFire, error) {
			return uc.fireFeed(ctx, src, ft)
		})
		total += n
		if err != nil && first == nil {
			first = err
		}
	}
	return total, first
}

// fireFeed 处理一个触发器：首次只定位（从当前时刻开始，不回放历史）；之后读游标后的事件，推进游标，第一个匹配且不在冷却期
// 内的事件入队一次运行（其余匹配的事件落在冷却期内，跳过）。返回 nil 表示没有新事件、不用更新。
func (uc *TriggerUsecase) fireFeed(ctx context.Context, src feedSource, ft *FeedTrigger) (*FeedFire, error) {
	now := uc.now()
	if ft.Cursor == nil || now.Sub(ft.Cursor.Time) > feedCatchUpWindow {
		// 首次，或游标落后太久（触发器 / Agent 停用了一段时间、循环长时间没跑）：重新定位到现在，不回放。
		return &FeedFire{Cursor: FeedCursor{Time: now}}, nil
	}
	events, err := src.events(ctx, &ft.Trigger, *ft.Cursor, feedEventBatch)
	if err != nil {
		return nil, err
	}
	if len(events) == 0 {
		if now.Sub(ft.Cursor.Time) > feedIdleAdvance {
			// 长时间没有事件：把游标往前带（留出 feedLag 给晚提交的事件），否则它会一直停在最后一条事件上，
			// 安静一小时后被上面的「落后太久」规则重新定位，那一刻恰好到来的事件就丢了。
			return &FeedFire{Cursor: FeedCursor{Time: now.Add(-feedLag)}}, nil
		}
		return nil, nil
	}
	t := &ft.Trigger
	cooling := t.LastFireTime != nil && now.Sub(*t.LastFireTime) < time.Duration(t.CooldownSeconds)*time.Second
	fire := &FeedFire{}
	for _, ev := range events {
		fire.Cursor = FeedCursor{Time: ev.Time, ID: ev.ID}
		if fire.Run != nil || cooling {
			continue
		}
		if !src.accepts(t, ev) {
			continue
		}
		run, err := src.build(t, ev)
		if err != nil {
			// 这条事件构造不出运行（多半是提示渲染后超长）：跳过这条，不停住触发器。
			continue
		}
		fire.Run = run
	}
	return fire, nil
}

// renderFeedPrompt 用事件渲染提示模板（text/template，不开放函数之外的能力；引用不存在的字段报错）。
func renderFeedPrompt(tpl string, ev *FeedEvent) (string, error) {
	t, err := template.New("prompt").Option("missingkey=error").Parse(tpl)
	if err != nil {
		return "", agentInvalidf("prompt template is invalid: %v", err)
	}
	data := *ev
	if data.Fields == nil {
		data.Fields = map[string]string{}
	}
	var buf bytes.Buffer
	if err := t.Execute(&buf, data); err != nil {
		return "", agentInvalidf("prompt template failed to render: %v", err)
	}
	out := buf.String()
	if len(out) > aicontract.AgentRunMaxPromptBytes {
		return "", agentInvalidf("rendered prompt exceeds %d bytes", aicontract.AgentRunMaxPromptBytes)
	}
	return out, nil
}

// validateFeedTrigger 事件流触发器的参数：来源可用、级别 1–4、冷却不低于下限、模板能渲染。
func (uc *TriggerUsecase) validateFeedTrigger(t *Trigger) error {
	if uc.d.Feeds[t.Kind] == nil {
		return agentInvalidf("%s triggers are not available on this deployment", t.Kind)
	}
	t.Cron, t.Timezone, t.NextTime, t.BusinessIDs = "", "", nil, nil
	if len(t.Severities) > maxTriggerSeverity {
		return agentInvalidf("too many filter values")
	}
	for _, s := range t.Severities {
		if s < 1 || s > 4 {
			return agentInvalidf("severity %d is invalid", s)
		}
	}
	slices.Sort(t.Severities)
	t.Severities = slices.Compact(t.Severities)
	if t.CooldownSeconds < minFeedCooldown {
		return agentInvalidf("cooldown_seconds must be at least %d for %s triggers", minFeedCooldown, t.Kind)
	}
	sample := &FeedEvent{ID: "0", Title: "t", Severity: 1, Time: uc.now(), Fields: map[string]string{}}
	if _, err := renderFeedPrompt(t.Prompt, sample); err != nil {
		return err
	}
	return nil
}
