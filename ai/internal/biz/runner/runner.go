// Package runner 自主运行的宿主：从运行队列（agent_run）领取运行，向 core 换取运行规格与机器账号的委托令牌，
// 用对话内核（biz/assistant）执行一轮，把结果写回运行。写操作在内核里按策略挂起（verdictConfirm）时，运行进入
// waiting 等人裁决；core 写入裁决后运行回到队列，这里以 Confirm 续跑。
//
// 多实例：领取靠 kit/dbx.LeaseQueue（SKIP LOCKED + 租约），执行期间定时续租，续租丢失即中止本轮；每个写回都带围栏
// （仍是 pending 且领取次数一致）。预算：Agent 的日令牌预算按 assistant_usage（scope=agent）计量，超出的运行放弃。
package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	bizassistant "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	bizcomplete "github.com/lanyulei/reborn/backend/ai/internal/biz/complete"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/workq"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/google/wire"
)

// ProviderSet is runner providers.
var ProviderSet = wire.NewSet(wire.Struct(new(Deps), "*"), NewHost)

// 运行器参数。
const (
	// QueueName 队列 / 循环名（指标标签）。
	QueueName = "agent-run"
	// UsageScopeAgent assistant_usage.scope：按 Agent 计日令牌预算。
	UsageScopeAgent = "agent"
	// batch / concurrency 一轮领取的条数与并发（受对话内核的并发名额约束）。
	batch       = 2
	concurrency = 2
	// lease 领取后的租约；renewEvery 执行期间的续租间隔（远小于租约，续租失败有重试余量）。
	lease      = 2 * time.Minute
	renewEvery = 40 * time.Second
	// maxAttempts 领取次数上限（暂时性失败重试；超过即放弃）。裁决后的续跑由 core 把计数清零，挂起不算失败。
	maxAttempts = 5
	// busyBackoff 会话忙（上一实例的租约未过期 / 并发名额满）时推迟多久再领。
	busyBackoff = 30 * time.Second
	// crashLimit 领取次数超过它仍是待处理（每次都没走到落账：进程反复崩溃）才直接放弃；留出余量给「超时重试 + 多次
	// 挂起 / 裁决」这类正常路径（裁决会清零计数，这里只兜底）。
	crashLimit = 20
	// defaultTimeout 规格没给时限时的一轮上限。
	defaultTimeout = 10 * time.Minute
	// resumePrompt 上一轮在没有裁决的情况下中断（实例重启 / 超时）后续跑时的用户消息。
	resumePrompt = "上一次运行被中断了，请继续完成任务；已经执行过的操作不要重复，先查询确认当前状态。"
	// maxResultRunes 落库的结论上限（字符）。
	maxResultRunes = 20000
)

// Run 领取到的一条运行。
type Run struct {
	ID             string
	AgentID        string
	ConversationID string
	Attempts       int32
}

// Usage 一轮运行的用量（写回运行并计入预算）。
type Usage struct {
	Steps            int
	PromptTokens     int64
	CompletionTokens int64
}

// Outcome 一次成功运行的结论。
type Outcome struct {
	// Result 文本结论；Structured 按技能 schema 校验过的结构化结论（没有为空）。
	Result     string
	Structured json.RawMessage
	// Verification 结论核验结果（nil = 没有核验）。
	Verification *bizassistant.Verification
}

// Store 运行队列的存储（data 层实现）：kit/workq 的领取 / 落账 / 续租，加上本宿主的三个围栏写入。
type Store interface {
	workq.Store[*Run]
	workq.Renewer[*Run]
	// Bind 记下承载运行的会话（首轮建会话后立刻写，实例崩溃也不丢）。
	Bind(ctx context.Context, run *Run, conversationID string) error
	// Wait 写操作挂起：status=waiting、挂起的工具、累计用量；裁决由 core 写入。
	Wait(ctx context.Context, run *Run, conversationID string, pending json.RawMessage, usage Usage) error
	// Succeed 运行成功：结论与累计用量。
	Succeed(ctx context.Context, run *Run, conversationID string, out Outcome, usage Usage) error
	// Defer 放回队列 backoff 之后再领，并撤销本次领取的计数（attempts 减一）：会话忙不是失败，不该消耗尝试次数。
	Defer(ctx context.Context, run *Run, backoff time.Duration) error
}

// SpecSource 运行规格的来源（data/core 的客户端）。
type SpecSource interface {
	AgentRunSpec(ctx context.Context, runID string) (*aicontract.AgentRunSpecResponse, error)
}

// Deps Host 的依赖。
type Deps struct {
	Store  Store
	Specs  SpecSource
	Agent  *bizassistant.AgentUsecase
	Usage  bizcomplete.UsageRepo
	Logger *slog.Logger
}

// Host 自主运行宿主。
type Host struct {
	d      *Deps
	runner *workq.Runner[*Run]
	now    func() time.Time
}

// NewHost new a Host。
func NewHost(d *Deps) (*Host, error) {
	if d.Store == nil || d.Specs == nil || d.Agent == nil || d.Usage == nil {
		return nil, errors.New("runner: Store, Specs, Agent and Usage are required")
	}
	h := &Host{d: d, now: time.Now}
	// 会话忙时会被重新排队，核对不同轮次的失败而不是领取次数：领取次数超过上限才算「每次都被中断」。
	r, err := workq.New[*Run](d.Store, h.handle, workq.Policy[*Run]{
		Name: QueueName, Batch: batch, Lease: lease, Concurrency: concurrency,
		Attempts:    func(r *Run) int32 { return r.Attempts },
		MaxAttempts: func(*Run) int32 { return maxAttempts },
		CrashLimit:  func(*Run) int32 { return crashLimit },
		Permanent:   permanent,
		Logger:      d.Logger,
		Attrs:       func(r *Run) []any { return []any{"run", r.ID, "agent", r.AgentID} },
	})
	if err != nil {
		return nil, err
	}
	h.runner = r
	return h, nil
}

// Run 一轮：领取一批运行并执行（kit/loop 循环体）。助手未配置时不领取（运行留在队列里等配置好）。
func (h *Host) Run(ctx context.Context) (int, error) {
	if !h.d.Agent.Enabled() {
		return 0, nil
	}
	return h.runner.Run(ctx)
}

// permanent 不可能成功的失败。按 reason 判定而不是按状态码：对话内核的「会话忙 / 并发名额满」同样是 409，却是暂时的
// （上一实例的会话租约还没过期、名额被交互式对话占满），必须重试；core 的「运行已不在待处理」「Agent / 账号不可用」
// 「运行不存在」才是永久的。没有 reason 的普通错误按暂时性处理（退避重试，次数到上限再放弃）。
func permanent(err error) bool {
	if workq.IsPermanent(err) {
		return true
	}
	ke := kerrors.FromError(err)
	if ke == nil {
		return false
	}
	switch ke.Reason {
	case bizassistant.ErrRunBusy.Reason, bizassistant.ErrLLMUnavailable.Reason, bizassistant.ErrSessionExpired.Reason:
		return false
	}
	switch ke.Code {
	case 400, 404, 409:
		return true
	}
	return false
}

// errQueueLeaseLost 队列租约在执行中丢失（本实例卡顿超过租约；别的实例已接手）：本轮作废，落账由围栏挡掉。
var errQueueLeaseLost = errors.New("agent-run: queue lease lost")

// transientBusy 对话内核的「会话忙 / 并发名额满」：等一会再领。
func transientBusy(err error) bool {
	ke := kerrors.FromError(err)
	return ke != nil && ke.Reason == bizassistant.ErrRunBusy.Reason
}

// collector 收集一轮的事件：会话 ID、最终文本、挂起的工具、结束状态与用量。
type collector struct {
	conversationID string
	text           strings.Builder
	pending        *bizassistant.ToolCallPayload
	done           *bizassistant.DonePayload
	failure        *bizassistant.ErrorPayload
}

func (c *collector) emit(ev bizassistant.Event) error {
	switch ev.Type {
	case bizassistant.EventConversation:
		if p, ok := ev.Payload.(bizassistant.ConversationPayload); ok {
			c.conversationID = p.ID
		}
	case bizassistant.EventTextDelta:
		if p, ok := ev.Payload.(bizassistant.DeltaPayload); ok {
			c.text.WriteString(p.Text)
		}
	case bizassistant.EventToolCall:
		// 工具调用之后的文本才是结论：之前的是过程叙述。
		c.text.Reset()
	case bizassistant.EventToolConfirmRequired:
		if p, ok := ev.Payload.(bizassistant.ToolCallPayload); ok {
			c.pending = &p
		}
	case bizassistant.EventDone:
		if p, ok := ev.Payload.(bizassistant.DonePayload); ok {
			c.done = &p
		}
	case bizassistant.EventError:
		if p, ok := ev.Payload.(bizassistant.ErrorPayload); ok {
			c.failure = &p
		}
	}
	return nil
}

// reset 重跑前清掉上一次的结束 / 失败事件与文本（会话 ID 保留）。
func (c *collector) reset() {
	c.text.Reset()
	c.pending, c.done, c.failure = nil, nil, nil
}

// usage 本轮用量：正常结束取 done；失败取 error 事件里失败前的用量（失败的轮次同样消耗了模型，预算要算）。
func (c *collector) usage() Usage {
	switch {
	case c.done != nil:
		return Usage{Steps: c.done.Steps, PromptTokens: c.done.PromptTokens, CompletionTokens: c.done.CompletionTokens}
	case c.failure != nil:
		return Usage{Steps: c.failure.Steps, PromptTokens: c.failure.PromptTokens, CompletionTokens: c.failure.CompletionTokens}
	}
	return Usage{}
}

// handle 处理一条运行。
func (h *Host) handle(ctx context.Context, run *Run) (workq.Finisher, error) {
	spec, err := h.d.Specs.AgentRunSpec(ctx, run.ID)
	if err != nil {
		if ke := kerrors.FromError(err); ke != nil && ke.Code == 409 {
			// 运行已不是待处理（被取消）：没什么可写的。
			return nil, workq.ErrSettled
		}
		return nil, fmt.Errorf("run spec: %w", err)
	}
	if spec.DailyTokenBudget > 0 {
		used, err := h.d.Usage.Get(ctx, UsageScopeAgent, spec.AgentID, dayKey(h.now()))
		if err != nil {
			return nil, err
		}
		if used.PromptTokens+used.CompletionTokens >= spec.DailyTokenBudget {
			return nil, workq.Permanent("agent daily token budget exhausted")
		}
	}
	in := bizassistant.RunInput{UserID: spec.UserID, Bearer: "Bearer " + spec.Delegated, ConversationID: spec.ConversationID}
	specCopy := spec.Spec
	in.Spec = &specCopy
	switch {
	case spec.Decision != nil:
		in.Confirm = &bizassistant.Confirmation{ToolCallID: spec.Decision.ToolCallID, Approved: spec.Decision.Approved, Note: spec.Decision.Note}
	case spec.ConversationID == "":
		in.Content = spec.Prompt
	default:
		in.Content = resumePrompt
	}
	timeout := defaultTimeout
	if spec.TimeoutSeconds > 0 {
		timeout = time.Duration(spec.TimeoutSeconds) * time.Second
	}
	// 时限交给内核：内核的单轮上限与会话租约 TTL 随运行规格，不被数据面配置的缺省值（交互式的 5 分钟）截短。
	in.Timeout = timeout
	// 带原因的取消：队列租约丢失以 errQueueLeaseLost 取消，内核据此仍发出带用量的结束事件（无原因的取消 = 客户端断开）。
	cctx, cancelCause := context.WithCancelCause(ctx)
	defer cancelCause(nil)
	rctx, cancel := context.WithTimeout(cctx, timeout)
	defer cancel()
	stopRenew := h.keepLease(rctx, func() { cancelCause(errQueueLeaseLost) }, run)
	defer stopRenew()
	// 开始执行：清掉上一次的失败 / 推后原因（界面据此显示「执行中」）；会话已知时顺带确认绑定。
	h.bind(ctx, run, spec.ConversationID)

	col := &collector{conversationID: spec.ConversationID}
	onEvent := func(ev bizassistant.Event) error {
		if err := col.emit(ev); err != nil {
			return err
		}
		if ev.Type == bizassistant.EventConversation && spec.ConversationID == "" && col.conversationID != "" {
			// 首轮建了会话：立刻写回，实例崩溃后续跑用同一个会话。
			h.bind(ctx, run, col.conversationID)
		}
		return nil
	}
	runErr := h.d.Agent.Run(rctx, in, onEvent)
	if in.Confirm != nil && errors.Is(runErr, bizassistant.ErrConfirmationNotPending) {
		// 裁决已经应用过（批准后执行了、再往后的一步暂时性失败进了重试，运行记录里还带着这份裁决）：按中断续跑，
		// 不是永久失败。内核在写出任何事件前就返回了这个错误，会话没有变化。
		h.d.Logger.InfoContext(ctx, "agent-run: decision already applied; resuming", "run", run.ID)
		in.Confirm, in.Content = nil, resumePrompt
		col.reset()
		runErr = h.d.Agent.Run(rctx, in, onEvent)
	}
	usage := col.usage()
	h.record(ctx, spec.AgentID, usage)
	switch {
	case runErr != nil:
		if transientBusy(runErr) {
			// 上一实例的会话租约还没过期（崩溃接手）或并发名额满：留在队列里稍后再领，不消耗尝试次数。
			stopRenew()
			return nil, h.deferRun(ctx, run, runErr)
		}
		return nil, runErr
	case col.failure != nil:
		return nil, fmt.Errorf("%s: %s", col.failure.Reason, col.failure.Message)
	case col.done == nil:
		return nil, errors.New("run ended without a done event")
	case col.done.Status == bizassistant.DoneAwaitingConfirmation:
		if col.pending == nil {
			return nil, errors.New("awaiting confirmation without a pending tool")
		}
		pending, err := json.Marshal(map[string]any{"id": col.pending.ID, "tool": col.pending.Tool, "title": col.pending.Title, "input": col.pending.Input, "intent": col.pending.Intent})
		if err != nil {
			return nil, err
		}
		// 先停续租再改状态：否则一次续租 tick 会撞上 status 已变、围栏不匹配，误报「租约丢失」。
		stopRenew()
		if err := h.d.Store.Wait(context.WithoutCancel(ctx), run, col.conversationID, pending, usage); err != nil {
			return nil, err
		}
		return nil, workq.ErrSettled
	case col.done.Status == bizassistant.DoneCancelled:
		if errors.Is(context.Cause(rctx), errQueueLeaseLost) {
			return nil, errQueueLeaseLost
		}
		return nil, errors.New("run timed out")
	default:
		result := truncateRunes(strings.TrimSpace(col.text.String()), maxResultRunes)
		conv := col.conversationID
		out := Outcome{Result: result, Structured: col.done.Structured, Verification: col.done.Verification}
		return func(fctx context.Context) error {
			return h.d.Store.Succeed(fctx, run, conv, out, usage)
		}, nil
	}
}

// deferRun 把运行放回队列稍后再领，且不记一次尝试（Store.Defer）；放回失败时退回普通的暂时性失败（由 workq 退避重试）。
func (h *Host) deferRun(ctx context.Context, run *Run, cause error) error {
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := h.d.Store.Defer(dctx, run, busyBackoff); err != nil {
		h.d.Logger.WarnContext(ctx, "agent-run: defer busy run", "run", run.ID, "error", err)
		return cause
	}
	h.d.Logger.InfoContext(ctx, "agent-run: conversation busy; deferred", "run", run.ID, "retry_in", busyBackoff)
	return workq.ErrSettled
}

// keepLease 执行期间定时续租；续租丢失（被别的实例重新领取）即取消本轮。返回停止函数。
func (h *Host) keepLease(ctx context.Context, cancel func(), run *Run) func() {
	done := make(chan struct{})
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		ticker := time.NewTicker(renewEvery)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				rctx, rcancel := context.WithTimeout(ctx, 5*time.Second)
				ok, err := h.d.Store.Renew(rctx, run, lease)
				rcancel()
				if err != nil {
					h.d.Logger.WarnContext(ctx, "agent-run: renew lease", "run", run.ID, "error", err)
					continue
				}
				if !ok {
					h.d.Logger.WarnContext(ctx, "agent-run: lease lost; aborting", "run", run.ID)
					cancel()
					return
				}
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			close(done)
			<-stopped
		})
	}
}

// bind 写回会话绑定并清掉上一次的失败原因（围栏由 Store.Bind 保证；失败只记日志）。
func (h *Host) bind(ctx context.Context, run *Run, conversationID string) {
	bctx, bcancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer bcancel()
	if err := h.d.Store.Bind(bctx, run, conversationID); err != nil {
		h.d.Logger.WarnContext(ctx, "agent-run: bind run", "run", run.ID, "error", err)
	}
}

// record 把本轮用量计入 Agent 的日预算（失败只记日志：预算是软约束）。
func (h *Host) record(ctx context.Context, agentID string, usage Usage) {
	if usage.Steps == 0 && usage.PromptTokens == 0 && usage.CompletionTokens == 0 {
		return
	}
	uctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := h.d.Usage.Add(uctx, UsageScopeAgent, agentID, dayKey(h.now()), int32(min(usage.Steps, 1<<30)), usage.PromptTokens, usage.CompletionTokens); err != nil { //nolint:gosec // 步数远小于 int32
		h.d.Logger.WarnContext(ctx, "agent-run: record usage", "agent", agentID, "error", err)
	}
}

// dayKey 日预算的周期键（与一次性补全同口径）。
func dayKey(t time.Time) string { return "d:" + t.Format("2006-01-02") }

// truncateRunes 按字符数截断。
func truncateRunes(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + "…"
}
