package biz

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

func (r *run) execute(ctx context.Context, tc *ToolCall) error {
	// 只在本轮可用工具内找：上一轮挂起、这一轮才确认的写操作，若权限或登记在两轮之间被收回，就不再执行。
	spec := r.findTool(tc.ToolName)
	if spec == nil {
		return r.settle(ctx, tc, ToolStatusFailed, nil, "未知工具或当前已不可用："+tc.ToolName)
	}
	if spec.Name == RememberName && spec.Source == aicontract.ToolSourceBuiltin {
		// 记忆：用户确认过（交互式）→ active；自主运行直接执行 → 待复核。
		status := MemoryActive
		if r.policy == aicontract.WritePolicyPropose {
			status = MemoryPending
		}
		return r.saveMemory(ctx, tc, status)
	}
	invoker := r.uc.invokerFor(spec)
	if invoker == nil {
		return r.settle(ctx, tc, ToolStatusFailed, nil, "该工具的来源（"+spec.Source+"）当前不可用")
	}
	// 执行用原始入参（审计里的是脱敏副本）：原始参数来自 assistant 消息的 tool_calls。
	raw := r.rawArguments(tc.CallID)
	started := time.Now()
	// 写操作一旦发出就不随客户端断开 / 轮次超时而中止（时限由执行器自身的工具超时约束）：
	// 中途取消只会让"服务端做没做"变得不可知。
	ictx := ctx
	if spec.Write {
		ictx = context.WithoutCancel(ctx)
	}
	res, err := invoker.Invoke(ictx, *spec, raw, r.in.Bearer)
	tc.DurationMS = time.Since(started).Milliseconds()
	if err != nil {
		if spec.Write {
			r.uc.logger.WarnContext(ctx, "assistant: write tool outcome unknown", "tool", tc.ToolName, "tool_call", tc.ID, "error", err)
			return r.settle(ctx, tc, ToolStatusFailed, nil, unknownWriteMessage)
		}
		if ctx.Err() != nil {
			return r.settle(ctx, tc, ToolStatusCancelled, nil, "调用被取消")
		}
		// 内部错误细节（地址、驱动报错等）只进日志；回给模型与客户端的是通用文案
		r.uc.logger.WarnContext(ctx, "assistant: tool invoke", "tool", tc.ToolName, "error", err)
		return r.settle(ctx, tc, ToolStatusFailed, nil, "接口调用失败，请稍后重试")
	}
	switch {
	case res.StatusCode >= 200 && res.StatusCode < 300:
		r.noteCall(spec, raw, ToolStatusSucceeded)
		out := res.Body
		if spec.External {
			// 外部数据：先脱敏再包装（包装后的整包在 settle 里还会按上限截断），并记下本会话已读过外部数据。
			out = wrapExternal(MaskJSON(out))
			r.markTainted(ctx)
		} else if aicontract.ReturnsUserContent(*spec) {
			// 返回里有用户可写的自由文本（工单正文 / 评论、故障时间线、知识库正文等）：输出原样回灌，只记下本会话读过
			// 用户内容——之后的写操作不再自动放行。
			r.markUntrusted(ctx)
		}
		return r.settle(ctx, tc, ToolStatusSucceeded, out, "")
	case res.StatusCode == http.StatusUnauthorized:
		// 访问令牌在轮次中途失效：后续调用都会 401，记下本次失败后直接结束本轮。
		if err := r.settle(ctx, tc, ToolStatusFailed, nil, "登录状态已失效，调用未执行"); err != nil {
			return err
		}
		return ErrSessionExpired
	case res.StatusCode == http.StatusForbidden:
		return r.settle(ctx, tc, ToolStatusDenied, nil, fmt.Sprintf("无权限（%s）：%s", res.Reason, res.Message))
	default:
		return r.settle(ctx, tc, ToolStatusFailed, nil, fmt.Sprintf("接口返回错误（HTTP %d %s）：%s", res.StatusCode, res.Reason, res.Message))
	}
}

// scrubArguments 调用有了终态之后，把历史里该调用的原始参数换成打码后的副本并落库：
// 原始参数只为执行保留（待确认的写操作要等用户裁决），执行完就不该再明文留在对话
// 历史里，也不该在后续轮次再发给模型（如重置密码的新密码）。没有敏感键时不产生写入；
// 落库失败只记日志——内存里的副本已打码，本轮后续请求不再带出明文。
func (r *run) scrubArguments(ctx context.Context, callID string) {
	for i := len(r.messages) - 1; i >= 0; i-- {
		m := r.messages[i]
		if m.Role != RoleAssistant {
			continue
		}
		for j := range m.ToolCalls {
			if m.ToolCalls[j].ID != callID {
				continue
			}
			raw := m.ToolCalls[j].Arguments
			masked := string(MaskJSON(json.RawMessage(raw)))
			if masked == raw {
				return
			}
			m.ToolCalls[j].Arguments = masked
			if err := r.uc.msgs.UpdateToolCalls(ctx, m); err != nil {
				r.uc.logger.ErrorContext(ctx, "assistant: scrub tool call arguments", "message", m.ID, "error", err)
			}
			return
		}
	}
}

// rawArguments 从历史 assistant 消息取该调用（模型侧 ID）的原始参数（未脱敏）。
func (r *run) rawArguments(callID string) json.RawMessage {
	for i := len(r.messages) - 1; i >= 0; i-- {
		m := r.messages[i]
		if m.Role != RoleAssistant {
			continue
		}
		for _, ref := range m.ToolCalls {
			if ref.ID == callID {
				if strings.TrimSpace(ref.Arguments) == "" || !json.Valid([]byte(ref.Arguments)) {
					return json.RawMessage("{}")
				}
				return json.RawMessage(ref.Arguments)
			}
		}
	}
	return json.RawMessage("{}")
}

// settle 写入工具调用终态、推送 tool_result、追加 tool 消息回灌模型。
func (r *run) settle(ctx context.Context, tc *ToolCall, status string, output json.RawMessage, errMsg string) error {
	now := time.Now()
	tc.Status = status
	tc.Error = errMsg
	tc.ResolveTime = &now
	if output != nil {
		// 先脱敏再外置 / 截断：超长的完整内容存进审计记录供 read_result 分页读取，回灌的是预览；预览是普通字符串，
		// 按键名的脱敏对它不再生效，所以脱敏必须在前。
		tc.Output = externalizeOutput(tc, MaskJSON(output), r.outputLimit())
		r.stepOutputBytes += len(tc.Output)
	}
	r.noteStreak(ctx, status)
	if r.noteToolOutcome(tc.ToolName, status) {
		if errMsg == "" {
			errMsg = toolHiddenMessage
		} else {
			errMsg += "；" + toolHiddenMessage
		}
		tc.Error = errMsg
	}
	// 取消场景下请求 ctx 可能已结束：终态补写用独立短超时，保证历史一致。
	wctx := ctx
	if ctx.Err() != nil {
		var cancel context.CancelFunc
		wctx, cancel = context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
		defer cancel()
	}
	if err := r.uc.calls.Finish(wctx, tc); err != nil {
		return err
	}
	r.uc.metrics.ToolOutcome(wctx, r.sourceOf(tc), status)
	r.scrubArguments(wctx, tc.CallID)
	if err := r.append(wctx, &Message{Role: RoleTool, Content: toolResultContent(tc), ToolCallID: tc.CallID}); err != nil {
		return err
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return r.emit(Event{Type: EventToolResult, Payload: toolPayload(tc)})
}

// settleDangling 轮次中断后的收尾：最后一条 assistant 消息里既无 tool 结果
// 也非待确认的工具调用，补写 tool 消息——否则历史里留下悬空的 tool_calls，
// 后续每次请求都会被模型接口拒绝。审计记录已有终态的（终态写入成功、tool 消息
// 没写上）按其真实结果补写，不改写终态；还停在执行中的记为已取消（写操作注明
// 结果未知）。写入用脱离取消的独立短超时 ctx；失败仅记日志（下次发送时
// contextWindow 仍会兜底合成）。
func (r *run) settleDangling(ctx context.Context) {
	idx := -1
	for i := len(r.messages) - 1; i >= 0; i-- {
		if r.messages[i].Role != RoleTool {
			idx = i
			break
		}
	}
	// 仅处理位于历史末尾的 assistant 调用块：其后出现过其它消息时再追加
	// tool 消息只会制造孤儿（由 contextWindow 在发送侧兜底）。
	if idx < 0 || r.messages[idx].Role != RoleAssistant || len(r.messages[idx].ToolCalls) == 0 {
		return
	}
	assistant := r.messages[idx]
	answered := make(map[string]struct{}, len(assistant.ToolCalls))
	for _, m := range r.messages[idx+1:] {
		answered[m.ToolCallID] = struct{}{}
	}
	var wctx context.Context
	for _, ref := range assistant.ToolCalls {
		if _, ok := answered[ref.ID]; ok {
			continue
		}
		tc := r.findCall(assistant.ID, ref.ID)
		if tc != nil && tc.Status == ToolStatusPending {
			continue // 待确认：由下一次确认或新消息裁决
		}
		if wctx == nil {
			var cancel context.CancelFunc
			wctx, cancel = context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
			defer cancel()
		}
		content := toolErrorContent(ToolStatusCancelled, cancelledToolMessage)
		if tc != nil {
			if tc.Status == ToolStatusApproved {
				now := time.Now()
				tc.Status, tc.Error, tc.ResolveTime = ToolStatusCancelled, cancelledToolMessage, &now
				if tc.Write {
					tc.Error = unknownWriteMessage
				}
				if err := r.uc.calls.Finish(wctx, tc); err != nil {
					r.uc.logger.ErrorContext(wctx, "assistant: cancel dangling tool call", "tool_call", tc.ID, "error", err)
				}
			}
			content = toolResultContent(tc)
		}
		if err := r.append(wctx, &Message{Role: RoleTool, Content: content, ToolCallID: ref.ID}); err != nil {
			r.uc.logger.ErrorContext(wctx, "assistant: settle dangling tool call", "conversation", r.conv.ID, "error", err)
			return
		}
	}
}

// findCall 按所属 assistant 消息与模型侧调用 ID 查找审计记录；未建档返回 nil。
func (r *run) findCall(messageID, callID string) *ToolCall {
	for _, tc := range r.calls {
		if tc.MessageID == messageID && tc.CallID == callID {
			return tc
		}
	}
	return nil
}

// sourceOf 一条审计记录对应工具的来源（指标标签）：内置工具按 operation 前缀识别；目录里的按 Source（空 = platform）；
// 目录里没有的（未知工具）记 unknown。
func (r *run) sourceOf(tc *ToolCall) string {
	if strings.HasPrefix(tc.Operation, builtinOperation) {
		return aicontract.ToolSourceBuiltin
	}
	spec := r.findTool(tc.ToolName)
	if spec == nil {
		return "unknown"
	}
	if spec.Source == "" {
		return aicontract.ToolSourcePlatform
	}
	return spec.Source
}

// invokerFor 工具来源对应的执行器：platform（空 = 旧目录）走回环执行器；mcp 走 MCP 客户端（未装配返回 nil）。
func (uc *AgentUsecase) invokerFor(spec *ToolSpec) ToolInvoker {
	switch spec.Source {
	case "", aicontract.ToolSourcePlatform:
		return uc.invoker
	case aicontract.ToolSourceMCP:
		if uc.mcp == nil {
			return nil
		}
		return uc.mcp
	default:
		return nil
	}
}

// toolResultContent 审计记录终态对应的 tool 消息内容：成功为（脱敏、截断后的）输出，其余为错误说明。
func toolResultContent(tc *ToolCall) string {
	if tc.Status != ToolStatusSucceeded {
		return toolErrorContent(tc.Status, tc.Error)
	}
	if len(tc.Output) == 0 {
		return "{}"
	}
	return string(tc.Output)
}

// sanitizeArguments 把模型给出的工具参数规整为合法 JSON 对象：空串视为无参（"{}"）；不是合法
// JSON 对象的（多为输出被截断）记 Invalid 并换成 "{}"——残缺的参数既不能执行，也不能原样留在
// 历史里（部分模型接口会拒绝带非法 arguments 的历史，会话从此不可用）。
func sanitizeArguments(refs []ToolCallRef) {
	for i := range refs {
		args := strings.TrimSpace(refs[i].Arguments)
		switch {
		case args == "":
			refs[i].Arguments = "{}"
		case !strings.HasPrefix(args, "{") || !json.Valid([]byte(args)):
			refs[i].Arguments, refs[i].Invalid = "{}", true
		}
	}
}

// finishNotice 模型非正常收尾且没有工具调用时，追加给用户的说明（空串 = 不需要）。
func finishNotice(c *Completion) string {
	if len(c.ToolCalls) > 0 {
		return ""
	}
	switch c.FinishReason {
	case "length":
		return "\n\n（回复达到模型的长度上限，内容已被截断；可以让我接着说。）"
	case "content_filter":
		return "\n\n（模型的内容安全策略中止了这次回复。）"
	}
	return ""
}

// historyBudget 扣除 system prompt 与工具定义后留给对话历史的字节预算（工具定义随每次请求
// 下发，模块多时体积可观，不计入会让请求总量远超预期）。
func historyBudget(system string, tools []ToolSpec) int {
	used := len(system)
	for i := range tools {
		used += len(tools[i].Name) + len(tools[i].Description) + len(tools[i].InputSchema)
	}
	return max(maxContextBytes-used, minContextBytes)
}

// toolErrorContent 非成功终态回灌模型的 tool 消息内容。
func toolErrorContent(status, message string) string {
	b, _ := json.Marshal(map[string]any{"error": map[string]string{"status": status, "message": message}})
	return string(b)
}

// contextWindow 由完整历史裁出发送给模型的消息窗口（不改动入参与存储）：
//   - 结构修复：assistant 消息的每个 tool_call 之后必须紧跟对应 tool 消息，
//     缺失的合成一条"已取消"结果，无主的 tool 消息丢弃（OpenAI 兼容接口
//     对悬空 tool_calls / 孤儿 tool 消息直接拒绝）；
//   - 有界：以「用户消息」或「assistant + 其 tool 结果」为不可拆分单位，
//     自新向旧累计至 maxContextMessages / maxContextBytes，最新一个单位
//     始终保留；窗口尽量从用户消息起始。
//
// system prompt 不在消息列表内（ChatRequest.System 单独携带），恒保留。
func contextWindow(messages []*Message) []*Message {
	return contextWindowWithin(messages, maxContextBytes)
}

// contextWindowWithin 同 contextWindow，历史的字节上限由调用方给定。
func contextWindowWithin(messages []*Message, maxBytes int) []*Message {
	units := make([][]*Message, 0, len(messages))
	for i := 0; i < len(messages); i++ {
		m := messages[i]
		switch m.Role {
		case RoleTool:
			continue // 孤儿 tool 消息：不跟在声明它的 assistant 调用块之后
		case RoleAssistant:
			unit := []*Message{m}
			results := make(map[string]*Message, len(m.ToolCalls))
			// 一条 assistant 消息带多个待确认调用时，裁决是逐个进行的，裁决人的备注（user 消息）会落在两个
			// 调用的结果之间：assistant(A,B) → tool(A) → user(备注) → tool(B)。备注后面还有本块调用的结果时
			// 把备注挪到结果之后，否则 B 的真实结果会被当成孤儿丢掉、模型看到的是「B 已取消」而重发同一个写操作。
			var notes []*Message
			for i+1 < len(messages) {
				next := messages[i+1]
				if next.Role == RoleUser && resultFollows(messages[i+2:], m.ToolCalls, results) {
					notes = append(notes, next)
					i++
					continue
				}
				if next.Role != RoleTool {
					break
				}
				i++
				results[next.ToolCallID] = next
			}
			for _, ref := range m.ToolCalls {
				res, ok := results[ref.ID]
				if !ok {
					res = &Message{Role: RoleTool, Content: toolErrorContent(ToolStatusCancelled, cancelledToolMessage), ToolCallID: ref.ID}
				}
				unit = append(unit, res)
			}
			units = append(units, unit)
			for _, note := range notes {
				units = append(units, []*Message{note})
			}
		default:
			units = append(units, []*Message{m})
		}
	}
	start, count, size := len(units), 0, 0
	for i := len(units) - 1; i >= 0; i-- {
		n, b := len(units[i]), 0
		for _, m := range units[i] {
			b += len(m.Content)
			for _, ref := range m.ToolCalls {
				b += len(ref.Name) + len(ref.Arguments)
			}
		}
		if start < len(units) && (count+n > maxContextMessages || size+b > maxBytes) {
			break
		}
		start, count, size = i, count+n, size+b
	}
	// 窗口尽量从用户消息起始（部分接口要求首条非 system 消息为 user）；
	// 窗口内没有用户消息（单轮超长工具链）则保持原样。
	for i := start; i < len(units); i++ {
		if units[i][0].Role == RoleUser {
			start = i
			break
		}
	}
	out := make([]*Message, 0, count)
	for _, unit := range units[start:] {
		out = append(out, unit...)
	}
	return out
}

// resultFollows 报告 rest（到下一条 assistant 消息为止）里是否还有 calls 中尚未取得结果的调用的 tool 消息。
func resultFollows(rest []*Message, calls []ToolCallRef, got map[string]*Message) bool {
	for _, m := range rest {
		switch m.Role {
		case RoleAssistant:
			return false
		case RoleTool:
			if _, done := got[m.ToolCallID]; done {
				continue
			}
			for _, ref := range calls {
				if ref.ID == m.ToolCallID {
					return true
				}
			}
		}
	}
	return false
}

// append 追加消息并落库（仓储分配 seq / ID 由此处生成）。
func (r *run) append(ctx context.Context, m *Message) error {
	if m.ID == "" {
		id, err := idgen.NewID()
		if err != nil {
			return err
		}
		m.ID = id
	}
	m.ConversationID = r.conv.ID
	if m.CreateTime.IsZero() {
		m.CreateTime = time.Now()
	}
	if err := r.uc.msgs.Append(ctx, m); err != nil {
		return err
	}
	r.messages = append(r.messages, m)
	return nil
}

// fail 把运行期错误转成 error 事件推给客户端；ctx 取消/emit 失败则直接返回。
// 仅业务错误（kratos Error，reason/message 即对外契约）原样下发；其余内部
// 错误（SQL/网络等）只进日志，客户端收到统一文案。
func (r *run) fail(ctx context.Context, err error) error {
	if ctx.Err() != nil || errors.Is(err, context.Canceled) {
		// 超时（DeadlineExceeded）与租约丢失（ErrLeaseLost）时连接通常还在：补发终止事件（带已发生的用量），客户端才能区分
		// 「回答完了」与「被截断」，宿主才能记账。不发 error 事件；写出失败忽略，返回的仍是原始错误。
		// 无原因的取消（Canceled）时不写：SSE 传输层只在某次写出已经失败之后才取消运行，客户端已断开，
		// 再写没人收得到，只会让收尾白等一个写超时。
		if !errors.Is(context.Cause(ctx), context.Canceled) {
			_ = r.emit(r.done(DoneCancelled))
		} else {
			r.outcome = DoneCancelled
		}
		return err
	}
	reason, msg := "ASSISTANT_UNSPECIFIED", genericRunError
	var ke *kerrors.Error
	if errors.As(err, &ke) && ke.Reason != "" {
		reason, msg = ke.Reason, ke.Message
	}
	r.outcome = "failed"
	r.uc.logger.ErrorContext(ctx, "assistant: run failed", "conversation", r.conv.ID, "error", err)
	payload := ErrorPayload{Reason: reason, Message: msg, Steps: r.steps, PromptTokens: r.promptTokens, CompletionTokens: r.completionTokens}
	if eerr := r.emit(Event{Type: EventError, Payload: payload}); eerr != nil {
		return eerr
	}
	return err
}

func toolPayload(tc *ToolCall) ToolCallPayload {
	return ToolCallPayload{
		ID: tc.ID, Tool: tc.ToolName, Title: tc.Title, Write: tc.Write, Status: tc.Status,
		Input: tc.Input, Output: tc.Output, Error: tc.Error, DurationMS: tc.DurationMS, Intent: tc.Intent, AutoApproved: tc.AutoApproved,
	}
}
