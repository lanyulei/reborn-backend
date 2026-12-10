package biz

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"time"

	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
)

// 只读研究子代理：父运行把一项需要大量读取的任务（翻日志、查指标、逐个核对对象）交给一个独立上下文的子运行，
// 只拿回一段结构化摘要，父上下文不被读取过程撑爆。子运行是同一用户名下的一个新会话（可在界面打开查看），继承父运行
// 的身份与技能 / MCP 范围，但只有读工具、写操作策略恒为 deny、步数与时限更小，且不能再派子代理（深度 1）。
const (
	// RunSubagentName 内置工具名。
	RunSubagentName = "run_subagent"
	// subagentMaxSteps 子运行的步数上限；subagentTimeout 子运行的时限（受父运行剩余时间约束）。
	subagentMaxSteps = 8
	subagentTimeout  = 3 * time.Minute
	// subagentMinRemaining 父运行剩余时间少于它就不再派子代理。
	subagentMinRemaining = 30 * time.Second
	// maxSubagentTaskRunes 任务描述的字符上限；maxSubagentResultBytes 摘要回灌父运行的字节上限。
	maxSubagentTaskRunes   = 4000
	maxSubagentResultBytes = 16 << 10
	// subagentInstructions 子运行的任务说明。
	subagentInstructions = "你是只读的研究子代理：只能查询，不能修改任何数据，也不能再派子代理。" +
		"完成任务后用一段结构化的中文摘要作答：先给结论，再列关键事实（含对象名称与 ID）和依据；不要输出与任务无关的内容。"
)

// runSubagentSchema 内置工具入参：单个任务用 task；几件互不依赖的事一次派出用 tasks（并行，至多 maxSubagentFanOut 个）。
var runSubagentSchema = json.RawMessage(`{"type":"object","properties":{"task":{"type":"string","description":"交给子代理的任务（要查什么、关注什么、怎样汇报）"},"tools":{"type":"array","description":"限定子代理可用的工具名（可选；省略 = 当前可用的全部读工具）","items":{"type":"string"}},"tasks":{"type":"array","description":"几件互不依赖的子任务一次派出、并行执行（至多 3 个）；与 task 二选一","maxItems":3,"items":{"type":"object","properties":{"task":{"type":"string"},"tools":{"type":"array","items":{"type":"string"}}},"required":["task"],"additionalProperties":false}}},"additionalProperties":false}`)

// maxSubagentFanOut 一次最多并行派出的子代理数（每个占一个全局并发名额）。
const maxSubagentFanOut = 3

// runSubagentSpec 内置工具定义（静态）。
var runSubagentSpec = ToolSpec{
	Name:        RunSubagentName,
	Module:      "builtin",
	Operation:   builtinOperation + RunSubagentName,
	Code:        builtinCode,
	Title:       "派出只读子代理",
	Description: "把一项需要大量查询的子任务交给独立的只读子代理，只拿回一段摘要（避免把大量原始数据塞进当前对话）。适用于翻日志、逐个核对多个对象、对比多处指标；子代理不能修改任何数据。",
	Source:      aicontract.ToolSourceBuiltin,
	Resident:    true,
	InputSchema: runSubagentSchema,
}

// subagentArgs 入参。
type subagentArgs struct {
	Task  string         `json:"task"`
	Tools []string       `json:"tools"`
	Tasks []subagentTask `json:"tasks"`
}

// subagentTask 一个子任务。
type subagentTask struct {
	Task  string   `json:"task"`
	Tools []string `json:"tools"`
}

// subagentResult 一个子任务的结果。
type subagentResult struct {
	Task           string `json:"task"`
	ConversationID string `json:"conversation_id,omitempty"`
	Status         string `json:"status,omitempty"`
	Result         string `json:"result,omitempty"`
	Error          string `json:"error,omitempty"`
}

// normalizeSubagentTasks 把 task / tasks 规整成任务列表（去掉空任务，至多 maxSubagentFanOut 个）。
func normalizeSubagentTasks(args subagentArgs) []subagentTask {
	var out []subagentTask
	if strings.TrimSpace(args.Task) != "" {
		out = append(out, subagentTask{Task: args.Task, Tools: args.Tools})
	}
	for _, t := range args.Tasks {
		if strings.TrimSpace(t.Task) != "" {
			out = append(out, t)
		}
		if len(out) == maxSubagentFanOut {
			break
		}
	}
	return out
}

// canSpawnSubagent 本轮能否派子代理：不是子运行本身、父运行有剩余时间。
func (r *run) canSpawnSubagent(ctx context.Context) bool {
	if r.in.depth > 0 {
		return false
	}
	if dl, ok := ctx.Deadline(); ok && time.Until(dl) < subagentMinRemaining {
		return false
	}
	return true
}

// readOnlyToolNames 本轮可用工具里的读工具名（子代理的缺省工具范围）。
func (r *run) readOnlyToolNames() []string {
	out := make([]string, 0, len(r.tools))
	for i := range r.tools {
		if !r.tools[i].Write {
			out = append(out, r.tools[i].Name)
		}
	}
	return out
}

// runSubagent 执行内置工具 run_subagent：建审计记录，起子运行，把摘要作为工具结果回灌。
func (r *run) runSubagent(ctx context.Context, assistant *Message, ref ToolCallRef) error {
	id, err := idgen.NewID()
	if err != nil {
		return err
	}
	tc := &ToolCall{
		ID: id, ConversationID: r.conv.ID, MessageID: assistant.ID, UserID: r.in.UserID, CallID: ref.ID,
		ToolName: RunSubagentName, Title: runSubagentSpec.Title, Operation: runSubagentSpec.Operation, OperationCode: builtinCode,
		Status: ToolStatusApproved, Input: MaskJSON(json.RawMessage(ref.Arguments)), CreateTime: time.Now(),
	}
	if err := r.uc.calls.Create(ctx, tc); err != nil {
		return err
	}
	r.calls[tc.ID] = tc
	if err := r.emit(Event{Type: EventToolCall, Payload: toolPayload(tc)}); err != nil {
		return err
	}
	if ref.Invalid {
		return r.settle(ctx, tc, ToolStatusFailed, nil, invalidArgumentsMessage)
	}
	var args subagentArgs
	if err := json.Unmarshal([]byte(ref.Arguments), &args); err != nil {
		return r.settle(ctx, tc, ToolStatusFailed, nil, invalidArgumentsMessage)
	}
	tasks := normalizeSubagentTasks(args)
	if len(tasks) == 0 {
		return r.settle(ctx, tc, ToolStatusFailed, nil, "task 不能为空")
	}
	if !r.canSpawnSubagent(ctx) {
		return r.settle(ctx, tc, ToolStatusFailed, nil, "当前不能派子代理（子代理不能再派子代理，或本轮剩余时间不足）")
	}
	readTools := r.readOnlyToolNames()
	cctx, cancel := context.WithTimeout(ctx, subagentTimeout)
	defer cancel()
	// 并行派出：每个子任务一个子运行（各占一个全局并发名额；名额不够的那个以失败回灌，不阻塞别的）。
	results := make([]subagentResult, len(tasks))
	cols := make([]*subagentCollector, len(tasks))
	errs := make([]error, len(tasks))
	var wg sync.WaitGroup
	started := time.Now()
	for i, task := range tasks {
		child := RunInput{
			UserID: r.in.UserID, Bearer: r.in.Bearer, Content: truncateRunes(task.Task, maxSubagentTaskRunes), depth: r.in.depth + 1,
			parentConversationID: r.conv.ID, tier: TierFast,
			Spec: &RunSpec{WritePolicy: aicontract.WritePolicyDeny, Tools: pickTools(readTools, task.Tools), MaxSteps: subagentMaxSteps, Instructions: subagentInstructions},
		}
		if r.in.Spec != nil {
			child.Spec.Skills, child.Spec.MCPServers = r.in.Spec.Skills, r.in.Spec.MCPServers
		}
		cols[i] = &subagentCollector{}
		results[i].Task = truncateRunes(task.Task, 200)
		wg.Add(1)
		go func(i int, child RunInput) {
			defer wg.Done()
			errs[i] = r.uc.Run(cctx, child, cols[i].emit)
		}(i, child)
	}
	wg.Wait()
	tc.DurationMS = time.Since(started).Milliseconds()
	succeeded := 0
	for i, col := range cols {
		// 子代理的模型用量计入父运行（自主运行的宿主据 done 事件记账与控预算）；读过外部数据则父运行同样视为读过。
		r.steps += col.steps
		r.promptTokens += col.promptTokens
		r.completionTokens += col.completionTokens
		if col.tainted {
			r.markTainted(ctx)
		}
		if col.untrusted {
			// 子代理读过用户内容，它的摘要回到父运行：父运行同样视为读过。
			r.markUntrusted(ctx)
		}
		results[i].ConversationID, results[i].Status = col.conversationID, col.status
		switch {
		case errs[i] != nil:
			r.uc.logger.WarnContext(ctx, "assistant: subagent failed", "conversation", r.conv.ID, "error", errs[i])
			results[i].Error = "子代理运行失败：" + publicReason(errs[i])
		case col.failure != "":
			results[i].Error = "子代理运行失败：" + col.failure
		default:
			succeeded++
			text := strings.TrimSpace(col.text.String())
			if len(text) > maxSubagentResultBytes {
				text = strings.ToValidUTF8(text[:maxSubagentResultBytes], "") + "…（摘要过长已截断）"
			}
			results[i].Result = text
		}
	}
	if len(tasks) == 1 {
		one := results[0]
		if one.Error != "" {
			return r.settle(ctx, tc, ToolStatusFailed, nil, one.Error)
		}
		raw, err := json.Marshal(map[string]any{"conversation_id": one.ConversationID, "result": one.Result, "status": one.Status})
		if err != nil {
			return r.settle(ctx, tc, ToolStatusFailed, nil, "子代理结果编码失败")
		}
		return r.settle(ctx, tc, ToolStatusSucceeded, raw, "")
	}
	raw, err := json.Marshal(map[string]any{"results": results, "succeeded": succeeded, "total": len(tasks)})
	if err != nil {
		return r.settle(ctx, tc, ToolStatusFailed, nil, "子代理结果编码失败")
	}
	if succeeded == 0 {
		return r.settle(ctx, tc, ToolStatusFailed, raw, "全部子代理都失败了")
	}
	return r.settle(ctx, tc, ToolStatusSucceeded, raw, "")
}

// pickTools 子任务限定的工具 ∩ 父运行的读工具（限定为空 = 全部读工具）。
func pickTools(readTools, wanted []string) []string {
	if len(wanted) == 0 {
		return readTools
	}
	allowed := make(map[string]struct{}, len(readTools))
	for _, t := range readTools {
		allowed[t] = struct{}{}
	}
	picked := make([]string, 0, len(wanted))
	for _, t := range wanted {
		if _, ok := allowed[t]; ok {
			picked = append(picked, t)
		}
	}
	return picked
}

// publicReason 子运行错误的对外说明：业务错误用其文案，其余通用文案。
func publicReason(err error) string {
	if ke, ok := err.(interface{ GetMessage() string }); ok && ke.GetMessage() != "" {
		return ke.GetMessage()
	}
	return genericRunError
}

// subagentCollector 收集子运行的事件：会话 ID、最终文本、是否读过外部数据、结束状态与用量。
type subagentCollector struct {
	conversationID string
	text           strings.Builder
	status         string
	failure        string
	tainted        bool
	untrusted      bool
	// steps / promptTokens / completionTokens 子运行的用量（计入父运行）。
	steps                          int
	promptTokens, completionTokens int64
}

func (c *subagentCollector) emit(ev Event) error {
	switch ev.Type {
	case EventConversation:
		if p, ok := ev.Payload.(ConversationPayload); ok {
			c.conversationID = p.ID
		}
	case EventTextDelta:
		if p, ok := ev.Payload.(DeltaPayload); ok {
			c.text.WriteString(p.Text)
		}
	case EventToolCall:
		c.text.Reset()
	case EventToolResult:
		if p, ok := ev.Payload.(ToolCallPayload); ok && strings.HasPrefix(string(p.Output), externalContentPrefix) {
			c.tainted = true
		}
	case EventDone:
		if p, ok := ev.Payload.(DonePayload); ok {
			c.status = p.Status
			c.steps, c.promptTokens, c.completionTokens = p.Steps, p.PromptTokens, p.CompletionTokens
			if p.Tainted {
				c.tainted = true
			}
			if p.Untrusted {
				c.untrusted = true
			}
		}
	case EventError:
		if p, ok := ev.Payload.(ErrorPayload); ok {
			c.failure = p.Message
		}
	}
	return nil
}
