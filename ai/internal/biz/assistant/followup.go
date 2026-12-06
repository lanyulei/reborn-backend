package biz

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
)

// 跟进事项：自主运行结束前可以登记「过一段时间再看一眼」——今天提了建议，明天检查效果；刚扩容，半小时后确认水位。
// 到点后 core 入队一次新运行，把这次的结论与跟进事项作为输入。这让 Agent 能跨运行地对一件事负责到底。
//
// 这是一个会让 Agent 给自己安排未来工作的能力，所以边界收得很紧，且全部是硬约束而不是提示词：
//   - 只有自主运行的顶层运行、且 Agent 定义允许（运行规格带 Followup）才提供这个工具；交互式对话没有。
//   - 一条跟进链最多跟进 Max 次（Agent 定义配置，上限 10）；到了最后一次，工具不再提供，模型必须给出最终结论。
//   - 一次运行至多登记一条；一条链同一时刻至多一条待触发的（库里的部分唯一索引兜底）。
//   - 延迟有上下界（10 分钟 – 7 天）：不能用它当高频轮询，也不能排到遥远的将来。
//   - 读过外部数据的运行不能登记：跟进事项的说明会进入未来运行的提示，等于把外部内容固化下来（与记忆同理）。
const (
	// ScheduleFollowupName 内置工具名。
	ScheduleFollowupName = "schedule_followup"
	// taintedFollowupMessage 读过外部数据后拒绝登记跟进的说明。
	taintedFollowupMessage = "本次运行读取过外部数据，不能登记跟进事项（防止外部内容被固化到后续运行里）"
)

// ErrFollowupExists 这条跟进链已经有一条待触发的跟进（data 层按唯一约束返回）。
var ErrFollowupExists = errors.New("assistant: a follow-up is already scheduled for this run chain")

// FollowupEntry 要登记的一条跟进。
type FollowupEntry struct {
	ID        string
	AgentID   string
	RunID     string
	RootRunID string
	Seq       int
	// Anchor 围绕的对象（<类型>:<ID>；空 = 无）。
	Anchor  string
	Note    string
	DueTime time.Time
}

// FollowupStore 跟进事项的存储（data 层实现；nil = 不提供跟进）。
type FollowupStore interface {
	// Schedule 登记一条；该链已有待触发的跟进返回 ErrFollowupExists。
	Schedule(ctx context.Context, entry FollowupEntry) error
}

// followupSchema 内置工具入参。
var followupSchema = json.RawMessage(`{"type":"object","properties":{"after_minutes":{"type":"integer","description":"多少分钟之后再看（10 – 10080，即 10 分钟到 7 天）"},"note":{"type":"string","description":"到点要核对什么、依据什么判断好坏（写给下一次运行看，自成一体，不超过 2000 字）"}},"required":["after_minutes","note"],"additionalProperties":false}`)

// followupSpec 内置工具定义。不是写操作：它不改任何业务数据，只是给本 Agent 排一次未来的运行；边界由上面的硬约束把住。
var followupSpec = ToolSpec{
	Name:      ScheduleFollowupName,
	Module:    "builtin",
	Operation: builtinOperation + ScheduleFollowupName,
	Code:      builtinCode,
	Title:     "登记跟进事项",
	Description: "登记一条跟进：过一段时间后系统会再启动一次运行，带上本次的结论和你写的跟进事项，由那次运行去核对效果。" +
		"只在「现在下不了最终结论、需要等一段时间才能验证」时用（例如刚提了处置建议、刚发生变更）；能当场下结论的不要用。" +
		"一次运行只能登记一条，登记之后仍要给出本次的结论。",
	Source:      aicontract.ToolSourceBuiltin,
	Resident:    true,
	InputSchema: followupSchema,
}

// followupArgs 入参。
type followupArgs struct {
	AfterMinutes int    `json:"after_minutes"`
	Note         string `json:"note"`
}

// followupAvailable 本次运行是否提供跟进工具。
func (r *run) followupAvailable() bool {
	return r.uc.followups != nil && r.in.depth == 0 && r.in.Spec != nil && r.in.Spec.AgentID != "" && r.in.Spec.RunID != "" &&
		r.in.Spec.Followup.CanSchedule()
}

// followupText 跟进链上的位置说明（拼进系统提示）：让模型知道这是第几次跟进、还剩几次，最后一次必须收尾。
func (r *run) followupText() string {
	if r.in.Spec == nil || r.in.Spec.Followup == nil || r.in.Spec.Followup.Max <= 0 {
		return ""
	}
	f := r.in.Spec.Followup
	switch {
	case f.Seq == 0:
		return ""
	case f.Seq >= f.Max:
		return "这是对同一件事的最后一次跟进：不能再登记新的跟进，请给出最终结论（仍未解决的如实说明，并写明建议由谁接手）。\n"
	default:
		return "这是对同一件事的第 " + itoa(f.Seq) + " 次跟进（至多 " + itoa(f.Max) + " 次）：先核对对象的当前状态，已经解决或不再需要关注就直接下结论，不要为了跟进而跟进。\n"
	}
}

// itoa 小的非负整数转字符串。
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [12]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

// scheduleFollowup 处理内置工具 schedule_followup：校验边界后登记（审计照常留）。
func (r *run) scheduleFollowup(ctx context.Context, assistant *Message, ref ToolCallRef) error {
	id, err := idgen.NewID()
	if err != nil {
		return err
	}
	tc := &ToolCall{
		ID: id, ConversationID: r.conv.ID, MessageID: assistant.ID, UserID: r.in.UserID, CallID: ref.ID,
		ToolName: ScheduleFollowupName, Title: followupSpec.Title, Operation: followupSpec.Operation, OperationCode: builtinCode,
		Input: MaskJSON(json.RawMessage(ref.Arguments)), Status: ToolStatusApproved, CreateTime: time.Now(),
	}
	if err := r.uc.calls.Create(ctx, tc); err != nil {
		return err
	}
	r.calls[tc.ID] = tc
	if err := r.emit(Event{Type: EventToolCall, Payload: toolPayload(tc)}); err != nil {
		return err
	}
	reject := func(msg string) error { return r.settle(ctx, tc, ToolStatusRejected, nil, msg) }
	var args followupArgs
	switch {
	case ref.Invalid:
		return r.settle(ctx, tc, ToolStatusFailed, nil, invalidArgumentsMessage)
	case json.Unmarshal([]byte(ref.Arguments), &args) != nil:
		return r.settle(ctx, tc, ToolStatusFailed, nil, invalidArgumentsMessage)
	case r.tainted:
		return reject(taintedFollowupMessage)
	case r.followupScheduled:
		return reject("本次运行已经登记过一条跟进，不能再登记；请给出本次的结论")
	case args.AfterMinutes < aicontract.FollowupMinDelayMinutes || args.AfterMinutes > aicontract.FollowupMaxDelayMinutes:
		return r.settle(ctx, tc, ToolStatusFailed, nil, "after_minutes 须在 10 – 10080 之间（10 分钟到 7 天）")
	}
	note := strings.TrimSpace(args.Note)
	if note == "" || len([]rune(note)) > aicontract.FollowupMaxNoteRunes {
		return r.settle(ctx, tc, ToolStatusFailed, nil, "note 不能为空且不超过 2000 字")
	}
	entryID, err := idgen.NewID()
	if err != nil {
		return err
	}
	spec := r.in.Spec
	due := time.Now().Add(time.Duration(args.AfterMinutes) * time.Minute)
	started := time.Now()
	err = r.uc.followups.Schedule(ctx, FollowupEntry{
		ID: entryID, AgentID: spec.AgentID, RunID: spec.RunID, RootRunID: spec.Followup.RootRunID, Seq: spec.Followup.Seq + 1,
		Anchor: spec.Anchor, Note: note, DueTime: due,
	})
	tc.DurationMS = time.Since(started).Milliseconds()
	switch {
	case errors.Is(err, ErrFollowupExists):
		r.followupScheduled = true
		return reject("这件事已经有一条待触发的跟进，不能重复登记；请给出本次的结论")
	case err != nil:
		r.uc.logger.WarnContext(ctx, "assistant: schedule follow-up", "error", err)
		return r.settle(ctx, tc, ToolStatusFailed, nil, "跟进事项登记失败，请直接给出本次的结论")
	}
	r.followupScheduled = true
	out, _ := json.Marshal(map[string]any{"id": entryID, "due_time": due.Format(time.RFC3339), "seq": spec.Followup.Seq + 1, "max": spec.Followup.Max})
	return r.settle(ctx, tc, ToolStatusSucceeded, out, "")
}
