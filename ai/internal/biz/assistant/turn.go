package biz

import (
	"context"
	"time"
)

// 轮次度量（assistant_turn）：每一轮对话 / 自主运行结束时写一行——模型、步数、用量、耗时、工具与写操作计数、是否压缩。
// 用户反馈（有帮助 / 没帮助）之后更新到同一行。它是质量看板、工具统计与技能蒸馏挑选样本的数据源。

// 轮次种类。
const (
	TurnKindChat     = "chat"
	TurnKindConfirm  = "confirm"
	TurnKindAgent    = "agent"
	TurnKindSubagent = "subagent"
)

// Turn 一轮的度量。
type Turn struct {
	ID             string
	ConversationID string
	UserID         string
	// OriginID 发起方标识（不带语义，本包不解释）：自主运行为运行规格里的 Agent；交互对话为空。
	OriginID       string
	Kind           string
	Model          string
	Status         string
	Steps          int
	PromptTokens   int64
	CompletionToks int64
	Duration       time.Duration
	ToolCalls      int
	ToolFailures   int
	WritesApproved int
	WritesRejected int
	Compacted      bool
	// StrongSteps 走强档模型的步数；FallbackSteps 改走备用接入点的步数；GuardBlocks 被参数校验 / 重复调用检测拦下的调用数；
	// AutoApproved 自动放行的写操作数；VerifyStatus 结论核验结果（空 = 没有核验）。
	StrongSteps   int
	FallbackSteps int
	GuardBlocks   int
	AutoApproved  int
	VerifyStatus  string
}

// TurnRecorder 轮次度量的存储（data 层实现；nil = 不记）。
type TurnRecorder interface {
	// Record 写入一轮（失败只记日志，不影响对话）。
	Record(ctx context.Context, t *Turn) error
	// Feedback 用户对某轮的评价：score 1 / -1；只有该会话的本人能评。不存在或不属于本人返回 ErrConversationNotFound。
	Feedback(ctx context.Context, turnID, userID string, score int, note string) error
}

// recordTurn 在一轮结束时写度量（独立短超时，不随请求取消）。
func (r *run) recordTurn(ctx context.Context) {
	if r.uc.turns == nil || r.turnID == "" {
		return
	}
	kind := TurnKindChat
	switch {
	case r.in.depth > 0:
		kind = TurnKindSubagent
	case r.in.Spec != nil && r.in.Spec.AgentID != "":
		kind = TurnKindAgent
	case r.in.Confirm != nil:
		kind = TurnKindConfirm
	}
	status := r.outcome
	if status == "" {
		status = "failed"
	}
	t := &Turn{
		ID: r.turnID, ConversationID: r.conv.ID, UserID: r.in.UserID, Kind: kind, Model: r.lastModel, Status: status,
		Steps: r.steps, PromptTokens: r.promptTokens, CompletionToks: r.completionTokens, Duration: time.Since(r.started),
		ToolCalls: r.toolCallCount, ToolFailures: r.toolFailureCount, WritesApproved: r.writesApproved, WritesRejected: r.writesRejected,
		Compacted: r.compacted, StrongSteps: r.esc.used, FallbackSteps: r.fallbackSteps, GuardBlocks: r.guardBlocks, AutoApproved: r.autoApproved,
	}
	if r.verification != nil {
		t.VerifyStatus = r.verification.Status
	}
	if r.in.Spec != nil {
		t.OriginID = r.in.Spec.AgentID
	}
	wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	if err := r.uc.turns.Record(wctx, t); err != nil {
		r.uc.logger.WarnContext(ctx, "assistant: record turn", "conversation", r.conv.ID, "error", err)
	}
}

// Feedback 用户对某轮的评价（score 1 / -1，note 可选）。
func (uc *ConversationUsecase) Feedback(ctx context.Context, userID, turnID string, score int, note string) error {
	if uc.turns == nil {
		return nil
	}
	if score != 1 && score != -1 {
		return ErrInvalidFeedback
	}
	return uc.turns.Feedback(ctx, turnID, userID, score, truncateRunes(note, 500))
}
