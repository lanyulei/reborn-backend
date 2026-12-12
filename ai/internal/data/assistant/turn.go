package data

import (
	"context"
	"errors"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	basedata "github.com/lanyulei/reborn/backend/ai/internal/data"

	"github.com/jackc/pgx/v5"
)

var _ biz.TurnRecorder = (*turnRepo)(nil)

// turnRepo 轮次度量（assistant_turn）的 PostgreSQL 实现。
type turnRepo struct {
	data *basedata.Data
}

// NewTurnRepo new a turnRepo.
func NewTurnRepo(data *basedata.Data) *turnRepo { return &turnRepo{data: data} }

// Record implements biz.TurnRecorder。
func (r *turnRepo) Record(ctx context.Context, t *biz.Turn) error {
	var originID any
	if t.OriginID != "" {
		originID = t.OriginID
	}
	if _, err := r.data.Pool.Exec(ctx,
		`INSERT INTO assistant_turn (id, conversation_id, user_id, origin_id, kind, model, status, steps, prompt_tokens, completion_tokens,
		   duration_ms, tool_calls, tool_failures, writes_approved, writes_rejected, compacted,
		   strong_steps, fallback_steps, guard_blocks, auto_approved, verify_status)
		 VALUES ($1, $2, $3, $4::uuid, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21)`,
		t.ID, t.ConversationID, t.UserID, originID, t.Kind, truncateBytes(t.Model, 64), t.Status, t.Steps, t.PromptTokens, t.CompletionToks,
		min(t.Duration.Milliseconds(), 1<<31-1), t.ToolCalls, t.ToolFailures, t.WritesApproved, t.WritesRejected, t.Compacted,
		t.StrongSteps, t.FallbackSteps, t.GuardBlocks, t.AutoApproved, t.VerifyStatus); err != nil {
		return fmt.Errorf("insert assistant turn: %w", err)
	}
	return nil
}

// Feedback implements biz.TurnRecorder：只有该会话的本人能评；覆盖上一次评价。
func (r *turnRepo) Feedback(ctx context.Context, turnID, userID string, score int, note string) error {
	tag, err := r.data.Pool.Exec(ctx,
		`UPDATE assistant_turn SET feedback = $3, feedback_note = $4, feedback_time = now()
		 WHERE id = $1::uuid AND user_id = $2::uuid`,
		turnID, userID, score, note)
	if err != nil {
		return fmt.Errorf("record assistant feedback: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrConversationNotFound
	}
	return nil
}

// errNoRows pgx 的无行哨兵（memory.go 的查重用）。
func errNoRows() error { return pgx.ErrNoRows }

// truncateBytes 按字节截断（列宽保护；模型名是 ASCII）。
func truncateBytes(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

var _ = errors.New
