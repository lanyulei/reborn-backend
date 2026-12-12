package data

import (
	"context"
	"errors"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/assistant"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/jackc/pgx/v5"
)

var _ biz.ConversationRepo = (*conversationRepo)(nil)

// conversationRepo 会话的 core 侧仓储（assistant_conversation：归属查询与软删；其余读写在 AI 数据面）。
type conversationRepo struct {
	data *basedata.Data
}

// NewConversationRepo new a conversationRepo.
func NewConversationRepo(data *basedata.Data) *conversationRepo { return &conversationRepo{data: data} }

// Owner implements biz.ConversationRepo。
func (r *conversationRepo) Owner(ctx context.Context, conversationID string) (string, error) {
	var userID string
	err := r.data.Pool.QueryRow(ctx, "SELECT user_id::text FROM assistant_conversation WHERE id = $1", conversationID).Scan(&userID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("get conversation owner: %w", err)
	}
	return userID, nil
}

// DiscardTx implements biz.ConversationRepo。
func (r *conversationRepo) DiscardTx(ctx context.Context, tx txrun.Tx, conversationIDs []string) error {
	if len(conversationIDs) == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx,
		"UPDATE assistant_conversation SET delete_time = now() WHERE (id = ANY($1::uuid[]) OR parent_id = ANY($1::uuid[])) AND delete_time IS NULL",
		conversationIDs); err != nil {
		return fmt.Errorf("soft delete conversations: %w", err)
	}
	return nil
}
