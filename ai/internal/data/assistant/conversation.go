// Package data 实现 assistant 域 biz 仓储与外部能力接口：PostgreSQL 仓储
// （手写参数化 SQL）、OpenAI 兼容模型客户端、HTTP 回环执行器（出站 I/O 仅在本层）。
package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	basedata "github.com/lanyulei/reborn/backend/ai/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
)

// 编译期断言锁住 biz 契约。
var (
	_ biz.ConversationRepo   = (*conversationRepo)(nil)
	_ biz.ConversationPurger = (*conversationRepo)(nil)
)

// conversationSelectColumns 会话查询列序，与 scanConversation 一一对应。
const conversationSelectColumns = "id, user_id, COALESCE(parent_id::text, ''), title, create_time, update_time, COALESCE(summary, ''), summary_seq, tainted, untrusted, plan"

func scanConversation(scan func(dest ...any) error) (*biz.Conversation, error) {
	var c biz.Conversation
	var plan []byte
	if err := scan(&c.ID, &c.UserID, &c.ParentID, &c.Title, &c.CreateTime, &c.UpdateTime, &c.Summary, &c.SummarySeq, &c.Tainted, &c.Untrusted, &plan); err != nil {
		return nil, err
	}
	if plan != nil {
		c.Plan = json.RawMessage(plan)
	}
	return &c, nil
}

// conversationRepo 会话仓储的 PostgreSQL 实现。
type conversationRepo struct {
	data *basedata.Data
}

// NewConversationRepo new a conversationRepo.
func NewConversationRepo(data *basedata.Data) *conversationRepo {
	return &conversationRepo{data: data}
}

// Create implements biz.ConversationRepo.
func (r *conversationRepo) Create(ctx context.Context, c *biz.Conversation) error {
	_, err := r.data.Pool.Exec(ctx,
		`INSERT INTO assistant_conversation (id, user_id, parent_id, title, create_time, update_time)
		 VALUES ($1, $2, $3::uuid, $4, $5, $6)`,
		c.ID, c.UserID, dbx.NilIfEmpty(c.ParentID), c.Title, c.CreateTime, c.UpdateTime)
	if err != nil {
		return fmt.Errorf("insert assistant conversation: %w", err)
	}
	return nil
}

// Get implements biz.ConversationRepo：按用户隔离，他人/已删除同样 404。
func (r *conversationRepo) Get(ctx context.Context, id, userID string) (*biz.Conversation, error) {
	row := r.data.Pool.QueryRow(ctx,
		"SELECT "+conversationSelectColumns+
			" FROM assistant_conversation WHERE id = $1 AND user_id = $2 AND delete_time IS NULL", id, userID)
	c, err := scanConversation(row.Scan)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, biz.ErrConversationNotFound
		}
		return nil, fmt.Errorf("get assistant conversation: %w", err)
	}
	return c, nil
}

// List implements biz.ConversationRepo：本人会话按最近活动倒序分页。
func (r *conversationRepo) List(ctx context.Context, userID string, page, pageSize int64) ([]*biz.Conversation, int64, error) {
	var total int64
	if err := r.data.Pool.QueryRow(ctx,
		"SELECT count(*) FROM assistant_conversation WHERE user_id = $1 AND delete_time IS NULL", userID).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count assistant conversations: %w", err)
	}
	if total == 0 {
		return nil, 0, nil
	}
	rows, err := r.data.Pool.Query(ctx,
		"SELECT "+conversationSelectColumns+
			" FROM assistant_conversation WHERE user_id = $1 AND delete_time IS NULL"+
			" ORDER BY update_time DESC, id DESC LIMIT $2 OFFSET $3",
		userID, pageSize, (page-1)*pageSize)
	if err != nil {
		return nil, 0, fmt.Errorf("list assistant conversations: %w", err)
	}
	defer rows.Close()
	items := make([]*biz.Conversation, 0, pageSize)
	for rows.Next() {
		c, err := scanConversation(rows.Scan)
		if err != nil {
			return nil, 0, fmt.Errorf("scan assistant conversation: %w", err)
		}
		items = append(items, c)
	}
	return items, total, rows.Err()
}

// Touch implements biz.ConversationRepo.
func (r *conversationRepo) Touch(ctx context.Context, id string, at time.Time) error {
	if _, err := r.data.Pool.Exec(ctx,
		"UPDATE assistant_conversation SET update_time = $2 WHERE id = $1", id, at); err != nil {
		return fmt.Errorf("touch assistant conversation: %w", err)
	}
	return nil
}

// SoftDelete implements biz.ConversationRepo：本人会话软删；删成功时派生的子代理会话（同一归属）一并软删，同一事务。
func (r *conversationRepo) SoftDelete(ctx context.Context, id, userID string, at time.Time) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx,
			"UPDATE assistant_conversation SET delete_time = $3 WHERE id = $1 AND user_id = $2 AND delete_time IS NULL",
			id, userID, at)
		if err != nil {
			return fmt.Errorf("soft delete assistant conversation: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return biz.ErrConversationNotFound
		}
		if _, err := tx.Exec(ctx,
			"UPDATE assistant_conversation SET delete_time = $3 WHERE parent_id = $1 AND user_id = $2 AND delete_time IS NULL",
			id, userID, at); err != nil {
			return fmt.Errorf("soft delete child conversations: %w", err)
		}
		return nil
	})
}

// AcquireLease implements biz.ConversationRepo：单语句条件更新，多实例互斥；到期时间与过期
// 判定都用数据库时钟。
func (r *conversationRepo) AcquireLease(ctx context.Context, id, userID, token string, ttl time.Duration) (bool, error) {
	tag, err := r.data.Pool.Exec(ctx,
		`UPDATE assistant_conversation SET run_token = $3, run_lease_until = now() + make_interval(secs => $4::float8)
		 WHERE id = $1 AND user_id = $2 AND delete_time IS NULL
		   AND (run_token IS NULL OR run_lease_until < now())`,
		id, userID, token, ttl.Seconds())
	if err != nil {
		return false, fmt.Errorf("acquire assistant lease: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// RenewLease implements biz.ConversationRepo：属主校验，仅本轮 token 可续。
func (r *conversationRepo) RenewLease(ctx context.Context, id, token string, ttl time.Duration) (bool, error) {
	tag, err := r.data.Pool.Exec(ctx,
		"UPDATE assistant_conversation SET run_lease_until = now() + make_interval(secs => $3::float8) WHERE id = $1 AND run_token = $2",
		id, token, ttl.Seconds())
	if err != nil {
		return false, fmt.Errorf("renew assistant lease: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// ReleaseLease implements biz.ConversationRepo：属主校验，仅本轮 token 可释放。
func (r *conversationRepo) ReleaseLease(ctx context.Context, id, token string) error {
	if _, err := r.data.Pool.Exec(ctx,
		"UPDATE assistant_conversation SET run_token = NULL, run_lease_until = NULL WHERE id = $1 AND run_token = $2",
		id, token); err != nil {
		return fmt.Errorf("release assistant lease: %w", err)
	}
	return nil
}

// SaveSummary implements biz.ConversationRepo：只向前推进（summary_seq 更小才写）；不满足不写、不报错。
func (r *conversationRepo) SaveSummary(ctx context.Context, id, summary string, upToSeq int32) error {
	if _, err := r.data.Pool.Exec(ctx,
		"UPDATE assistant_conversation SET summary = $2, summary_seq = $3 WHERE id = $1 AND summary_seq < $3 AND delete_time IS NULL",
		id, summary, upToSeq); err != nil {
		return fmt.Errorf("save assistant summary: %w", err)
	}
	return nil
}

// SavePlan implements biz.ConversationRepo（nil = 清空）。
func (r *conversationRepo) SavePlan(ctx context.Context, id string, plan json.RawMessage) error {
	if _, err := r.data.Pool.Exec(ctx, "UPDATE assistant_conversation SET plan = $2::jsonb WHERE id = $1", id, dbx.NilIfEmptyBytes([]byte(plan))); err != nil {
		return fmt.Errorf("save assistant plan: %w", err)
	}
	return nil
}

// MarkTainted implements biz.ConversationRepo（幂等）。
func (r *conversationRepo) MarkTainted(ctx context.Context, id string) error {
	if _, err := r.data.Pool.Exec(ctx,
		"UPDATE assistant_conversation SET tainted = true WHERE id = $1 AND NOT tainted", id); err != nil {
		return fmt.Errorf("mark assistant conversation tainted: %w", err)
	}
	return nil
}

// MarkUntrusted implements biz.ConversationRepo（幂等）。
func (r *conversationRepo) MarkUntrusted(ctx context.Context, id string) error {
	if _, err := r.data.Pool.Exec(ctx,
		"UPDATE assistant_conversation SET untrusted = true WHERE id = $1 AND NOT untrusted", id); err != nil {
		return fmt.Errorf("mark assistant conversation untrusted: %w", err)
	}
	return nil
}

// PurgeDeleted 物理删除软删超过 keep 的会话及其消息、工具调用审计，每次至多 limit 个会话；返回删除的会话数。
// 自主运行的会话由 core 在清理运行记录时软删，用户删除的会话也经这里真正清掉（三张表之间没有外键级联）。
func (r *conversationRepo) PurgeDeleted(ctx context.Context, keep time.Duration, limit int) (int, error) {
	var n int
	err := dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx,
			`SELECT id FROM assistant_conversation WHERE delete_time IS NOT NULL AND delete_time < now() - make_interval(secs => $1::float8)
			 ORDER BY delete_time LIMIT $2 FOR UPDATE SKIP LOCKED`, keep.Seconds(), limit)
		if err != nil {
			return fmt.Errorf("select purgeable conversations: %w", err)
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return fmt.Errorf("scan purgeable conversations: %w", err)
		}
		if len(ids) == 0 {
			return nil
		}
		for _, stmt := range []string{
			"DELETE FROM assistant_tool_call WHERE conversation_id = ANY($1::uuid[])",
			"DELETE FROM assistant_message WHERE conversation_id = ANY($1::uuid[])",
			"DELETE FROM assistant_conversation WHERE id = ANY($1::uuid[])",
		} {
			if _, err := tx.Exec(ctx, stmt, ids); err != nil {
				return fmt.Errorf("purge conversations: %w", err)
			}
		}
		n = len(ids)
		return nil
	})
	return n, err
}
