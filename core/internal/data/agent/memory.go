package data

import (
	"context"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/agent"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
)

var _ biz.MemoryRepo = (*memoryRepo)(nil)

// memoryColumns 记忆查询列序（m 为表别名），与 scanMemory 对应。
const memoryColumns = "m.id::text, m.scope, m.scope_key, m.content, m.status, COALESCE(m.source_user_id::text, ''), COALESCE(m.source_agent_id::text, ''), " +
	"COALESCE(m.conversation_id::text, ''), COALESCE(m.reviewed_by::text, ''), m.review_time, m.expire_time, m.create_time"

func scanMemory(scan func(dest ...any) error) (*biz.Memory, error) {
	var m biz.Memory
	if err := scan(&m.ID, &m.Scope, &m.ScopeKey, &m.Content, &m.Status, &m.SourceUserID, &m.SourceAgentID, &m.ConversationID, &m.ReviewedBy,
		&m.ReviewTime, &m.ExpireTime, &m.CreateTime); err != nil {
		return nil, err
	}
	return &m, nil
}

// memoryRepo 记忆仓储的 PostgreSQL 实现。
type memoryRepo struct {
	data *basedata.Data
}

// NewMemoryRepo new a memoryRepo.
func NewMemoryRepo(data *basedata.Data) *memoryRepo {
	return &memoryRepo{data: data}
}

// Get implements biz.MemoryRepo.
func (r *memoryRepo) Get(ctx context.Context, id string) (*biz.Memory, error) {
	m, err := scanMemory(r.data.Pool.QueryRow(ctx, "SELECT "+memoryColumns+" FROM agent_memory m WHERE m.id = $1 AND m.delete_time IS NULL", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrMemoryNotFound, "get agent memory")
	}
	return m, nil
}

// List implements biz.MemoryRepo，按创建时间倒序。
func (r *memoryRepo) List(ctx context.Context, filter biz.MemoryFilter, page, pageSize int64) ([]*biz.Memory, int64, error) {
	cond := dbx.Where().Alive("m")
	if filter.Scope != "" {
		cond.And("m.scope = ?", filter.Scope)
	}
	if filter.ScopeKey != "" {
		cond.And("m.scope_key = ?", filter.ScopeKey)
	}
	if filter.Status != "" {
		cond.And("m.status = ?", filter.Status)
	}
	items := make([]*biz.Memory, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "agent memories", Select: memoryColumns, From: "agent_memory m", Where: cond,
		Sort: dbx.Sort{"": "m.create_time DESC, m.id DESC"}, Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			m, err := scanMemory(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, m)
			return nil
		},
	})
	if err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

// Review implements biz.MemoryRepo：pending → active / rejected。
func (r *memoryRepo) Review(ctx context.Context, id string, approved bool, userID string) (bool, error) {
	status := biz.MemoryRejected
	if approved {
		status = biz.MemoryActive
	}
	tag, err := r.data.Pool.Exec(ctx,
		"UPDATE agent_memory SET status = $2, reviewed_by = $3::uuid, review_time = now(), update_time = now() WHERE id = $1 AND status = $4 AND delete_time IS NULL",
		id, status, dbx.NilIfEmpty(userID), biz.MemoryPending)
	if err != nil {
		return false, fmt.Errorf("review agent memory: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// SoftDelete implements biz.MemoryRepo.
func (r *memoryRepo) SoftDelete(ctx context.Context, id string) error {
	tag, err := r.data.Pool.Exec(ctx, "UPDATE agent_memory SET delete_time = now(), update_time = now() WHERE id = $1 AND delete_time IS NULL", id)
	if err != nil {
		return fmt.Errorf("delete agent memory: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrMemoryNotFound
	}
	return nil
}
