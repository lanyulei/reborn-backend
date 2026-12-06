package biz

import (
	"context"
	"strings"
	"time"

	agentv1 "github.com/lanyulei/reborn/backend/core/api/agent/v1"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"

	"github.com/go-kratos/kratos/v3/errors"
)

// 记忆：助手沉淀的长期事实，按作用域存（user / object / agent）。写入在数据面（内置工具 remember），这里只做复核、删除、查询。

// 记忆作用域与状态（与库表 CHECK 一致；数据面同一套字面量）。
const (
	MemoryScopeUser   = "user"
	MemoryScopeObject = "object"
	MemoryScopeAgent  = "agent"

	MemoryPending  = "pending"
	MemoryActive   = "active"
	MemoryRejected = "rejected"
)

// 哨兵错误。
var (
	ErrMemoryNotFound = errors.NotFound(agentv1.ErrorReason_AGENT_MEMORY_NOT_FOUND.String(), "memory not found")
	ErrMemoryState    = errors.Conflict(agentv1.ErrorReason_AGENT_MEMORY_STATE.String(), "memory is not pending review")
)

// Memory 记忆（DO）。
type Memory struct {
	ID             string
	Scope          string
	ScopeKey       string
	Content        string
	Status         string
	SourceUserID   string
	SourceUserName string
	SourceAgentID  string
	ConversationID string
	ReviewedBy     string
	ReviewedByName string
	ReviewTime     *time.Time
	ExpireTime     *time.Time
	CreateTime     time.Time
}

// MemoryFilter 列表过滤。
type MemoryFilter struct {
	Scope    string
	ScopeKey string
	Status   string
}

// MemoryRepo 记忆仓储（data 层实现）。
type MemoryRepo interface {
	// Get 按 ID 取；不存在返回 ErrMemoryNotFound。
	Get(ctx context.Context, id string) (*Memory, error)
	// List 分页，按创建时间倒序。
	List(ctx context.Context, filter MemoryFilter, page, pageSize int64) ([]*Memory, int64, error)
	// Review pending → active / rejected（条件更新）；不是 pending 返回 false。
	Review(ctx context.Context, id string, approved bool, userID string) (bool, error)
	// SoftDelete 软删；不存在返回 ErrMemoryNotFound。
	SoftDelete(ctx context.Context, id string) error
}

// MemoryUsecase 记忆管理用例。
type MemoryUsecase struct {
	repo MemoryRepo
	dir  Directory
}

// NewMemoryUsecase new a MemoryUsecase.
func NewMemoryUsecase(repo MemoryRepo, dir Directory) *MemoryUsecase {
	return &MemoryUsecase{repo: repo, dir: dir}
}

// List 分页。
func (uc *MemoryUsecase) List(ctx context.Context, filter MemoryFilter, page, pageSize int64) ([]*Memory, int64, error) {
	filter.ScopeKey = strings.TrimSpace(filter.ScopeKey)
	page, pageSize = paging.Normalize(page, pageSize)
	items, total, err := uc.repo.List(ctx, filter, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	if err := uc.fillNames(ctx, items); err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

// Review 复核待确认的记忆。
func (uc *MemoryUsecase) Review(ctx context.Context, userID, id string, approved bool) (*Memory, error) {
	if !idgen.IsUUIDFold(id) {
		return nil, ErrMemoryNotFound
	}
	ok, err := uc.repo.Review(ctx, id, approved, userID)
	if err != nil {
		return nil, err
	}
	if !ok {
		if _, err := uc.repo.Get(ctx, id); err != nil {
			return nil, err
		}
		return nil, ErrMemoryState
	}
	m, err := uc.repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := uc.fillNames(ctx, []*Memory{m}); err != nil {
		return nil, err
	}
	return m, nil
}

// Delete 软删。
func (uc *MemoryUsecase) Delete(ctx context.Context, id string) error {
	if !idgen.IsUUIDFold(id) {
		return ErrMemoryNotFound
	}
	return uc.repo.SoftDelete(ctx, id)
}

// fillNames 补齐写入者与复核人显示名。
func (uc *MemoryUsecase) fillNames(ctx context.Context, items []*Memory) error {
	if uc.dir == nil || len(items) == 0 {
		return nil
	}
	ids := make([]string, 0, 2*len(items))
	for _, m := range items {
		if m.SourceUserID != "" {
			ids = append(ids, m.SourceUserID)
		}
		if m.ReviewedBy != "" {
			ids = append(ids, m.ReviewedBy)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	names, err := uc.dir.UserNames(ctx, dedupe(ids))
	if err != nil {
		return err
	}
	for _, m := range items {
		m.SourceUserName = names[m.SourceUserID]
		m.ReviewedByName = names[m.ReviewedBy]
	}
	return nil
}
