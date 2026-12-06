package biz

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type memMemoryRepo struct {
	mu    sync.Mutex
	items map[string]*Memory
}

func (r *memMemoryRepo) Get(_ context.Context, id string) (*Memory, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	m, ok := r.items[id]
	if !ok {
		return nil, ErrMemoryNotFound
	}
	cp := *m
	return &cp, nil
}

func (r *memMemoryRepo) List(_ context.Context, f MemoryFilter, _, _ int64) ([]*Memory, int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []*Memory
	for _, m := range r.items {
		if (f.Scope == "" || m.Scope == f.Scope) && (f.ScopeKey == "" || m.ScopeKey == f.ScopeKey) && (f.Status == "" || m.Status == f.Status) {
			cp := *m
			out = append(out, &cp)
		}
	}
	return out, int64(len(out)), nil
}

func (r *memMemoryRepo) Review(_ context.Context, id string, approved bool, userID string) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	m, ok := r.items[id]
	if !ok || m.Status != MemoryPending {
		return false, nil
	}
	m.Status, m.ReviewedBy = MemoryRejected, userID
	if approved {
		m.Status = MemoryActive
	}
	now := time.Now()
	m.ReviewTime = &now
	return true, nil
}

func (r *memMemoryRepo) SoftDelete(_ context.Context, id string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.items[id]; !ok {
		return ErrMemoryNotFound
	}
	delete(r.items, id)
	return nil
}

// 复核：只有 pending 能复核；批准 → active、驳回 → rejected；再次复核 409；删除后 404；显示名补齐。
func TestMemoryUsecase(t *testing.T) {
	t.Parallel()
	const (
		pendingID = "018f3e1a-0000-7000-8000-00000000f001"
		activeID  = "018f3e1a-0000-7000-8000-00000000f002"
		reviewer  = "018f3e1a-0000-7000-8000-0000000000aa"
	)
	repo := &memMemoryRepo{items: map[string]*Memory{
		pendingID: {ID: pendingID, Scope: MemoryScopeAgent, ScopeKey: "a", Content: "x", Status: MemoryPending, SourceUserID: "u1"},
		activeID:  {ID: activeID, Scope: MemoryScopeUser, ScopeKey: "u", Content: "y", Status: MemoryActive},
	}}
	uc := NewMemoryUsecase(repo, dirStub{"u1": "张三", reviewer: "审核员"})
	ctx := context.Background()
	if _, err := uc.Review(ctx, reviewer, activeID, true); !errors.Is(err, ErrMemoryState) {
		t.Fatalf("review active error = %v", err)
	}
	m, err := uc.Review(ctx, reviewer, pendingID, true)
	if err != nil || m.Status != MemoryActive || m.ReviewedByName != "审核员" || m.SourceUserName != "张三" {
		t.Fatalf("Review = %+v, %v", m, err)
	}
	if _, err := uc.Review(ctx, reviewer, pendingID, false); !errors.Is(err, ErrMemoryState) {
		t.Fatalf("second review error = %v", err)
	}
	if _, err := uc.Review(ctx, reviewer, "not-a-uuid", true); !errors.Is(err, ErrMemoryNotFound) {
		t.Fatalf("invalid id error = %v", err)
	}
	items, total, err := uc.List(ctx, MemoryFilter{Status: MemoryActive}, 1, 10)
	if err != nil || total != 2 || len(items) != 2 {
		t.Fatalf("List = %d, %v", total, err)
	}
	if err := uc.Delete(ctx, activeID); err != nil {
		t.Fatal(err)
	}
	if err := uc.Delete(ctx, activeID); !errors.Is(err, ErrMemoryNotFound) {
		t.Fatalf("double delete error = %v", err)
	}
}
