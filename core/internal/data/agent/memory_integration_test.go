//go:build integration

package data

import (
	"context"
	"errors"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/agent"
)

// 记忆仓储：列表过滤、复核的条件更新、软删。
func TestIntegration_MemoryRepo(t *testing.T) {
	d := newIntegrationAgentData(t)
	ctx := context.Background()
	if _, err := d.Pool.Exec(ctx, "TRUNCATE TABLE agent_memory"); err != nil {
		t.Fatal(err)
	}
	const (
		pendingID = "018f3e1a-0000-7000-8000-00000000f001"
		activeID  = "018f3e1a-0000-7000-8000-00000000f002"
	)
	if _, err := d.Pool.Exec(ctx,
		`INSERT INTO agent_memory (id, scope, scope_key, content, status, source_user_id) VALUES
		 ($1, 'agent', 'a1', 'pending fact', 'pending', $3), ($2, 'user', 'u1', 'active fact', 'active', $3)`,
		pendingID, activeID, testOperatorID); err != nil {
		t.Fatal(err)
	}
	repo := NewMemoryRepo(d)
	items, total, err := repo.List(ctx, biz.MemoryFilter{Status: biz.MemoryPending}, 1, 10)
	if err != nil || total != 1 || items[0].ID != pendingID || items[0].SourceUserID != testOperatorID {
		t.Fatalf("List = %+v, %d, %v", items, total, err)
	}
	if ok, _ := repo.Review(ctx, activeID, true, testOperatorID); ok {
		t.Fatal("reviewing an active memory must fail")
	}
	ok, err := repo.Review(ctx, pendingID, false, testOperatorID)
	if err != nil || !ok {
		t.Fatalf("Review = %v, %v", ok, err)
	}
	m, err := repo.Get(ctx, pendingID)
	if err != nil || m.Status != biz.MemoryRejected || m.ReviewedBy != testOperatorID || m.ReviewTime == nil {
		t.Fatalf("after review = %+v, %v", m, err)
	}
	if err := repo.SoftDelete(ctx, activeID); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Get(ctx, activeID); !errors.Is(err, biz.ErrMemoryNotFound) {
		t.Fatalf("deleted Get error = %v", err)
	}
	if _, total, _ = repo.List(ctx, biz.MemoryFilter{}, 1, 10); total != 1 {
		t.Fatalf("total after delete = %d", total)
	}
}
