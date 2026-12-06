//go:build integration

package data

import (
	"context"
	"log/slog"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
)

// 记忆存储：写入与按作用域读取（只取生效、未过期的，倒序、限量）。
func TestIntegration_MemoryStore(t *testing.T) {
	d := newIntegrationData(t)
	ctx := context.Background()
	if _, err := d.Pool.Exec(ctx, "TRUNCATE TABLE agent_memory"); err != nil {
		t.Fatal(err)
	}
	store := NewMemoryStore(d, nil, slog.New(slog.DiscardHandler))
	const user = "018f3e1a-0000-7000-8000-00000000c001"
	past := time.Now().Add(-time.Hour)
	entries := []biz.MemoryEntry{
		{ID: "018f3e1a-0000-7000-8000-00000000f001", Scope: biz.MemoryScopeUser, Key: user, Content: "a", Status: biz.MemoryActive, SourceUserID: user},
		{ID: "018f3e1a-0000-7000-8000-00000000f002", Scope: biz.MemoryScopeUser, Key: user, Content: "b", Status: biz.MemoryActive, SourceUserID: user},
		{ID: "018f3e1a-0000-7000-8000-00000000f003", Scope: biz.MemoryScopeUser, Key: user, Content: "pending", Status: biz.MemoryPending, SourceUserID: user},
		{ID: "018f3e1a-0000-7000-8000-00000000f004", Scope: biz.MemoryScopeUser, Key: user, Content: "expired", Status: biz.MemoryActive, ExpireTime: &past},
		{ID: "018f3e1a-0000-7000-8000-00000000f005", Scope: biz.MemoryScopeObject, Key: "incident:i1", Content: "obj", Status: biz.MemoryActive},
		{ID: "018f3e1a-0000-7000-8000-00000000f006", Scope: biz.MemoryScopeObject, Key: "incident:i2", Content: "other", Status: biz.MemoryActive},
	}
	for _, e := range entries {
		if err := store.Save(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	items, err := store.Recall(ctx, []biz.MemoryScope{{Scope: biz.MemoryScopeUser, Key: user}, {Scope: biz.MemoryScopeObject, Key: "incident:i1"}}, "", 10)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]string, 0, len(items))
	for _, it := range items {
		got = append(got, it.Content)
	}
	if len(got) != 3 || got[0] != "obj" || got[1] != "b" || got[2] != "a" {
		t.Fatalf("Recall = %v", got)
	}
	if items, _ = store.Recall(ctx, []biz.MemoryScope{{Scope: biz.MemoryScopeUser, Key: user}}, "", 1); len(items) != 1 || items[0].Content != "b" {
		t.Fatalf("limited Recall = %+v", items)
	}
	if items, _ = store.Recall(ctx, nil, "", 10); items != nil {
		t.Fatal("no scopes → nil")
	}
	// 同作用域下内容相同、仍生效的记忆不重复写入；内容相同但已过期的不算重复。
	if err := store.Save(ctx, biz.MemoryEntry{ID: "018f3e1a-0000-7000-8000-00000000f007", Scope: biz.MemoryScopeUser, Key: user, Content: "a", Status: biz.MemoryPending}); err != nil {
		t.Fatal(err)
	}
	if err := store.Save(ctx, biz.MemoryEntry{ID: "018f3e1a-0000-7000-8000-00000000f008", Scope: biz.MemoryScopeUser, Key: user, Content: "expired", Status: biz.MemoryActive}); err != nil {
		t.Fatal(err)
	}
	var dupA, dupExpired int
	if err := d.Pool.QueryRow(ctx, "SELECT count(*) FROM agent_memory WHERE scope_key = $1 AND content = 'a'", user).Scan(&dupA); err != nil {
		t.Fatal(err)
	}
	if err := d.Pool.QueryRow(ctx, "SELECT count(*) FROM agent_memory WHERE scope_key = $1 AND content = 'expired'", user).Scan(&dupExpired); err != nil {
		t.Fatal(err)
	}
	if dupA != 1 || dupExpired != 2 {
		t.Fatalf("dedup: a=%d (want 1), expired=%d (want 2)", dupA, dupExpired)
	}
}
