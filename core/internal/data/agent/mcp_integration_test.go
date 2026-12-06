//go:build integration

package data

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/agent"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/operator"
)

// MCP 仓储：登记、锁行更新（撤销批准）、同步合并（新增待批准 / 同哈希保留 / 变化撤销 / 消失删除 / 无批准自动停用）、
// 复核、启用服务列表、软删。
func TestIntegration_McpRepo(t *testing.T) {
	d := newIntegrationAgentData(t)
	ctx := operator.WithID(context.Background(), testOperatorID)
	if _, err := d.Pool.Exec(ctx, "TRUNCATE TABLE agent_mcp_tool, agent_mcp_server"); err != nil {
		t.Fatal(err)
	}
	repo := NewMcpRepo(d)
	s := &biz.McpServer{
		ID: "018f3e1a-0000-7000-8000-000000000101", Name: "demo", Title: "演示", URL: "https://mcp.example.com/x",
		AuthType: biz.McpAuthBearer, Secret: []byte("sealed"), RoleIDs: []string{"018f3e1a-0000-7000-8000-00000000000a"}, SyncStatus: biz.McpSyncNever,
	}
	if err := repo.Create(ctx, s); err != nil {
		t.Fatal(err)
	}
	if err := repo.Create(ctx, &biz.McpServer{ID: "018f3e1a-0000-7000-8000-000000000102", Name: "demo", Title: "x", URL: "https://a/b", AuthType: "none", SyncStatus: "never"}); !errors.Is(err, biz.ErrMcpServerNameExists) {
		t.Fatalf("duplicate error = %v", err)
	}
	got, err := repo.Get(ctx, s.ID)
	if err != nil || got.Enabled || string(got.Secret) != "sealed" || len(got.RoleIDs) != 1 || got.CreateUser != testOperatorID {
		t.Fatalf("Get = %+v, %v", got, err)
	}

	tool := func(name, desc string) biz.McpTool {
		schema := json.RawMessage(`{"type":"object"}`)
		return biz.McpTool{Name: name, ToolName: aicontract.MCPToolName("demo", name), Description: desc, InputSchema: schema, Hash: name + ":" + desc}
	}
	if err := repo.SaveSync(ctx, s.ID, biz.McpSyncResult{Status: biz.McpSyncOK, Tools: []biz.McpTool{tool("a", "d1")}, Fingerprint: "https://old|none|"}); !errors.Is(err, biz.ErrMcpSyncStale) {
		t.Fatalf("stale fingerprint must be rejected: %v", err)
	}
	if err := repo.SaveSync(ctx, s.ID, biz.McpSyncResult{Status: biz.McpSyncOK, Tools: []biz.McpTool{tool("a", "d1"), tool("b", "d2")}, Fingerprint: got.ConnFingerprint()}); err != nil {
		t.Fatal(err)
	}
	got, _ = repo.Get(ctx, s.ID)
	if got.SyncStatus != biz.McpSyncChanged || got.ToolTotal != 2 || got.ToolApproved != 0 || got.SyncTime == nil {
		t.Fatalf("first sync = %+v", got)
	}
	if err := repo.Review(ctx, s.ID, []biz.McpToolReview{{Name: "a", Approved: true, ReadOnly: true}, {Name: "b", Approved: true}}); err != nil {
		t.Fatal(err)
	}
	if err := repo.Review(ctx, s.ID, []biz.McpToolReview{{Name: "zzz", Approved: true}}); !errors.Is(err, biz.ErrMcpToolNotFound) {
		t.Fatalf("review unknown error = %v", err)
	}
	// 启用。
	err = repo.Mutate(ctx, s.ID, func(cur *biz.McpServer) (*biz.McpServerMutation, error) {
		next := *cur
		next.Enabled = true
		return &biz.McpServerMutation{Next: &next}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	enabled, err := repo.ListEnabled(ctx)
	if err != nil || len(enabled) != 1 || enabled[0].Name != "demo" || len(enabled[0].RoleIDs) != 1 {
		t.Fatalf("ListEnabled = %+v, %v", enabled, err)
	}
	// 同哈希再同步：保留批准与只读；b 的描述变了：撤销批准、标 changed；c 新增；服务仍启用（a 仍批准）。
	if err := repo.SaveSync(ctx, s.ID, biz.McpSyncResult{Status: biz.McpSyncOK, Tools: []biz.McpTool{tool("a", "d1"), tool("b", "changed"), tool("c", "d3")}}); err != nil {
		t.Fatal(err)
	}
	got, _ = repo.Get(ctx, s.ID)
	if got.SyncStatus != biz.McpSyncChanged || got.ToolTotal != 3 || got.ToolApproved != 1 || !got.Enabled {
		t.Fatalf("merge sync = %+v", got)
	}
	for _, tl := range got.Tools {
		switch tl.Name {
		case "a":
			if !tl.Approved || !tl.ReadOnly || tl.Changed {
				t.Fatalf("a = %+v", tl)
			}
		case "b":
			if tl.Approved || !tl.Changed || tl.ReadOnly {
				t.Fatalf("b = %+v", tl)
			}
		}
	}
	// 同步失败只写同步列。
	if err := repo.SaveSync(ctx, s.ID, biz.McpSyncResult{Status: biz.McpSyncFailed, Error: "refused"}); err != nil {
		t.Fatal(err)
	}
	if got, _ = repo.Get(ctx, s.ID); got.SyncStatus != biz.McpSyncFailed || got.SyncError != "refused" || got.ToolTotal != 3 {
		t.Fatalf("failed sync = %+v", got)
	}
	// 地址变化：撤销全部批准 → 服务自动停用（由用例层设 Enabled=false，仓储按 RevokeTools 撤销）。
	err = repo.Mutate(ctx, s.ID, func(cur *biz.McpServer) (*biz.McpServerMutation, error) {
		next := *cur
		next.URL, next.Enabled = "https://mcp.example.com/y", false
		return &biz.McpServerMutation{Next: &next, RevokeTools: true}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, _ = repo.Get(ctx, s.ID); got.Enabled || got.ToolApproved != 0 {
		t.Fatalf("after revoke = %+v", got)
	}
	if enabled, _ = repo.ListEnabled(ctx); len(enabled) != 0 {
		t.Fatalf("ListEnabled after revoke = %d", len(enabled))
	}
	// 只剩 a 的同步：b、c 删除。
	if err := repo.SaveSync(ctx, s.ID, biz.McpSyncResult{Status: biz.McpSyncOK, Tools: []biz.McpTool{tool("a", "d1")}}); err != nil {
		t.Fatal(err)
	}
	if got, _ = repo.Get(ctx, s.ID); got.ToolTotal != 1 {
		t.Fatalf("prune = %+v", got)
	}
	// 列表与软删。
	items, total, err := repo.List(ctx, biz.McpServerFilter{Keyword: "demo"}, 1, 10)
	if err != nil || total != 1 || items[0].ToolTotal != 1 {
		t.Fatalf("List = %+v, %d, %v", items, total, err)
	}
	if err := repo.SoftDelete(ctx, s.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Get(ctx, s.ID); !errors.Is(err, biz.ErrMcpServerNotFound) {
		t.Fatalf("deleted Get error = %v", err)
	}
	if err := repo.SaveSync(ctx, s.ID, biz.McpSyncResult{Status: biz.McpSyncOK}); !errors.Is(err, biz.ErrMcpServerNotFound) {
		t.Fatalf("sync deleted error = %v", err)
	}
}
