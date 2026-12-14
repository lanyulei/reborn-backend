//go:build integration

package data

import (
	"context"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	"github.com/lanyulei/reborn/backend/kit/operator"
)

// 模型变更审计落在统一变更记录表（audit_event，module = cmdb）：写入后按原有的各项条件都查得到，
// 别的模块的记录不会混进来。
func TestIntegration_SchemaAuditOnAuditEvent(t *testing.T) {
	d := openIntegrationCmdbData(t)
	ctx := context.Background()
	const (
		alice = "018f3e1a-1000-7000-8000-0000000000a1"
		model = "sa_it_model"
	)
	clear := func() {
		if _, err := d.Pool.Exec(context.Background(),
			"DELETE FROM audit_event WHERE scope = $1 OR object_id = 'sa_it_group' OR module = 'sa_it_other'", model); err != nil {
			t.Errorf("cleanup: %v", err)
		}
	}
	clear()
	t.Cleanup(clear)

	repo := NewSchemaAuditRepo(d)
	reqCtx := operator.WithActor(ctx, operator.Actor{Name: "sa_it_alice", IP: "10.0.0.9"})
	for _, a := range []*biz.SchemaAudit{
		{TargetType: biz.AuditTargetModel, TargetCode: model, TargetName: "测试模型", ModelCode: model, Action: biz.AuditActionCreate,
			Diff: map[string]any{"after": map[string]any{"name": "测试模型"}}, Operator: alice, RequestID: "sa-req-1"},
		{TargetType: biz.AuditTargetField, TargetCode: "ip", TargetName: "IP 地址", ModelCode: model, Action: biz.AuditActionUpdate,
			Diff: map[string]any{"before": map[string]any{"name": "IP"}, "after": map[string]any{"name": "IP 地址"}}, Operator: alice, RequestID: "sa-req-2"},
		{TargetType: biz.AuditTargetGroup, TargetCode: "sa_it_group", TargetName: "测试分组", Action: biz.AuditActionDelete},
	} {
		if err := repo.Insert(reqCtx, a); err != nil {
			t.Fatalf("Insert %s: %v", a.TargetCode, err)
		}
	}
	// 别的模块里同一个 scope 的记录：不得出现在模型变更审计里。
	if _, err := d.Pool.Exec(ctx, `INSERT INTO audit_event (id, module, object_type, object_id, scope, action)
		VALUES ('018f3e1a-1000-7000-8000-0000000000ff', 'sa_it_other', 'model', 'x', $1, 'create')`, model); err != nil {
		t.Fatalf("seed other module: %v", err)
	}

	list := func(f biz.SchemaAuditFilter) []*biz.SchemaAudit {
		t.Helper()
		items, total, err := repo.List(ctx, f, 1, 50)
		if err != nil || int(total) != len(items) {
			t.Fatalf("List(%+v): total = %d, items = %d, err = %v", f, total, len(items), err)
		}
		return items
	}
	byModel := list(biz.SchemaAuditFilter{ModelCode: model})
	if len(byModel) != 2 || byModel[0].TargetCode != "ip" || byModel[1].TargetCode != model {
		t.Fatalf("by model = %+v", byModel)
	}
	field := byModel[0]
	if field.TargetType != biz.AuditTargetField || field.TargetName != "IP 地址" || field.ModelCode != model || field.Action != biz.AuditActionUpdate ||
		field.Operator != alice || field.RequestID != "sa-req-2" || time.Since(field.CreateTime) > time.Minute {
		t.Fatalf("field audit = %+v", field)
	}
	if after, _ := field.Diff["after"].(map[string]any); after["name"] != "IP 地址" {
		t.Fatalf("diff = %v", field.Diff)
	}
	for name, c := range map[string]struct {
		filter biz.SchemaAuditFilter
		want   int
	}{
		"target type":   {biz.SchemaAuditFilter{ModelCode: model, TargetType: biz.AuditTargetModel}, 1},
		"action":        {biz.SchemaAuditFilter{ModelCode: model, Action: biz.AuditActionUpdate}, 1},
		"operator id":   {biz.SchemaAuditFilter{ModelCode: model, Operator: alice}, 2},
		"operator name": {biz.SchemaAuditFilter{ModelCode: model, Operator: "sa_it_alice"}, 2},
		"keyword code":  {biz.SchemaAuditFilter{Keyword: "sa_it_gro"}, 1},
		"keyword name":  {biz.SchemaAuditFilter{ModelCode: model, Keyword: "测试模"}, 1},
		"request id":    {biz.SchemaAuditFilter{RequestID: "sa-req-1"}, 1},
		"no match":      {biz.SchemaAuditFilter{ModelCode: model, Action: biz.AuditActionDelete}, 0},
	} {
		if got := len(list(c.filter)); got != c.want {
			t.Errorf("%s: got %d, want %d", name, got, c.want)
		}
	}
	// 记录里没给操作者 ID 时，读出来的是登录名快照（取自 ctx）。
	if g := list(biz.SchemaAuditFilter{Keyword: "sa_it_group"}); len(g) != 1 || g[0].Operator != "sa_it_alice" {
		t.Fatalf("group audit = %+v", g)
	}
	future := time.Now().Add(time.Hour)
	if got := list(biz.SchemaAuditFilter{ModelCode: model, From: &future}); len(got) != 0 {
		t.Errorf("from in the future must match nothing, got %d", len(got))
	}
}
