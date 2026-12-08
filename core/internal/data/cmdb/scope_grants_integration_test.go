//go:build integration

package data

import (
	"context"
	"slices"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
)

// 逐角色的数据范围（真实 SQL）：角色 A = 主机 × 测试，角色 B = 交换机 × 生产。并集粗筛（两个类型 ×
// 两个环境）会放进「主机 × 生产」「交换机 × 测试」这两个谁都没授过的组合；叠上逐条授权后，列表、搜索、
// 变更审计、关联统计、拓扑、概览都只剩授过的那两个。
func TestIntegration_CmdbScopeGrants(t *testing.T) {
	d := newIntegrationCmdbData(t)
	ctx := context.Background()
	for _, q := range []string{
		`INSERT INTO cmdb_model (code, name, category) VALUES ('sg_host', '主机', 'compute'), ('sg_sw', '交换机', 'network')`,
		`INSERT INTO cmdb_relation_type (code, name, forward_name, backward_name, src_model, dst_model, cardinality) VALUES ('sg_uplink', '上联', '上联交换机', '下联主机', 'sg_host', 'sg_sw', 'many_to_many')`,
	} {
		if _, err := d.Pool.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	hostTest, hostProd, swTest, swProd := mustID(t), mustID(t), mustID(t), mustID(t)
	for _, row := range [][]any{
		{hostTest, "sg_host", "sgx-host-test", "test"},
		{hostProd, "sg_host", "sgx-host-prod", "prod"},
		{swTest, "sg_sw", "sgx-sw-test", "test"},
		{swProd, "sg_sw", "sgx-sw-prod", "prod"},
	} {
		if _, err := d.Pool.Exec(ctx, "INSERT INTO cmdb_ci (id, model_code, name, env) VALUES ($1, $2, $3, $4)", row...); err != nil {
			t.Fatal(err)
		}
		if _, err := d.Pool.Exec(ctx, "INSERT INTO cmdb_ci_history (id, ci_id, action, diff) VALUES ($1, $2, 'create', '{}')", mustID(t), row[0]); err != nil {
			t.Fatal(err)
		}
	}
	// hostTest 上联两台交换机：只有 swProd 在范围内。
	for _, dst := range []string{swTest, swProd} {
		if _, err := d.Pool.Exec(ctx, "INSERT INTO cmdb_relation (id, type_code, src_id, dst_id) VALUES ($1, 'sg_uplink', $2, $3)", mustID(t), hostTest, dst); err != nil {
			t.Fatal(err)
		}
	}
	grants := []biz.ScopeGrant{{Models: []string{"sg_host"}, Envs: []string{"test"}}, {Models: []string{"sg_sw"}, Envs: []string{"prod"}}}
	models, envs := []string{"sg_host", "sg_sw"}, []string{"test", "prod"}
	want := []string{"sgx-host-test", "sgx-sw-prod"}
	names := func(cis []*biz.CI) []string {
		out := make([]string, 0, len(cis))
		for _, ci := range cis {
			out = append(out, ci.Name)
		}
		slices.Sort(out)
		return out
	}

	cis := NewCIRepo(d)
	// 只有并集粗筛：四个都在（旧行为）。
	items, total, err := cis.List(ctx, biz.CIFilter{ModelCodes: models, Envs: envs}, 1, 50)
	if err != nil || total != 4 || len(items) != 4 {
		t.Fatalf("union-only list = %v total=%d err=%v, want all four", names(items), total, err)
	}
	items, total, err = cis.List(ctx, biz.CIFilter{ModelCodes: models, Envs: envs, Grants: grants}, 1, 50)
	if err != nil || total != 2 || !slices.Equal(names(items), want) {
		t.Fatalf("granted list = %v total=%d err=%v, want %v", names(items), total, err, want)
	}
	// 指定类型时同样按授权裁剪。
	items, total, err = cis.List(ctx, biz.CIFilter{ModelCode: "sg_host", Envs: envs, Grants: grants}, 1, 50)
	if err != nil || total != 1 || items[0].Name != "sgx-host-test" {
		t.Fatalf("granted list of one model = %v total=%d err=%v", names(items), total, err)
	}
	// 某一条授权类型不限（null）：那个环境下全部类型可见。
	wide := []biz.ScopeGrant{{Models: []string{"sg_host"}, Envs: []string{"test"}}, {Envs: []string{"prod"}}}
	items, _, err = cis.List(ctx, biz.CIFilter{ModelCodes: models, Grants: wide}, 1, 50)
	if err != nil || !slices.Equal(names(items), []string{"sgx-host-prod", "sgx-host-test", "sgx-sw-prod"}) {
		t.Fatalf("list with an any-model grant = %v err=%v", names(items), err)
	}

	hits, err := cis.Search(ctx, biz.SearchFilter{Query: "sgx-", ModelCodes: models, Envs: envs, Grants: grants, Limit: 20})
	if err != nil {
		t.Fatal(err)
	}
	found := make([]*biz.CI, 0, len(hits))
	for _, h := range hits {
		found = append(found, h.CI)
	}
	if !slices.Equal(names(found), want) {
		t.Fatalf("granted search = %v, want %v", names(found), want)
	}
	if hits, err = cis.Search(ctx, biz.SearchFilter{Query: "sgx-", Limit: 20}); err != nil || len(hits) != 4 {
		t.Fatalf("unscoped search = %d hits err=%v, want 4", len(hits), err)
	}

	history, total, err := NewHistoryRepo(d).List(ctx, biz.HistoryFilter{ModelCodes: models, Envs: envs, Grants: grants}, 1, 50)
	if err != nil || total != 2 || len(history) != 2 {
		t.Fatalf("granted history = %d rows total=%d err=%v, want 2", len(history), total, err)
	}
	// 按请求 ID 过滤（从操作日志跳过来看那次调用改了什么）：精确匹配，数据范围照常叠加。
	if _, err := d.Pool.Exec(ctx, "UPDATE cmdb_ci_history SET request_id = 'req-link-1' WHERE id = $1", history[0].ID); err != nil {
		t.Fatalf("set request id: %v", err)
	}
	from, to := time.Now().Add(-time.Hour), time.Now().Add(time.Hour)
	linked, linkedTotal, err := NewHistoryRepo(d).List(ctx, biz.HistoryFilter{ModelCodes: models, Envs: envs, Grants: grants, RequestID: "req-link-1", From: &from, To: &to}, 1, 50)
	if err != nil || linkedTotal != 1 || len(linked) != 1 || linked[0].ID != history[0].ID {
		t.Fatalf("history by request id = %d rows total=%d err=%v, want 1", len(linked), linkedTotal, err)
	}
	if _, n, err := NewHistoryRepo(d).List(ctx, biz.HistoryFilter{RequestID: "no-such-request", From: &from, To: &to}, 1, 50); err != nil || n != 0 {
		t.Fatalf("unknown request id = %d err=%v", n, err)
	}
	for _, h := range history {
		if !slices.Contains(want, h.CIName) {
			t.Errorf("history of %s leaked through the grants", h.CIName)
		}
	}

	rels := NewRelationRepo(d)
	peers := biz.ScopeFilter{ModelCodes: models, Envs: envs, Grants: grants}
	out := biz.RelationKey{TypeCode: "sg_uplink", Direction: biz.DirectionOutgoing}
	if counts, err := rels.CountByCIIn(ctx, hostTest, peers); err != nil || counts[out] != 1 {
		t.Fatalf("granted relation count = %v err=%v, want 1", counts, err)
	}
	related, total, err := rels.ListRelatedIn(ctx, hostTest, "sg_uplink", biz.DirectionOutgoing, "", peers, 1, 20)
	if err != nil || total != 1 || len(related) != 1 || related[0].CI.ID != swProd {
		t.Fatalf("granted related list = %d total=%d err=%v", len(related), total, err)
	}
	nodes, edges, truncated, err := rels.NeighborsIn(ctx, hostTest, "", 2, 10, peers)
	if err != nil || len(nodes) != 2 || nodes[1].ID != swProd || len(edges) != 1 || truncated {
		t.Fatalf("granted neighbors = %+v edges=%d trunc=%v err=%v", nodes, len(edges), truncated, err)
	}
	// 两个维度的并集都不限、只靠逐条授权限制（A：全部类型 × 测试；B：交换机 × 全部环境）。
	only := biz.ScopeFilter{Grants: []biz.ScopeGrant{{Envs: []string{"test"}}, {Models: []string{"sg_sw"}}}}
	if counts, err := rels.CountByCIIn(ctx, hostTest, only); err != nil || counts[out] != 2 {
		t.Fatalf("grant-only relation count = %v err=%v, want 2", counts, err)
	}
	if counts, err := rels.CountByCIIn(ctx, swProd, only); err != nil || counts[biz.RelationKey{TypeCode: "sg_uplink", Direction: biz.DirectionIncoming}] != 1 {
		t.Fatalf("grant-only incoming count = %v err=%v, want 1", counts, err)
	}

	stats, err := NewOverviewRepo(d).Stats(ctx, biz.OverviewFilter{ModelCodes: models, Envs: envs, Grants: grants, Since: time.Now().AddDate(0, 0, -7)})
	if err != nil || stats.CICount != 2 || stats.RelationCount != 1 {
		t.Fatalf("granted overview = %+v err=%v, want 2 resources and 1 relation", stats, err)
	}
}
