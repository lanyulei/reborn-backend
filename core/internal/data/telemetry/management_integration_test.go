//go:build integration

package data

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx/dbtest"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

func mgmtID(t *testing.T) string {
	t.Helper()
	id, err := idgen.NewID()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// TestManagementRepos 管理面各仓储的 SQL 走一遍（真实 PostgreSQL）。测试库是共用的：不清表，只造带唯一后缀的
// 数据，结束时按 ID 删掉。
func TestManagementRepos(t *testing.T) {
	d, cleanup, err := basedata.NewData(&conf.Data{Database: &kitconf.Database{Source: dbtest.DSN(t)}})
	if err != nil {
		t.Fatalf("NewData() error = %v", err)
	}
	t.Cleanup(cleanup)
	ctx := context.Background()
	user, role, suffix := mgmtID(t), mgmtID(t), mgmtID(t)[24:]
	dsID, otherID, scopeID, linkID, maskID, sqID := mgmtID(t), mgmtID(t), mgmtID(t), mgmtID(t), mgmtID(t), mgmtID(t)
	t.Cleanup(func() {
		for table, ids := range map[string][]string{
			"telemetry_scope_rule": {scopeID}, "telemetry_link_rule": {linkID}, "telemetry_mask_rule": {maskID},
			"telemetry_saved_query": {sqID}, "telemetry_datasource_health": nil, "telemetry_datasource": {dsID, otherID},
		} {
			col := "id"
			if table == "telemetry_datasource_health" {
				col, ids = "datasource_id", []string{dsID, otherID}
			}
			if _, err := d.Pool.Exec(ctx, "DELETE FROM "+table+" WHERE "+col+" = ANY($1::uuid[])", ids); err != nil {
				t.Errorf("cleanup %s: %v", table, err)
			}
		}
	})

	// ---- 数据源 ----
	sources := NewDatasourceRepo(d)
	ds := &biz.Datasource{
		ID: dsID, Name: "it-es-" + suffix, Kind: tc.KindElasticsearch, Signal: tc.SignalLog, Enabled: true, Description: "集成测试",
		Spec: tc.DatasourceSpec{
			Connection: tc.Connection{URL: "https://es-" + suffix + ".example.com", AuthType: tc.AuthBasic, Username: "u", HeaderNames: []string{"X-A"}},
			Mapping:    tc.Mapping{Time: "@timestamp", Message: "message"}, ES: &tc.ESSpec{Index: "logs-*"},
		},
	}
	if err := sources.Create(ctx, ds, biz.DatasourceSecrets{Secret: []byte("s1"), HeadersSecret: []byte("h1")}, user); err != nil {
		t.Fatalf("create datasource: %v", err)
	}
	dup := *ds
	dup.ID = otherID
	if err := sources.Create(ctx, &dup, biz.DatasourceSecrets{}, user); !errors.Is(err, biz.ErrDatasourceNameExists) {
		t.Fatalf("duplicate name: %v", err)
	}
	dup.Name, dup.Enabled = "it-other-"+suffix, false
	if err := sources.Create(ctx, &dup, biz.DatasourceSecrets{}, user); err != nil {
		t.Fatalf("create second datasource: %v", err)
	}
	got, err := sources.Get(ctx, dsID)
	if err != nil || !got.HasSecret || got.Version != 1 || got.Spec.ES == nil || got.Spec.Connection.HeaderNames[0] != "X-A" || got.HealthTime != nil {
		t.Fatalf("get datasource: %+v, %v", got, err)
	}
	if _, err := sources.Get(ctx, mgmtID(t)); !errors.Is(err, biz.ErrDatasourceNotFound) {
		t.Fatalf("get missing: %v", err)
	}
	// 健康状态由数据面写；列表连同返回。关键字匹配地址。
	if _, err := d.Pool.Exec(ctx, `INSERT INTO telemetry_datasource_health (datasource_id, status, error, latency_ms, check_time)
		VALUES ($1, 2, 'refused', 12, now())`, dsID); err != nil {
		t.Fatalf("seed health: %v", err)
	}
	kw, enabled := "es-"+suffix+".example", true
	items, total, err := sources.List(ctx, biz.DatasourceFilter{Keyword: &kw, Enabled: &enabled}, 1, 10)
	if err != nil || total != 1 || len(items) != 1 || items[0].HealthStatus != 2 || items[0].HealthError != "refused" || items[0].HealthTime == nil {
		t.Fatalf("list datasources: total=%d items=%+v err=%v", total, items, err)
	}
	if all, err := sources.ListEnabled(ctx, tc.SignalLog); err != nil || !mgmtHas(all, dsID) || mgmtHas(all, otherID) {
		t.Fatalf("list enabled: %v", err)
	}
	if names, err := sources.Names(ctx, []string{dsID, otherID, mgmtID(t)}); err != nil || len(names) != 2 || names[dsID] != ds.Name {
		t.Fatalf("names: %v %v", names, err)
	}
	// 编辑：凭据不传两列都不动；传了整体替换（nil = 清除）；版本不对 = 冲突；不存在 = 404。
	got.Description = "改过"
	if err := sources.Update(ctx, got, nil, user); err != nil {
		t.Fatalf("update keeping secrets: %v", err)
	}
	if got, err = sources.Get(ctx, dsID); err != nil || got.Version != 2 || got.Description != "改过" || got.UpdateUser != user {
		t.Fatalf("get after update: %+v %v", got, err)
	}
	if sec, err := sources.Secrets(ctx, dsID); err != nil || string(sec.Secret) != "s1" || string(sec.HeadersSecret) != "h1" {
		t.Fatalf("secrets after keep: %+v %v", sec, err)
	}
	if err := sources.Update(ctx, got, &biz.DatasourceSecrets{Secret: []byte("s2")}, user); err != nil {
		t.Fatalf("update with secrets: %v", err)
	}
	if sec, err := sources.Secrets(ctx, dsID); err != nil || string(sec.Secret) != "s2" || sec.HeadersSecret != nil {
		t.Fatalf("secrets after replace: %+v %v", sec, err)
	}
	if got, err = sources.Get(ctx, dsID); err != nil || got.Version != 3 {
		t.Fatalf("get after second update: %+v %v", got, err)
	}
	stale := *got
	stale.Version = 1
	if err := sources.Update(ctx, &stale, nil, user); !errors.Is(err, biz.ErrVersionConflict) {
		t.Fatalf("stale update: %v", err)
	}
	stale.ID = mgmtID(t)
	if err := sources.Update(ctx, &stale, nil, user); !errors.Is(err, biz.ErrDatasourceNotFound) {
		t.Fatalf("update missing: %v", err)
	}
	stale = *got
	stale.Name = dup.Name
	if err := sources.Update(ctx, &stale, nil, user); !errors.Is(err, biz.ErrDatasourceNameExists) {
		t.Fatalf("rename to an existing name: %v", err)
	}

	// ---- 范围规则 ----
	scopes := NewScopeRuleRepo(d)
	rule := &biz.ScopeRule{
		ID: scopeID, RoleID: role, DatasourceID: dsID, Enabled: true,
		Conditions: []tc.Cond{{Field: "namespace", Values: []string{"pay"}}},
	}
	if err := scopes.Create(ctx, rule, user); err != nil {
		t.Fatalf("create scope rule: %v", err)
	}
	if list, err := scopes.List(ctx, biz.ScopeRuleFilter{RoleID: &role}); err != nil || len(list) != 1 || len(list[0].Conditions) != 1 {
		t.Fatalf("list scope rules: %+v %v", list, err)
	}
	if list, err := scopes.ForRoles(ctx, []string{role}, dsID); err != nil || len(list) != 1 {
		t.Fatalf("for roles: %+v %v", list, err)
	}
	if list, err := scopes.ForRoles(ctx, []string{role}, otherID); err != nil || len(list) != 0 {
		t.Fatalf("for roles on another datasource: %+v %v", list, err)
	}
	if list, err := scopes.AllForRoles(ctx, []string{role}); err != nil || len(list) != 1 {
		t.Fatalf("all for roles: %+v %v", list, err)
	}
	rule.DatasourceID, rule.Conditions, rule.Version = "", nil, 0
	if err := scopes.Update(ctx, rule, user); err != nil {
		t.Fatalf("update scope rule: %v", err)
	}
	if got, err := scopes.Get(ctx, scopeID); err != nil || got.DatasourceID != "" || got.Conditions == nil || len(got.Conditions) != 0 {
		t.Fatalf("get scope rule: %+v %v", got, err)
	}
	if list, err := scopes.ForRoles(ctx, []string{role}, otherID); err != nil || len(list) != 1 {
		t.Fatalf("rule for all datasources: %+v %v", list, err)
	}
	rule.Version = 99
	if err := scopes.Update(ctx, rule, user); !errors.Is(err, biz.ErrVersionConflict) {
		t.Fatalf("stale scope rule: %v", err)
	}
	rule.DatasourceID, rule.Version = dsID, 0
	if err := scopes.Update(ctx, rule, user); err != nil {
		t.Fatalf("rebind scope rule: %v", err)
	}

	// ---- 关联规则 ----
	links := NewLinkRuleRepo(d)
	link := &biz.LinkRule{
		ID: linkID, Name: "it-link-" + suffix, Signal: tc.SignalLog, Priority: 5, DatasourceID: dsID, Enabled: true,
		Match: []tc.LinkMatch{{Key: "cluster", Values: []string{"prod"}}}, FieldMap: map[string]string{"workload": "service"},
	}
	if err := links.Create(ctx, link, user); err != nil {
		t.Fatalf("create link rule: %v", err)
	}
	clash := *link
	clash.ID = mgmtID(t)
	if err := links.Create(ctx, &clash, user); !errors.Is(err, biz.ErrNameExists) {
		t.Fatalf("duplicate link rule: %v", err)
	}
	if got, err := links.Get(ctx, linkID); err != nil || got.FieldMap["workload"] != "service" || len(got.Match) != 1 || got.Version != 1 {
		t.Fatalf("get link rule: %+v %v", got, err)
	}
	if list, err := links.List(ctx, tc.SignalTrace); err != nil || mgmtHasLink(list, linkID) {
		t.Fatalf("list link rules by signal: %v", err)
	}
	link.Priority, link.Version = 9, 0
	if err := links.Update(ctx, link, user); err != nil {
		t.Fatalf("update link rule: %v", err)
	}

	// ---- 保存的查询 ----
	saved := NewSavedQueryRepo(d)
	sq := &biz.SavedQuery{ID: sqID, OwnerID: user, Signal: tc.SignalLog, Name: "it-" + suffix, DatasourceID: dsID, Query: json.RawMessage(`{"q":"error"}`)}
	if err := saved.Create(ctx, sq); err != nil {
		t.Fatalf("create saved query: %v", err)
	}
	again := *sq
	again.ID = mgmtID(t)
	if err := saved.Create(ctx, &again); !errors.Is(err, biz.ErrNameExists) {
		t.Fatalf("duplicate saved query: %v", err)
	}
	if n, err := saved.CountPersonal(ctx, user); err != nil || n != 1 {
		t.Fatalf("count personal: %d %v", n, err)
	}
	if list, err := saved.List(ctx, user, tc.SignalLog); err != nil || !mgmtHasSaved(list, sqID) {
		t.Fatalf("list saved queries: %v", err)
	}
	if list, err := saved.List(ctx, mgmtID(t), 0); err != nil || mgmtHasSaved(list, sqID) {
		t.Fatalf("another user must not see a personal query: %v", err)
	}
	sq.Query = json.RawMessage(`{"q":"warn"}`)
	if err := saved.Update(ctx, sq); err != nil {
		t.Fatalf("update saved query: %v", err)
	}
	if got, err := saved.Get(ctx, sqID); err != nil || !strings.Contains(string(got.Query), "warn") || got.DatasourceID != dsID {
		t.Fatalf("get saved query: %+v %v", got, err)
	}

	// ---- 删除数据源：被引用时拒绝并说明谁在引用；解除引用后删掉，凭据与健康状态一并清理 ----
	if used, err := sources.InUse(ctx, dsID); err != nil || !used {
		t.Fatalf("in use: %v %v", used, err)
	}
	err = sources.Delete(ctx, dsID, user)
	if !errors.Is(err, biz.ErrDatasourceInUse) || !strings.Contains(err.Error(), link.Name) {
		t.Fatalf("delete referenced datasource: %v", err)
	}
	if err := scopes.Delete(ctx, scopeID, user); err != nil {
		t.Fatalf("delete scope rule: %v", err)
	}
	if err := scopes.Delete(ctx, scopeID, user); !errors.Is(err, biz.ErrNotFound) {
		t.Fatalf("delete scope rule twice: %v", err)
	}
	if err := links.Delete(ctx, linkID, user); err != nil {
		t.Fatalf("delete link rule: %v", err)
	}
	if err := saved.Delete(ctx, sqID); err != nil {
		t.Fatalf("delete saved query: %v", err)
	}
	if err := sources.Delete(ctx, dsID, user); err != nil {
		t.Fatalf("delete datasource: %v", err)
	}
	if _, err := sources.Get(ctx, dsID); !errors.Is(err, biz.ErrDatasourceNotFound) {
		t.Fatalf("get deleted: %v", err)
	}
	var leftover int
	if err := d.Pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM telemetry_datasource_health WHERE datasource_id = $1)
		+ (SELECT count(*) FROM telemetry_datasource WHERE id = $1 AND (secret IS NOT NULL OR headers_secret IS NOT NULL))`, dsID).Scan(&leftover); err != nil || leftover != 0 {
		t.Fatalf("health row / secrets must be cleared on delete: %d %v", leftover, err)
	}
	// 软删后名称可复用。
	dup.Name = ds.Name
	dup.Version = 1
	if err := sources.Update(ctx, &dup, nil, user); err != nil {
		t.Fatalf("reuse the name of a deleted datasource: %v", err)
	}

	// ---- 脱敏规则 ----
	masks := NewMaskRuleRepo(d)
	before, err := masks.Count(ctx)
	if err != nil {
		t.Fatal(err)
	}
	mask := &biz.MaskRule{MaskRule: tc.MaskRule{
		ID: maskID, Name: "it-mask-" + suffix, Pattern: `\d{6}`, Mode: tc.MaskModeKeep, KeepHead: 1, KeepTail: 2,
		Fields: []string{"message"}, DatasourceIDs: []string{otherID}, Enabled: true,
	}}
	if err := masks.Create(ctx, mask, user); err != nil {
		t.Fatalf("create mask rule: %v", err)
	}
	if n, err := masks.Count(ctx); err != nil || n != before+1 {
		t.Fatalf("count mask rules: %d %v", n, err)
	}
	gotMask, err := masks.Get(ctx, maskID)
	if err != nil || gotMask.KeepTail != 2 || len(gotMask.Fields) != 1 || len(gotMask.DatasourceIDs) != 1 || gotMask.Builtin {
		t.Fatalf("get mask rule: %+v %v", gotMask, err)
	}
	gotMask.Enabled, gotMask.DatasourceIDs, gotMask.Version = false, nil, 0
	if err := masks.Update(ctx, gotMask, user); err != nil {
		t.Fatalf("update mask rule: %v", err)
	}
	list, err := masks.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range list {
		if m.Builtin { // 内置规则在仓储层也删不掉
			if err := masks.Delete(ctx, m.ID); !errors.Is(err, biz.ErrNotFound) {
				t.Fatalf("delete builtin mask rule: %v", err)
			}
			break
		}
	}
	if err := masks.Delete(ctx, maskID); err != nil {
		t.Fatalf("delete mask rule: %v", err)
	}

	// ---- 设置：原值写回（只动版本号），旧版本号 = 冲突 ----
	settings := NewSettingRepo(d)
	cur, err := settings.Get(ctx)
	if err != nil || cur.Version == 0 {
		t.Fatalf("get settings: %+v %v", cur, err)
	}
	next, err := settings.Update(ctx, cur.Settings, cur.Version, user)
	if err != nil || next.Version != cur.Version+1 || next.Settings != cur.Settings {
		t.Fatalf("update settings: %+v %v", next, err)
	}
	if _, err := settings.Update(ctx, cur.Settings, cur.Version, user); !errors.Is(err, biz.ErrVersionConflict) {
		t.Fatalf("stale settings: %v", err)
	}
}

func mgmtHas(items []*biz.Datasource, id string) bool {
	for _, it := range items {
		if it.ID == id {
			return true
		}
	}
	return false
}

func mgmtHasLink(items []*biz.LinkRule, id string) bool {
	for _, it := range items {
		if it.ID == id {
			return true
		}
	}
	return false
}

func mgmtHasSaved(items []*biz.SavedQuery, id string) bool {
	for _, it := range items {
		if it.ID == id {
			return true
		}
	}
	return false
}

// 查询审计按 op 筛选（真实 PostgreSQL）：只造本用例的用户名下的两条记录，结束时按用户删掉。
func TestAuditListFiltersByOp(t *testing.T) {
	d, cleanup, err := basedata.NewData(&conf.Data{Database: &kitconf.Database{Source: dbtest.DSN(t)}})
	if err != nil {
		t.Fatalf("NewData() error = %v", err)
	}
	t.Cleanup(cleanup)
	ctx := context.Background()
	user := mgmtID(t)
	t.Cleanup(func() {
		if _, err := d.Pool.Exec(ctx, "DELETE FROM telemetry_query_audit WHERE user_id = $1::uuid", user); err != nil {
			t.Errorf("cleanup audits: %v", err)
		}
	})
	audits := NewAuditRepo(d)
	now := time.Now()
	if err := audits.EnsurePartitions(ctx, now); err != nil {
		t.Fatalf("EnsurePartitions() error = %v", err)
	}
	if err := audits.InsertBatch(ctx, []*biz.QueryAudit{
		{UserID: user, Username: "it", Signal: tc.SignalLog, Op: tc.OpLogSearch, Status: 1},
		{UserID: user, Username: "it", Signal: tc.SignalTrace, Op: tc.OpTraceGet, Status: 1},
	}); err != nil {
		t.Fatalf("InsertBatch() error = %v", err)
	}
	start, end, op := now.Add(-time.Hour), now.Add(time.Hour), tc.OpTraceGet
	filter := biz.AuditFilter{Start: &start, End: &end, UserID: &user}
	if _, total, err := audits.List(ctx, filter, 1, 10); err != nil || total != 2 {
		t.Fatalf("List(no op) total = %d, err = %v; want 2", total, err)
	}
	filter.Op = &op
	items, total, err := audits.List(ctx, filter, 1, 10)
	if err != nil || total != 1 || len(items) != 1 || items[0].Op != tc.OpTraceGet {
		t.Fatalf("List(op) = %+v, total %d, err = %v; want the single %s record", items, total, err, tc.OpTraceGet)
	}
}
