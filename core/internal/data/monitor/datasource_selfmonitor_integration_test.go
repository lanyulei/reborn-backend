//go:build integration

package data

import (
	"context"
	"os"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
)

// presetSelfRulesMigration 预置自监控规则的迁移（新号只增不改，这里只做语义守护）。
const presetSelfRulesMigration = "../../../migrations/0199_monitor_preset_self_rules"

// TestIntegration_PresetSelfRules 迁移 0199 的语义守护：up 在测试库上重放（幂等，ON CONFLICT DO NOTHING）
// 后四条预置规则与分组存在且形状正确；重复重放不产生第二份；down 能删干净。
func TestIntegration_PresetSelfRules(t *testing.T) {
	env := newEnv(t)
	ctx := context.Background()
	up, err := os.ReadFile(presetSelfRulesMigration + ".up.sql")
	if err != nil {
		t.Fatalf("读迁移: %v", err)
	}
	for i := 0; i < 2; i++ {
		if _, err := env.pool.Exec(ctx, string(up)); err != nil {
			t.Fatalf("重放 up（第 %d 次）: %v", i+1, err)
		}
	}
	var n int
	if err := env.pool.QueryRow(ctx,
		"SELECT count(*) FROM monitor_rule WHERE group_id = '7cca6b50-5fe0-43a8-9bc1-cf5915ea0692'").Scan(&n); err != nil || n != 4 {
		t.Fatalf("预置规则应为 4 条且重放不重复: n=%d err=%v", n, err)
	}
	var scope int16
	if err := env.pool.QueryRow(ctx,
		"SELECT datasource_scope FROM monitor_rule WHERE id = 'a4dd2d06-8175-4ae4-b2b7-dd43917f74db'").Scan(&scope); err != nil || scope != 2 {
		t.Fatalf("预置规则的数据源范围应为全部（2）: scope=%d err=%v", scope, err)
	}
	down, err := os.ReadFile(presetSelfRulesMigration + ".down.sql")
	if err != nil {
		t.Fatalf("读回滚: %v", err)
	}
	if _, err := env.pool.Exec(ctx, string(down)); err != nil {
		t.Fatalf("重放 down: %v", err)
	}
	if err := env.pool.QueryRow(ctx,
		"SELECT count(*) FROM monitor_rule_group WHERE id = '7cca6b50-5fe0-43a8-9bc1-cf5915ea0692'").Scan(&n); err != nil || n != 0 {
		t.Fatalf("down 后分组应删除: n=%d err=%v", n, err)
	}
}

// selfMonitorRow 构造与 biz.SelfMonitorUsecase.Run 相同的行。
func selfMonitorRow(url string) *biz.Datasource {
	return &biz.Datasource{
		ID:          biz.SelfMonitorDatasourceID,
		Name:        "Reborn 自监控",
		Type:        "prometheus",
		URL:         url,
		AuthType:    1,
		TimeoutMS:   10000,
		Enabled:     true,
		Description: "部署内置：observability 自带的 Prometheus（本机自监控）。",
	}
}

// TestIntegration_EnsureSelfMonitor 幂等登记：首跑插入并成为缺省，重跑不再写；用户删过（软删）后不复活；
// 已有别的缺省数据源时不抢缺省；名称被同名占用时按已存在跳过。
func TestIntegration_EnsureSelfMonitor(t *testing.T) {
	env := newEnv(t)
	ctx := context.Background()

	created, err := env.sources.EnsureSelfMonitor(ctx, selfMonitorRow("http://prometheus:9090"))
	if err != nil || !created {
		t.Fatalf("首次登记 = %v, %v; want true, nil", created, err)
	}
	var isDefault bool
	if err := env.pool.QueryRow(ctx, "SELECT is_default FROM monitor_datasource WHERE id = $1", biz.SelfMonitorDatasourceID).Scan(&isDefault); err != nil {
		t.Fatalf("查内置数据源: %v", err)
	}
	if !isDefault {
		t.Fatal("库为空时内置数据源应成为缺省数据源")
	}

	if created, err = env.sources.EnsureSelfMonitor(ctx, selfMonitorRow("http://prometheus:9090")); err != nil || created {
		t.Fatalf("重跑 = %v, %v; want false, nil（幂等）", created, err)
	}

	// 用户软删后不再复活（固定主键 ON CONFLICT DO NOTHING 连软删行也不碰）。
	if _, err := env.pool.Exec(ctx, "UPDATE monitor_datasource SET delete_time = now() WHERE id = $1", biz.SelfMonitorDatasourceID); err != nil {
		t.Fatalf("软删内置数据源: %v", err)
	}
	if created, err = env.sources.EnsureSelfMonitor(ctx, selfMonitorRow("http://prometheus:9090")); err != nil || created {
		t.Fatalf("软删后重跑 = %v, %v; want false, nil", created, err)
	}
	var live int
	if err := env.pool.QueryRow(ctx, "SELECT count(*) FROM monitor_datasource WHERE id = $1 AND delete_time IS NULL", biz.SelfMonitorDatasourceID).Scan(&live); err != nil || live != 0 {
		t.Fatalf("软删的内置数据源不应复活: count=%d err=%v", live, err)
	}
}

// TestIntegration_EnsureSelfMonitorKeepsUserDefault 已有用户设置的缺省数据源时，内置数据源不抢缺省标记。
func TestIntegration_EnsureSelfMonitorKeepsUserDefault(t *testing.T) {
	env := newEnv(t)
	ctx := context.Background()
	if _, err := env.pool.Exec(ctx,
		`INSERT INTO monitor_datasource (id, name, type, url, is_default) VALUES ($1, '生产 VM', 'prometheus', 'http://vm:8428', true)`,
		"018f3e1a-0d02-7000-8000-0000000000d1"); err != nil {
		t.Fatalf("预置用户数据源: %v", err)
	}
	created, err := env.sources.EnsureSelfMonitor(ctx, selfMonitorRow("http://prometheus:9090"))
	if err != nil || !created {
		t.Fatalf("登记 = %v, %v; want true, nil", created, err)
	}
	var n int
	if err := env.pool.QueryRow(ctx, "SELECT count(*) FROM monitor_datasource WHERE is_default AND delete_time IS NULL").Scan(&n); err != nil || n != 1 {
		t.Fatalf("缺省数据源应仍只有一个: n=%d err=%v", n, err)
	}
	var selfDefault bool
	if err := env.pool.QueryRow(ctx, "SELECT is_default FROM monitor_datasource WHERE id = $1", biz.SelfMonitorDatasourceID).Scan(&selfDefault); err != nil || selfDefault {
		t.Fatalf("内置数据源不应抢占缺省: %v err=%v", selfDefault, err)
	}
}

// TestIntegration_EnsureSelfMonitorNameTaken 名称被用户自建的同名数据源占用：按已存在跳过、不报错、不写行。
func TestIntegration_EnsureSelfMonitorNameTaken(t *testing.T) {
	env := newEnv(t)
	ctx := context.Background()
	if _, err := env.pool.Exec(ctx,
		`INSERT INTO monitor_datasource (id, name, type, url) VALUES ($1, 'Reborn 自监控', 'prometheus', 'http://vm:8428')`,
		"018f3e1a-0d02-7000-8000-0000000000d2"); err != nil {
		t.Fatalf("预置同名数据源: %v", err)
	}
	created, err := env.sources.EnsureSelfMonitor(ctx, selfMonitorRow("http://prometheus:9090"))
	if err != nil || created {
		t.Fatalf("同名占用时登记 = %v, %v; want false, nil", created, err)
	}
	var n int
	if err := env.pool.QueryRow(ctx, "SELECT count(*) FROM monitor_datasource").Scan(&n); err != nil || n != 1 {
		t.Fatalf("不应新增行: n=%d err=%v", n, err)
	}
}
