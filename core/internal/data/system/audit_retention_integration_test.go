//go:build integration

package data

import (
	"context"
	"slices"
	"testing"
	"time"
)

// 配置变更留痕的保留期清理：只删早于保留期的行，新的不动；不配置保留期（0）时一行都不删。统一变更记录表
// audit_event 与并入之前的四张旧表都在清理范围里。
func TestIntegration_PurgeConfigChanges(t *testing.T) {
	d := newIntegrationData(t)
	ctx := context.Background()
	now := time.Now()
	old, fresh := now.Add(-400*24*time.Hour), now.Add(-time.Hour)
	const other = "018f3e1a-0c00-7000-8000-0000000000aa"
	// 每张表各用一对 ID：往旧表写的行会被迁移 0162 的触发器按同一个 ID 转写进 audit_event，共用 ID 会互相干扰。
	cases := []struct {
		table, oldID, freshID, insert string
	}{
		{"audit_event", "018f3e1a-0c00-7000-8000-000000000001", "018f3e1a-0c00-7000-8000-000000000002",
			`INSERT INTO audit_event (id, module, object_type, object_id, action, create_time) VALUES ($1, 'purge_test', 'thing', 'purge_test', 'update', $2)`},
		{"cmdb_schema_audit", "018f3e1a-0c00-7000-8000-000000000011", "018f3e1a-0c00-7000-8000-000000000012",
			`INSERT INTO cmdb_schema_audit (id, target_type, target_code, action, create_time) VALUES ($1, 'model', 'purge_test', 'update', $2)`},
		{"plugin_audit", "018f3e1a-0c00-7000-8000-000000000021", "018f3e1a-0c00-7000-8000-000000000022",
			`INSERT INTO plugin_audit (id, bundle_id, group_code, bundle_name, action, create_time) VALUES ($1, '` + other + `', 'purge_test', 'purge_test', 'update', $2)`},
		{"oncall_change_log", "018f3e1a-0c00-7000-8000-000000000031", "018f3e1a-0c00-7000-8000-000000000032",
			`INSERT INTO oncall_change_log (id, group_id, action, summary, create_time) VALUES ($1, '` + other + `', 'purge_test', 'purge_test', $2)`},
		{"cicd_identity_log", "018f3e1a-0c00-7000-8000-000000000041", "018f3e1a-0c00-7000-8000-000000000042",
			`INSERT INTO cicd_identity_log (id, source_id, login, action, create_time) VALUES ($1, '` + other + `', 'purge_test', 'bind', $2)`},
	}
	if len(configChangeTables) != len(cases) {
		t.Fatalf("configChangeTables = %v: this test must cover every table", configChangeTables)
	}
	cleanup := func() {
		for _, c := range cases {
			// 旧表的行经触发器在 audit_event 里也有一份。
			for _, table := range []string{c.table, "audit_event"} {
				if _, err := d.Pool.Exec(context.Background(), "DELETE FROM "+table+" WHERE id IN ($1, $2)", c.oldID, c.freshID); err != nil {
					t.Errorf("cleanup %s: %v", table, err)
				}
			}
		}
	}
	cleanup()
	t.Cleanup(cleanup)
	for _, c := range cases {
		if !slices.Contains(configChangeTables, c.table) {
			t.Fatalf("%s is not in configChangeTables %v", c.table, configChangeTables)
		}
		for id, at := range map[string]time.Time{c.oldID: old, c.freshID: fresh} {
			if _, err := d.Pool.Exec(ctx, c.insert, id, at); err != nil {
				t.Fatalf("insert %s: %v", c.table, err)
			}
		}
	}
	count := func(table, id string) int {
		var n int
		if err := d.Pool.QueryRow(ctx, "SELECT count(*) FROM "+table+" WHERE id = $1", id).Scan(&n); err != nil {
			t.Fatalf("count %s: %v", table, err)
		}
		return n
	}
	// 旧表的行由触发器转写进 audit_event（旧版本在迁移之后继续写旧表时不漏记录）。
	for _, c := range cases[1:] {
		if count("audit_event", c.freshID) != 1 {
			t.Errorf("%s: row must be forwarded into audit_event by the trigger", c.table)
		}
	}
	// 0 = 永久保留：什么都不删。
	if err := purgeConfigChanges(ctx, d.Pool, 0, now); err != nil {
		t.Fatal(err)
	}
	for _, c := range cases {
		if count(c.table, c.oldID) != 1 || count(c.table, c.freshID) != 1 {
			t.Fatalf("%s: retention 0 must not delete anything", c.table)
		}
	}
	// 保留一年：400 天前的删掉，一小时前的留下。
	if err := purgeConfigChanges(ctx, d.Pool, 365*24*time.Hour, now); err != nil {
		t.Fatal(err)
	}
	for _, c := range cases {
		for _, table := range []string{c.table, "audit_event"} {
			if count(table, c.oldID) != 0 {
				t.Errorf("%s (%s row): older than the retention must be purged", table, c.table)
			}
			if count(table, c.freshID) != 1 {
				t.Errorf("%s (%s row): within the retention must be kept", table, c.table)
			}
		}
	}
}

// 保留期为 0 的日志仓储不触发清理：写入后旧行还在（「早于此刻」的删除一旦执行会把整张表删空）。
func TestIntegration_ZeroRetentionKeepsLogs(t *testing.T) {
	d := newIntegrationData(t)
	ctx := context.Background()
	const id = "018f3e1a-0c00-7000-8000-000000000010"
	if _, err := d.Pool.Exec(ctx, `INSERT INTO system_operation_log (id, operation, create_time) VALUES ($1, '/t.v1.T/Old', now() - interval '900 days')`, id); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = d.Pool.Exec(context.Background(), "DELETE FROM system_operation_log WHERE id = $1", id)
	})
	repo := NewOperationLogRepo(d, &AuditRetention{})
	repo.maybePurge()
	time.Sleep(300 * time.Millisecond)
	var n int
	if err := d.Pool.QueryRow(ctx, "SELECT count(*) FROM system_operation_log WHERE id = $1", id).Scan(&n); err != nil || n != 1 {
		t.Fatalf("zero retention must keep old rows: n=%d err=%v", n, err)
	}
	// 配了保留期：同一行被清掉。
	repo = NewOperationLogRepo(d, &AuditRetention{OperationLog: 180 * 24 * time.Hour})
	repo.maybePurge()
	deadline := time.Now().Add(5 * time.Second)
	for n = 1; n != 0 && time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if err := d.Pool.QueryRow(ctx, "SELECT count(*) FROM system_operation_log WHERE id = $1", id).Scan(&n); err != nil {
			t.Fatal(err)
		}
	}
	if n != 0 {
		t.Fatal("row older than the retention must be purged")
	}
}
