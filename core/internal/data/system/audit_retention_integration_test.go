//go:build integration

package data

import (
	"context"
	"testing"
	"time"
)

// 配置变更留痕的保留期清理：只删早于保留期的行，新的不动；不配置保留期（0）时一行都不删。
func TestIntegration_PurgeConfigChanges(t *testing.T) {
	d := newIntegrationData(t)
	ctx := context.Background()
	now := time.Now()
	old, fresh := now.Add(-400*24*time.Hour), now.Add(-time.Hour)
	const (
		oldID   = "018f3e1a-0c00-7000-8000-000000000001"
		freshID = "018f3e1a-0c00-7000-8000-000000000002"
		other   = "018f3e1a-0c00-7000-8000-0000000000aa"
	)
	inserts := map[string]string{
		"cmdb_schema_audit": `INSERT INTO cmdb_schema_audit (id, target_type, target_code, action, create_time) VALUES ($1, 'model', 'purge_test', 'update', $2)`,
		"plugin_audit":      `INSERT INTO plugin_audit (id, bundle_id, group_code, bundle_name, action, create_time) VALUES ($1, '` + other + `', 'purge_test', 'purge_test', 'update', $2)`,
		"oncall_change_log": `INSERT INTO oncall_change_log (id, group_id, action, summary, create_time) VALUES ($1, '` + other + `', 'purge_test', 'purge_test', $2)`,
	}
	t.Cleanup(func() {
		for table := range inserts {
			_, _ = d.Pool.Exec(context.Background(), "DELETE FROM "+table+" WHERE id IN ($1, $2)", oldID, freshID)
		}
	})
	for table, stmt := range inserts {
		if len(configChangeTables) != len(inserts) {
			t.Fatalf("configChangeTables = %v: this test must cover every table", configChangeTables)
		}
		for id, at := range map[string]time.Time{oldID: old, freshID: fresh} {
			if _, err := d.Pool.Exec(ctx, stmt, id, at); err != nil {
				t.Fatalf("insert %s: %v", table, err)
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
	// 0 = 永久保留：什么都不删。
	if err := purgeConfigChanges(ctx, d.Pool, 0, now); err != nil {
		t.Fatal(err)
	}
	for table := range inserts {
		if count(table, oldID) != 1 || count(table, freshID) != 1 {
			t.Fatalf("%s: retention 0 must not delete anything", table)
		}
	}
	// 保留一年：400 天前的删掉，一小时前的留下。
	if err := purgeConfigChanges(ctx, d.Pool, 365*24*time.Hour, now); err != nil {
		t.Fatal(err)
	}
	for table := range inserts {
		if count(table, oldID) != 0 {
			t.Errorf("%s: row older than the retention must be purged", table)
		}
		if count(table, freshID) != 1 {
			t.Errorf("%s: row within the retention must be kept", table)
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
