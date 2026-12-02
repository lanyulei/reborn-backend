// Package dbtest 集成测试的数据库脚手架（仅 *_integration_test.go 使用）：
//   - DSN：读取 TEST_DATABASE_SOURCE，未设置则跳过用例，库名不含 "test" 直接失败——集成测试会 TRUNCATE 业务表，
//     禁止指向开发 / 生产库。此前每个包各写一遍这段护栏。
//   - Keep：把迁移预置的数据（通知模板与路由、系统角色与权限、内置流程与工单模板、CMDB 内置模型……）在用例
//     结束时放回去。各包的夹具会清空自己域的表，而同一个测试库里别的包（甚至别的模块）的用例依赖这些预置内容；
//     不放回的话结果取决于执行顺序。快照在进程内第一次清表之前取一次（之后表里已是用例自己的数据），
//     每个用例结束时整表恢复。
package dbtest

import (
	"context"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// DSN 返回集成测试库的连接串；未设置跳过，库名不含 "test" 失败。
func DSN(t testing.TB) string {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_SOURCE")
	if dsn == "" {
		t.Skip("TEST_DATABASE_SOURCE not set, skipping integration tests")
	}
	if err := checkDSN(dsn); err != nil {
		t.Fatal(err)
	}
	return dsn
}

// checkDSN 库名护栏（DSN 的可测部分）。
func checkDSN(dsn string) error {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return &guardError{"parse TEST_DATABASE_SOURCE: " + err.Error()}
	}
	if db := cfg.ConnConfig.Database; !strings.Contains(db, "test") {
		return &guardError{"TEST_DATABASE_SOURCE 指向库 \"" + db + "\"：库名须含 \"test\"（集成测试会 TRUNCATE 业务表，禁止指向开发 / 生产库；请用 reborn_test）"}
	}
	return nil
}

type guardError struct{ msg string }

func (e *guardError) Error() string { return e.msg }

var (
	snapMu    sync.Mutex
	snapshots = map[string]string{} // 表名 → 整表 JSON（进程内第一次取到的内容）
)

// Keep 记下 tables 当前的内容（进程内每张表只取一次，须在本次清表之前调用），并在用例结束时按给定顺序整表放回
// （先 TRUNCATE 全部 tables CASCADE，再按顺序插回：父表在前）。放回失败记为用例错误。
// 在 t.Cleanup 里登记：比连接池的 cleanup 后登记、先执行。
func Keep(t testing.TB, pool *pgxpool.Pool, tables ...string) {
	t.Helper()
	ctx := context.Background()
	snapMu.Lock()
	for _, table := range tables {
		if _, ok := snapshots[table]; ok {
			continue
		}
		var rows string
		if err := pool.QueryRow(ctx, "SELECT COALESCE(jsonb_agg(to_jsonb(x)), '[]')::text FROM "+table+" x").Scan(&rows); err != nil {
			snapMu.Unlock()
			t.Fatalf("dbtest: snapshot %s: %v", table, err)
		}
		snapshots[table] = rows
	}
	snapMu.Unlock()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := Restore(ctx, pool, tables...); err != nil {
			t.Errorf("dbtest: %v", err)
		}
	})
}

// Restore 把 Keep 记下的内容放回（Keep 的清理动作；需要在用例中途恢复预置内容时也可直接调用）。
func Restore(ctx context.Context, pool *pgxpool.Pool, tables ...string) error {
	snapMu.Lock()
	defer snapMu.Unlock()
	if _, err := pool.Exec(ctx, "TRUNCATE TABLE "+strings.Join(tables, ", ")+" CASCADE"); err != nil {
		return &guardError{"restore: truncate: " + err.Error()}
	}
	for _, table := range tables {
		rows, ok := snapshots[table]
		if !ok {
			return &guardError{"restore " + table + ": no snapshot was taken (call Keep before truncating)"}
		}
		if _, err := pool.Exec(ctx, "INSERT INTO "+table+" SELECT * FROM jsonb_populate_recordset(NULL::"+table+", $1::jsonb)", rows); err != nil {
			return &guardError{"restore " + table + ": " + err.Error()}
		}
	}
	return nil
}
