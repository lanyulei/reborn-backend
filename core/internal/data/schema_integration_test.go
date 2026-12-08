//go:build integration

package data

import (
	"context"
	"log/slog"
	"testing"

	"github.com/lanyulei/reborn/backend/core/migrations"
)

// 版本表的读取对着 golang-migrate 真实建出来的 schema_migrations 跑得通：读到的版本就是库里那一行，
// 结论与纯计算 Evaluate 一致。只读。测试库落后于内嵌迁移是允许的（别的迁移可能还没在测试库执行），
// 所以这里不断言 ok，只断言读数自洽。
func TestIntegration_ReadSchemaStatus(t *testing.T) {
	d := newCatalogIntegrationData(t)
	ctx := context.Background()
	var version int64
	var dirty bool
	if err := d.Pool.QueryRow(ctx, `SELECT version, dirty FROM schema_migrations LIMIT 1`).Scan(&version, &dirty); err != nil {
		t.Fatalf("read schema_migrations: %v (test database must be migrated)", err)
	}
	got, err := readSchemaStatus(ctx, d.Pool)
	if err != nil {
		t.Fatalf("readSchemaStatus() error = %v", err)
	}
	if want := migrations.Evaluate(uint(version), dirty, true); got != want { //nolint:gosec // 版本号非负
		t.Fatalf("readSchemaStatus() = %+v, want %+v", got, want)
	}
	// warn 档只打日志、不拦启动（NewData 缺省就是 warn：上面的 newCatalogIntegrationData 已经走过一遍）。
	if err := checkSchema(ctx, slog.Default(), d.Pool, SchemaCheckWarn); err != nil {
		t.Fatalf("checkSchema(warn) error = %v", err)
	}
	// strict 档：落后或 dirty 才拒绝，结论与 Blocking 一致。
	if err := checkSchema(ctx, slog.Default(), d.Pool, SchemaCheckStrict); (err != nil) != got.Blocking() {
		t.Fatalf("checkSchema(strict) error = %v, blocking = %v", err, got.Blocking())
	}
}
