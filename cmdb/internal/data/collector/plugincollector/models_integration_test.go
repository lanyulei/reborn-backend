//go:build integration

package plugincollector

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// registeredModels 对真实登记表（迁移 0096）的查询。未配置 TEST_DATABASE_SOURCE 时跳过；库名须含 "test"。
func TestRegisteredModelsAgainstDatabase(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_SOURCE")
	if dsn == "" {
		t.Skip("TEST_DATABASE_SOURCE not set, skipping integration test")
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse TEST_DATABASE_SOURCE: %v", err)
	}
	if !strings.Contains(cfg.Database, "test") {
		t.Fatalf("TEST_DATABASE_SOURCE 指向库 %q：库名须含 \"test\"", cfg.Database)
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	const cmdbBundle, notifyBundle = "0193f1a0-0000-7000-8000-0000000000c1", "0193f1a0-0000-7000-8000-0000000000c2"
	cleanup := func() {
		_, _ = pool.Exec(ctx, `DELETE FROM plugin_bundle WHERE id IN ($1, $2)`, cmdbBundle, notifyBundle)
	}
	cleanup()
	defer cleanup()
	for _, q := range []string{
		`INSERT INTO plugin_bundle (id, group_code, name, version, file_name, sha256) VALUES ('` + cmdbBundle + `', 'cmdb', 'it_cmdb_pack', '1', 'f', repeat('e', 64))`,
		`INSERT INTO plugin_bundle (id, group_code, name, version, file_name, sha256) VALUES ('` + notifyBundle + `', 'notify', 'it_notify_pack', '1', 'f', repeat('f', 64))`,
		`INSERT INTO plugin_item (name, bundle_id, group_code, meta) VALUES ('it_huawei_ecs', '` + cmdbBundle + `', 'cmdb', '{"models":["cloud_host","virtual_machine"]}')`,
		`INSERT INTO plugin_item (name, bundle_id, group_code) VALUES ('it_bare', '` + cmdbBundle + `', 'cmdb')`,
		`INSERT INTO plugin_item (name, bundle_id, group_code, meta) VALUES ('it_sms', '` + notifyBundle + `', 'notify', '{"models":["cloud_host"]}')`,
	} {
		if _, err := pool.Exec(ctx, q); err != nil {
			t.Fatalf("seed (is migration 0096 applied?): %v", err)
		}
	}
	for name, want := range map[string]string{
		"it_huawei_ecs": "cloud_host,virtual_machine",
		"it_bare":       "", // 登记了但没有声明资源类型
		"it_sms":        "", // 别的分组的插件不算
		"it_missing":    "",
	} {
		got, err := registeredModels(ctx, pool, name)
		if err != nil || strings.Join(got, ",") != want {
			t.Errorf("registeredModels(%s) = %v, %v; want %q", name, got, err, want)
		}
	}
}
