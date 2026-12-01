//go:build integration

package data

import (
	"context"
	"strings"
	"testing"
)

// ProvidersInUse：只算未删除的采集源，结果去重升序。
func TestSyncSourceRepo_ProvidersInUse(t *testing.T) {
	d := newIntegrationCmdbData(t)
	ctx := context.Background()
	insert := func(id, name, provider string, deleted bool) {
		t.Helper()
		if _, err := d.Pool.Exec(ctx, `INSERT INTO cmdb_sync_source (id, name, provider, config, delete_time)
			VALUES ($1, $2, $3, '{}', CASE WHEN $4 THEN now() END)`, id, name, provider, deleted); err != nil {
			t.Fatalf("seed source %s: %v", name, err)
		}
	}
	// provider 列放宽到 64 个字符（迁移 0096）：插件名可以比内置提供方长。
	long := "huawei_" + strings.Repeat("x", 57)
	insert("0193f1a0-0000-7000-8000-0000000000d1", "a", "huawei_ecs", false)
	insert("0193f1a0-0000-7000-8000-0000000000d2", "b", "huawei_ecs", false)
	insert("0193f1a0-0000-7000-8000-0000000000d3", "c", "gone_ecs", true)
	insert("0193f1a0-0000-7000-8000-0000000000d4", "d", "aliyun", false)
	insert("0193f1a0-0000-7000-8000-0000000000d5", "e", long, false)

	repo := NewSyncSourceRepo(d)
	got, err := repo.ProvidersInUse(ctx, []string{long, "huawei_ecs", "gone_ecs", "never_used"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != "huawei_ecs" || got[1] != long {
		t.Fatalf("ProvidersInUse = %v", got)
	}
	if got, err := repo.ProvidersInUse(ctx, nil); err != nil || len(got) != 0 {
		t.Fatalf("ProvidersInUse(nil) = %v, %v", got, err)
	}
}
