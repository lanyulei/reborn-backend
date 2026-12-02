//go:build integration

package data

import (
	"context"
	"errors"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
)

// 真实 SQL：引用字段的被引用计数（走属性包含查询），以及删除类型在锁内复核仍有资源。
func TestIntegration_CmdbDeleteGuards(t *testing.T) {
	d := newIntegrationCmdbData(t)
	ctx := context.Background()
	for _, q := range []string{
		`INSERT INTO cmdb_model (code, name, category) VALUES ('gd_app', '应用', 'app'), ('gd_host', '主机', 'compute')`,
		`INSERT INTO cmdb_model_field (id, model_code, code, name, type, ref_model) VALUES (gen_random_uuid(), 'gd_host', 'app', '所属应用', 'ref', 'gd_app')`,
	} {
		if _, err := d.Pool.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	app, host := mustID(t), mustID(t)
	for _, row := range [][]any{{app, "gd_app", "pay", "{}"}, {host, "gd_host", "h1", `{"app":"` + app + `"}`}} {
		if _, err := d.Pool.Exec(ctx, "INSERT INTO cmdb_ci (id, model_code, name, attrs) VALUES ($1, $2, $3, $4::jsonb)", row...); err != nil {
			t.Fatal(err)
		}
	}
	cis := NewCIRepo(d)
	if n, err := cis.CountReferencing(ctx, "gd_host", "app", app); err != nil || n != 1 {
		t.Fatalf("CountReferencing(referenced) = %d, %v; want 1", n, err)
	}
	if n, err := cis.CountReferencing(ctx, "gd_host", "app", host); err != nil || n != 0 {
		t.Fatalf("CountReferencing(unreferenced) = %d, %v; want 0", n, err)
	}
	// 已删除的引用方不算。
	if _, err := d.Pool.Exec(ctx, "UPDATE cmdb_ci SET delete_time = now() WHERE id = $1", host); err != nil {
		t.Fatal(err)
	}
	if n, err := cis.CountReferencing(ctx, "gd_host", "app", app); err != nil || n != 0 {
		t.Fatalf("CountReferencing(after the referrer was deleted) = %d, %v; want 0", n, err)
	}

	// 删除类型：锁内复核仍有资源（含回收站里的）→ ErrModelInUse，不删；清空后可删。
	models := NewModelRepo(d)
	if err := models.SoftDelete(ctx, "gd_host", time.Now()); !errors.Is(err, biz.ErrModelInUse) {
		t.Fatalf("SoftDelete(model with resources) error = %v, want ErrModelInUse", err)
	}
	if _, err := d.Pool.Exec(ctx, "DELETE FROM cmdb_ci WHERE model_code = 'gd_host'"); err != nil {
		t.Fatal(err)
	}
	if err := models.SoftDelete(ctx, "gd_host", time.Now()); err != nil {
		t.Fatalf("SoftDelete(empty model) error = %v", err)
	}
	var deleted bool
	if err := d.Pool.QueryRow(ctx, "SELECT delete_time IS NOT NULL FROM cmdb_model WHERE code = 'gd_host'").Scan(&deleted); err != nil || !deleted {
		t.Fatalf("model deleted = %v, %v", deleted, err)
	}
}
