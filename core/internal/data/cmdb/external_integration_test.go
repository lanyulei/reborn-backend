//go:build integration

package data

import (
	"context"
	"testing"
)

// 真实 SQL：云上资源的游标遍历——只取指定模型、未删除、未退役的；状态优先取 power_state；「够新」只认采集得来、
// 没失联、近几天同步过的。
func TestIntegration_CmdbListCloudAssets(t *testing.T) {
	d := newIntegrationCmdbData(t)
	ctx := context.Background()
	if _, err := d.Pool.Exec(ctx,
		`INSERT INTO cmdb_model (code, name, category) VALUES ('ca_host', '云主机', 'compute'), ('ca_disk', '云硬盘', 'storage'), ('ca_other', '其它', 'other')`); err != nil {
		t.Fatal(err)
	}
	type row struct {
		model, name, status, source, synced, attrs string
		stale, deleted                             bool
	}
	ids := map[string]string{}
	for _, r := range []row{
		{"ca_host", "fresh", "active", "aliyun:1", "now()", `{"provider":"aliyun","region":"cn-hangzhou","power_state":"Stopped","run_state":"ignored","charge_type":"prepaid","expire_at":"2027-01-31T16:00:00Z"}`, false, false},
		{"ca_disk", "disk", "maintenance", "aliyun:1", "now() - interval '1 day'", `{"run_state":"Available"}`, false, false},
		{"ca_host", "manual", "active", "manual", "NULL", `{"power_state":"Stopped"}`, false, false},
		{"ca_host", "lost", "active", "aliyun:1", "now()", `{"power_state":"Stopped"}`, true, false},
		{"ca_host", "old", "active", "aliyun:1", "now() - interval '10 days'", `{"power_state":"Stopped"}`, false, false},
		{"ca_host", "retired", "retired", "aliyun:1", "now()", `{}`, false, false},
		{"ca_host", "deleted", "active", "aliyun:1", "now()", `{}`, false, true},
		{"ca_other", "other-model", "active", "aliyun:1", "now()", `{}`, false, false},
	} {
		id := mustID(t)
		ids[r.name] = id
		del := "NULL"
		if r.deleted {
			del = "now()"
		}
		if _, err := d.Pool.Exec(ctx,
			`INSERT INTO cmdb_ci (id, model_code, name, status, env, owner, source, external_id, attrs, stale, last_synced_at, delete_time)
			 VALUES ($1, $2, $3, $4, 'prod', 'alice', $5, $6, $7::jsonb, $8, `+r.synced+`, `+del+`)`,
			id, r.model, r.name, r.status, r.source, "ext-"+r.name, r.attrs, r.stale); err != nil {
			t.Fatal(err)
		}
	}
	repo := NewCIRepo(d)
	models := []string{"ca_host", "ca_disk"}
	// 一页两条地翻完：游标不漏不重。
	got := map[string]int{}
	byName := map[string]struct {
		state, charge, expire, provider, region string
		synced                                  bool
	}{}
	after := ""
	for range 10 {
		page, err := repo.ListCloudAssets(ctx, models, after, 2)
		if err != nil {
			t.Fatalf("ListCloudAssets() error = %v", err)
		}
		if len(page) == 0 {
			break
		}
		for _, a := range page {
			got[a.Name]++
			if a.ID <= after || a.ExternalID != "ext-"+a.Name || a.Env != "prod" || a.Owner != "alice" {
				t.Errorf("asset %+v is out of order or carries wrong columns (cursor %s)", a, after)
			}
			after = a.ID
			byName[a.Name] = struct {
				state, charge, expire, provider, region string
				synced                                  bool
			}{a.State, a.ChargeType, a.ExpireAt, a.Provider, a.Region, a.Synced}
		}
	}
	for _, name := range []string{"fresh", "disk", "manual", "lost", "old"} {
		if got[name] != 1 {
			t.Errorf("asset %q listed %d times, want once", name, got[name])
		}
	}
	for _, name := range []string{"retired", "deleted", "other-model"} {
		if got[name] != 0 {
			t.Errorf("asset %q must not be listed", name)
		}
	}
	if f := byName["fresh"]; f.state != "Stopped" || f.charge != "prepaid" || f.expire != "2027-01-31T16:00:00Z" || f.provider != "aliyun" || f.region != "cn-hangzhou" || !f.synced {
		t.Errorf("fresh = %+v", f)
	}
	if f := byName["disk"]; f.state != "Available" || !f.synced || f.charge != "" || f.expire != "" {
		t.Errorf("disk = %+v", f)
	}
	for _, name := range []string{"manual", "lost", "old"} {
		if byName[name].synced {
			t.Errorf("asset %q must not count as freshly synced", name)
		}
	}
	if page, err := repo.ListCloudAssets(ctx, nil, "", 10); err != nil || len(page) != 0 {
		t.Errorf("ListCloudAssets(no models) = %d, %v", len(page), err)
	}
}
