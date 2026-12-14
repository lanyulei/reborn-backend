//go:build integration

package data

import (
	"context"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx/dbtest"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// 删除数据源时把它从脱敏规则的作用数据源里去掉（版本号递增）；ListNames 含停用的、不含已删除的。
func TestDatasourceDeleteDetachesMaskRules(t *testing.T) {
	d, cleanup, err := basedata.NewData(&conf.Data{Database: &kitconf.Database{Source: dbtest.DSN(t)}})
	if err != nil {
		t.Fatalf("NewData() error = %v", err)
	}
	t.Cleanup(cleanup)
	ctx := context.Background()
	user, suffix := mgmtID(t), mgmtID(t)[24:]
	dsID, keepID, maskID := mgmtID(t), mgmtID(t), mgmtID(t)
	t.Cleanup(func() {
		if _, err := d.Pool.Exec(ctx, "DELETE FROM telemetry_mask_rule WHERE id = $1", maskID); err != nil {
			t.Errorf("cleanup mask rule: %v", err)
		}
		if _, err := d.Pool.Exec(ctx, "DELETE FROM telemetry_datasource WHERE id = ANY($1::uuid[])", []string{dsID, keepID}); err != nil {
			t.Errorf("cleanup datasources: %v", err)
		}
	})

	sources := NewDatasourceRepo(d)
	for _, ds := range []*biz.Datasource{
		{ID: dsID, Name: "it-gone-" + suffix, Kind: tc.KindLoki, Signal: tc.SignalLog, Enabled: false,
			Spec: tc.DatasourceSpec{Connection: tc.Connection{URL: "https://loki-" + suffix + ".example.com", AuthType: tc.AuthNone}, Mapping: tc.Mapping{Time: "ts", Message: "line"}, Loki: &tc.LokiSpec{Parser: "none"}}},
		{ID: keepID, Name: "it-keep-" + suffix, Kind: tc.KindLoki, Signal: tc.SignalLog, Enabled: true,
			Spec: tc.DatasourceSpec{Connection: tc.Connection{URL: "https://loki2-" + suffix + ".example.com", AuthType: tc.AuthNone}, Mapping: tc.Mapping{Time: "ts", Message: "line"}, Loki: &tc.LokiSpec{Parser: "none"}}},
	} {
		if err := sources.Create(ctx, ds, biz.DatasourceSecrets{}, user); err != nil {
			t.Fatalf("create datasource: %v", err)
		}
	}
	names, err := sources.ListNames(ctx, tc.SignalLog)
	if err != nil {
		t.Fatal(err)
	}
	found := map[string]*biz.DatasourceName{}
	for _, n := range names {
		found[n.ID] = n
	}
	if found[dsID] == nil || found[dsID].Enabled || found[keepID] == nil || !found[keepID].Enabled || found[dsID].Kind != tc.KindLoki {
		t.Fatalf("ListNames must list disabled datasources too: %+v %+v", found[dsID], found[keepID])
	}

	masks := NewMaskRuleRepo(d)
	mask := &biz.MaskRule{MaskRule: tc.MaskRule{
		ID: maskID, Name: "it-detach-" + suffix, Pattern: `\d{6}`, Mode: tc.MaskModeReplace, DatasourceIDs: []string{dsID, keepID}, Enabled: true,
	}}
	if err := masks.Create(ctx, mask, user); err != nil {
		t.Fatalf("create mask rule: %v", err)
	}
	if err := sources.Delete(ctx, dsID, user); err != nil {
		t.Fatalf("delete datasource: %v", err)
	}
	got, err := masks.Get(ctx, maskID)
	if err != nil || len(got.DatasourceIDs) != 1 || got.DatasourceIDs[0] != keepID || got.Version != 2 {
		t.Fatalf("mask rule after datasource delete: %+v %v", got, err)
	}
	names, err = sources.ListNames(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range names {
		if n.ID == dsID {
			t.Fatalf("deleted datasource still listed: %+v", n)
		}
	}
}

// 过期行按批清理：落在没整月过期的分区里的行，早于 cutoff 的被删、之后的留下；每批至多 limit 行。
func TestAuditPurgeBefore(t *testing.T) {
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
	// 用当月分区（EnsurePartitions 建好）：月初的行算过期，此刻的行不算。
	now := time.Now()
	if err := audits.EnsurePartitions(ctx, now); err != nil {
		t.Fatal(err)
	}
	monthStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	if now.Sub(monthStart) < 2*time.Hour {
		t.Skip("too close to the start of the month for a within-partition cutoff")
	}
	insert := func(at time.Time) {
		t.Helper()
		if _, err := d.Pool.Exec(ctx,
			`INSERT INTO telemetry_query_audit (id, time, user_id, username, client_ip, signal, op, query, status)
			 VALUES ($1, $2, $3::uuid, 'it', '127.0.0.1', 1, 'log.search', '{}', 1)`, mgmtID(t), at, user); err != nil {
			t.Fatalf("insert audit: %v", err)
		}
	}
	for range 3 {
		insert(monthStart.Add(time.Minute))
	}
	insert(now)
	cutoff := monthStart.Add(time.Hour)

	if n, err := audits.PurgeBefore(ctx, cutoff, 2); err != nil || n != 2 {
		t.Fatalf("first batch: %d %v, want 2", n, err)
	}
	if n, err := audits.PurgeBefore(ctx, cutoff, 2); err != nil || n != 1 {
		t.Fatalf("second batch: %d %v, want 1", n, err)
	}
	if n, err := audits.PurgeBefore(ctx, cutoff, 2); err != nil || n != 0 {
		t.Fatalf("nothing left: %d %v", n, err)
	}
	var left int
	if err := d.Pool.QueryRow(ctx, "SELECT count(*) FROM telemetry_query_audit WHERE user_id = $1::uuid", user).Scan(&left); err != nil || left != 1 {
		t.Fatalf("rows after purge = %d, %v; want the recent one kept", left, err)
	}
	if _, err := audits.PurgeBefore(ctx, cutoff, 0); err == nil {
		t.Fatal("limit 0 must be rejected")
	}
}
