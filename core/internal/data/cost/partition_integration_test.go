//go:build integration

package data

import (
	"context"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx/dbtest"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
)

// TestIntegration_CostLinePartitions 明细表的分区维护：预建当月与未来分区；过期月份整分区删除；落进 DEFAULT 分区的
// 过期行被清掉；保留期边界之后的分区与行不动。
func TestIntegration_CostLinePartitions(t *testing.T) {
	d, cleanup, err := basedata.NewData(&conf.Data{Database: &kitconf.Database{Source: dbtest.DSN(t)}})
	if err != nil {
		t.Fatalf("NewData() error = %v", err)
	}
	t.Cleanup(cleanup)
	ctx := context.Background()
	repo := NewBillRepo(d)
	account, resource := itID(t), itID(t)
	t.Cleanup(func() { _, _ = d.Pool.Exec(ctx, "DELETE FROM cost_line WHERE account_id = $1", account) })

	attached := func(name string) bool {
		var ok bool
		if err := d.Pool.QueryRow(ctx,
			"SELECT EXISTS (SELECT 1 FROM pg_inherits WHERE inhparent = 'cost_line'::regclass AND inhrelid = to_regclass($1))", name).Scan(&ok); err != nil {
			t.Fatal(err)
		}
		return ok
	}
	partitionOf := func(day time.Time) string {
		var rel string
		if err := d.Pool.QueryRow(ctx,
			"SELECT tableoid::regclass::text FROM cost_line WHERE account_id = $1 AND billing_day = $2::date", account, day).Scan(&rel); err != nil {
			t.Fatalf("partition of %s: %v", biz.FormatDay(day), err)
		}
		return rel
	}
	insert := func(day time.Time) {
		if _, err := d.Pool.Exec(ctx,
			`INSERT INTO cost_line (account_id, billing_day, resource_ref, charge_category, pricing_category, billed_cost, list_cost)
			 VALUES ($1, $2::date, $3, 1, 1, 1, 1)`, account, day, resource); err != nil {
			t.Fatalf("insert line %s: %v", biz.FormatDay(day), err)
		}
	}

	// 预建：当月与之后两个月。
	if err := repo.EnsureLinePartitions(ctx, 2); err != nil {
		t.Fatalf("EnsureLinePartitions() error = %v", err)
	}
	now := time.Now().UTC()
	for i := 0; i <= 2; i++ {
		if name := linePartitions.Name(now.AddDate(0, i, 0)); !attached(name) {
			t.Errorf("partition %s not attached after EnsureLinePartitions", name)
		}
	}
	// 当月的行落在当月分区；远古月份没有分区，行落进 DEFAULT 分区。
	today := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	ancient := time.Date(2019, 1, 15, 0, 0, 0, 0, time.UTC)
	insert(today)
	insert(ancient)
	if got, want := partitionOf(today), linePartitions.Name(today); got != want {
		t.Errorf("partition of today = %s, want %s", got, want)
	}
	if got := partitionOf(ancient); got != linePartitions.Default() {
		t.Errorf("partition of ancient row = %s, want %s", got, linePartitions.Default())
	}
	// 为一个过期月份建出分区（Ensure 会把 DEFAULT 里该月的行搬过去），再放一行进去。
	old := time.Date(2020, 3, 1, 0, 0, 0, 0, time.UTC)
	if err := linePartitions.Ensure(ctx, d.Pool, old); err != nil {
		t.Fatalf("Ensure(2020-03) error = %v", err)
	}
	insert(old.AddDate(0, 0, 9))
	if got, want := partitionOf(old.AddDate(0, 0, 9)), linePartitions.Name(old); got != want {
		t.Errorf("partition of 2020-03-10 = %s, want %s", got, want)
	}

	// 删过期：2020-03 整分区删除，DEFAULT 里 2019 年的行被清；当月分区与行原样保留。
	cutoff := now.AddDate(0, 0, -int(biz.MinLineRetention.Hours()/24))
	n, err := repo.DropLinesBefore(ctx, cutoff)
	if err != nil || n < 1 {
		t.Fatalf("DropLinesBefore() = %d, %v; want at least the 2020-03 partition dropped", n, err)
	}
	if attached(linePartitions.Name(old)) {
		t.Errorf("partition %s still attached after DropLinesBefore", linePartitions.Name(old))
	}
	var remaining int
	if err := d.Pool.QueryRow(ctx, "SELECT count(*) FROM cost_line WHERE account_id = $1", account).Scan(&remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != 1 {
		t.Errorf("rows remaining = %d, want 1 (only the current-month row)", remaining)
	}
	if !attached(linePartitions.Name(now)) {
		t.Errorf("current month partition dropped")
	}
	// 幂等：再跑一轮什么都不删。
	if n, err := repo.DropLinesBefore(ctx, cutoff); err != nil || n != 0 {
		t.Errorf("second DropLinesBefore() = %d, %v; want 0, nil", n, err)
	}
	if err := repo.EnsureLinePartitions(ctx, 2); err != nil {
		t.Errorf("second EnsureLinePartitions() error = %v", err)
	}
}
