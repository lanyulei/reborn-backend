//go:build integration

package dbx

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/dbx/dbtest"

	"github.com/jackc/pgx/v5/pgxpool"
)

// newPartitionedTable 建一张带 DEFAULT 分区的临时范围分区表（用例结束时删除）。
func newPartitionedTable(t *testing.T, column string) (*pgxpool.Pool, Partitioner) {
	t.Helper()
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dbtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	table := fmt.Sprintf("kit_part_test_%d", time.Now().UnixNano()%1_000_000)
	ddl := strings.NewReplacer("__T__", table, "__C__", column).Replace(
		`CREATE TABLE __T__ (id bigserial, __C__ timestamptz NOT NULL DEFAULT now(), note text NOT NULL DEFAULT '') PARTITION BY RANGE (__C__);
		 CREATE TABLE __T___default PARTITION OF __T__ DEFAULT`)
	if _, err := pool.Exec(ctx, ddl); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "DROP TABLE IF EXISTS "+table+" CASCADE") })
	return pool, Partitioner{Table: table, Column: column}
}

func count(t *testing.T, pool *pgxpool.Pool, q string, args ...any) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), q, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return n
}

func attached(t *testing.T, pool *pgxpool.Pool, p Partitioner, at time.Time) bool {
	t.Helper()
	return count(t, pool, "SELECT count(*) FROM pg_inherits WHERE inhparent = $1::regclass AND inhrelid = to_regclass($2)", p.Table, p.Name(at)) == 1
}

// 月分区：预建、幂等、迁出 DEFAULT 再 ATTACH、边界不随会话时区漂移、OnCreate 钩子、属主对齐、接续半成品、
// DropBefore 只删过期的、PurgeDefault 只删 DEFAULT 里过期的行。
func TestIntegration_PartitionerMonthly(t *testing.T) {
	pool, p := newPartitionedTable(t, "create_time")
	ctx := context.Background()
	var created []string
	p.OnCreate = func(_ context.Context, _ *pgxpool.Pool, partition, owner string) error {
		if owner == "" {
			return fmt.Errorf("owner must be known when %s is created", partition)
		}
		created = append(created, partition)
		return nil
	}
	now := time.Date(2031, 5, 10, 12, 0, 0, 0, time.UTC)

	// DEFAULT 里预埋一行当月的数据：Ensure 须先迁出再 ATTACH。
	if _, err := pool.Exec(ctx, fmt.Sprintf("INSERT INTO %s (create_time, note) VALUES ($1, 'stray')", p.Table), now); err != nil {
		t.Fatal(err)
	}
	if count(t, pool, "SELECT count(*) FROM "+p.Default()) != 1 {
		t.Fatal("row should have landed in DEFAULT")
	}
	if err := p.EnsureAhead(ctx, pool, now, 2); err != nil {
		t.Fatalf("EnsureAhead() error = %v", err)
	}
	for i := 0; i <= 2; i++ {
		if !attached(t, pool, p, now.AddDate(0, i, 0)) {
			t.Fatalf("partition for month +%d missing", i)
		}
	}
	if attached(t, pool, p, now.AddDate(0, 3, 0)) {
		t.Fatal("must not create beyond the requested horizon")
	}
	if len(created) != 3 {
		t.Fatalf("OnCreate called %d times, want 3", len(created))
	}
	if count(t, pool, "SELECT count(*) FROM "+p.Default()) != 0 || count(t, pool, "SELECT count(*) FROM "+p.Name(now)) != 1 {
		t.Fatal("stray row must move from DEFAULT into the new partition")
	}
	// 幂等：再跑一遍对象不重建、钩子不再调用。
	if err := p.EnsureAhead(ctx, pool, now, 2); err != nil || len(created) != 3 {
		t.Fatalf("second EnsureAhead: err = %v, created = %d", err, len(created))
	}
	// 属主对齐父表。
	if count(t, pool, `SELECT count(*) FROM pg_class c, pg_class p WHERE c.oid = to_regclass($1) AND p.oid = $2::regclass AND c.relowner = p.relowner`,
		p.Name(now), p.Table) != 1 {
		t.Fatal("partition must be owned by the owner of the parent")
	}
	// 边界是 UTC 月初的绝对时刻：会话 TimeZone 为 +08 也不漂移。
	var bound string
	if err := pool.QueryRow(ctx,
		// pg_get_expr 按会话时区渲染边界：固定到 UTC 读出来比较（DSN 可能带 TimeZone=Asia/Shanghai）。
		"SELECT pg_get_expr(c.relpartbound, c.oid) FROM pg_class c, (SELECT set_config('TimeZone', 'UTC', true)) s WHERE c.oid = to_regclass($1)",
		p.Name(now)).Scan(&bound); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(bound, "2031-05-01 00:00:00+00") {
		t.Fatalf("partition bound = %q, want UTC month start", bound)
	}
	// 半成品（表已建、没挂上）接着做完，而不是报错或重建。
	half := now.AddDate(0, 3, 0)
	if _, err := pool.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (LIKE %s INCLUDING DEFAULTS INCLUDING CONSTRAINTS)", p.Name(half), p.Table)); err != nil {
		t.Fatal(err)
	}
	if err := p.Ensure(ctx, pool, half); err != nil || !attached(t, pool, p, half) {
		t.Fatalf("half-made partition must be completed: %v", err)
	}
	// 旧分区与 DEFAULT 里的过期行。
	old := now.AddDate(0, -8, 0)
	if err := p.Ensure(ctx, pool, old); err != nil {
		t.Fatal(err)
	}
	for _, at := range []time.Time{now.AddDate(0, -20, 0), now.AddDate(0, -19, 0), now.AddDate(0, -1, 0)} {
		if _, err := pool.Exec(ctx, fmt.Sprintf("INSERT INTO %s (create_time) VALUES ($1)", p.Table), at); err != nil {
			t.Fatal(err)
		}
	}
	if count(t, pool, "SELECT count(*) FROM "+p.Default()) != 3 {
		t.Fatal("rows without a partition must land in DEFAULT")
	}
	n, err := p.DropBefore(ctx, pool, now.AddDate(0, -6, 0))
	if err != nil || n != 1 {
		t.Fatalf("DropBefore = %d, %v; want 1", n, err)
	}
	if count(t, pool, "SELECT count(*) FROM pg_class WHERE relname = $1", p.Name(old)) != 0 {
		t.Fatal("expired partition must be dropped")
	}
	if !attached(t, pool, p, now) || count(t, pool, "SELECT count(*) FROM pg_class WHERE relname = $1", p.Default()) != 1 {
		t.Fatal("current partition and DEFAULT must stay")
	}
	if n, err := p.PurgeDefault(ctx, pool, now.AddDate(0, -12, 0), 1); err != nil || n != 1 {
		t.Fatalf("PurgeDefault(limit 1) = %d, %v", n, err)
	}
	if n, err := p.PurgeDefault(ctx, pool, now.AddDate(0, -12, 0), 10); err != nil || n != 1 {
		t.Fatalf("PurgeDefault(limit 10) = %d, %v; want the remaining expired row only", n, err)
	}
	if count(t, pool, "SELECT count(*) FROM "+p.Default()) != 1 {
		t.Fatal("row within the retention must stay in DEFAULT")
	}
	// 表名不合法：报错，不执行。
	bad := Partitioner{Table: p.Table + "; DROP TABLE x", Column: "create_time"}
	if err := bad.Ensure(ctx, pool, now); err == nil {
		t.Fatal("invalid table name must be rejected")
	}
}

// 日分区：命名、数据库时钟下的当期、按天预建与清理。
func TestIntegration_PartitionerDaily(t *testing.T) {
	pool, p := newPartitionedTable(t, "eval_time")
	p.Granularity = Daily
	ctx := context.Background()
	today, err := p.Current(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	if today.Hour() != 0 || today.Location() != time.UTC {
		t.Fatalf("Current = %v, want a UTC day start", today)
	}
	if err := p.EnsureAhead(ctx, pool, today, 1); err != nil {
		t.Fatal(err)
	}
	for i := 0; i <= 1; i++ {
		if !attached(t, pool, p, today.AddDate(0, 0, i)) {
			t.Fatalf("partition for day +%d missing", i)
		}
	}
	// 一行落在 +1 天的最后一微秒：仍在 +1 天的分区里（边界是右开）。
	var landed string
	if err := pool.QueryRow(ctx, fmt.Sprintf("INSERT INTO %s (eval_time) VALUES ($1) RETURNING tableoid::regclass::text", p.Table),
		today.AddDate(0, 0, 2).Add(-time.Microsecond)).Scan(&landed); err != nil {
		t.Fatal(err)
	}
	if landed != p.Name(today.AddDate(0, 0, 1)) {
		t.Fatalf("row landed in %s, want %s", landed, p.Name(today.AddDate(0, 0, 1)))
	}
	for _, offset := range []int{-10, -8} {
		if err := p.Ensure(ctx, pool, today.AddDate(0, 0, offset)); err != nil {
			t.Fatal(err)
		}
	}
	// 上界 ≤ cutoff 才删：-10 天（上界 -9 天）与 -8 天（上界 -7 天）在 cutoff = -7 天时都删；当天的不动。
	if n, err := p.DropBefore(ctx, pool, today.AddDate(0, 0, -7)); err != nil || n != 2 {
		t.Fatalf("DropBefore = %d, %v; want 2", n, err)
	}
	if n, err := p.DropBefore(ctx, pool, today.AddDate(0, 0, -7)); err != nil || n != 0 {
		t.Fatalf("second DropBefore = %d, %v; want 0", n, err)
	}
	if !attached(t, pool, p, today) {
		t.Fatal("today's partition must stay")
	}
}

// 父表还不是分区表（改分区的迁移尚未执行）：返回 ErrNotPartitioned，且不留下同名的独立表——留下的话之后的迁移
// 建同名分区会撞名失败。
func TestIntegration_PartitionerParentNotPartitioned(t *testing.T) {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dbtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	table := fmt.Sprintf("kit_plain_test_%d", time.Now().UnixNano()%1_000_000)
	if _, err := pool.Exec(ctx, "CREATE TABLE "+table+" (id bigserial, create_time timestamptz NOT NULL DEFAULT now())"); err != nil {
		t.Fatal(err)
	}
	p := Partitioner{Table: table, Column: "create_time"}
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)
	t.Cleanup(func() {
		for i := 0; i <= 2; i++ {
			_, _ = pool.Exec(context.Background(), "DROP TABLE IF EXISTS "+p.Name(p.step(now, i)))
		}
		_, _ = pool.Exec(context.Background(), "DROP TABLE IF EXISTS "+table)
	})
	if err := p.EnsureAhead(ctx, pool, now, 2); !errors.Is(err, ErrNotPartitioned) {
		t.Fatalf("EnsureAhead on a plain table: got %v, want ErrNotPartitioned", err)
	}
	if n := count(t, pool, "SELECT count(*) FROM pg_class WHERE relkind = 'r' AND relname LIKE $1", table+`\_%`); n != 0 {
		t.Fatalf("EnsureAhead left %d orphan tables behind", n)
	}
}
