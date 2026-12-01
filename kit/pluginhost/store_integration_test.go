//go:build integration

package pluginhost

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/lanyulei/reborn/backend/kit/plugin"
)

// newIntegrationPool 真实连接池；未配置 TEST_DATABASE_SOURCE 时跳过；库名须含 "test"（会清空插件登记表）。
func newIntegrationPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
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
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(context.Background(), `TRUNCATE plugin_bundle, plugin_host, plugin_discovery CASCADE`); err != nil {
		t.Fatalf("truncate (are migrations 0096 and 0097 applied?): %v", err)
	}
	return pool
}

const (
	bundleA = "0193f1a0-0000-7000-8000-00000000000a"
	bundleB = "0193f1a0-0000-7000-8000-00000000000b"
	bundleN = "0193f1a0-0000-7000-8000-00000000000c"
)

func seedBundle(t *testing.T, pool *pgxpool.Pool, id, group, name string, plugins ...string) {
	t.Helper()
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `INSERT INTO plugin_bundle (id, group_code, name, version, file_name, sha256, signature, limits, enabled, revision, restart_seq)
		VALUES ($1, $2, $3, '1.2.0', $5, $6, '\x0102', '{"memory_mb":512,"cpus":0.5,"call_timeout_ms":3000}', $4, 3, 2)`,
		id, group, name, name != "off_pack", name+".bin", fmt.Sprintf("%064x", len(name)*1000+int(name[0]))); err != nil {
		t.Fatal(err)
	}
	for _, p := range plugins {
		if _, err := pool.Exec(ctx, `INSERT INTO plugin_item (name, bundle_id, group_code, meta) VALUES ($1, $2, $3, '{"models":["cloud_host"]}')`, p, id, group); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPGStoreDesired(t *testing.T) {
	pool := newIntegrationPool(t)
	seedBundle(t, pool, bundleB, GroupCMDB, "off_pack")
	seedBundle(t, pool, bundleA, GroupCMDB, "cloud_pack", "zeta_ecs", "alpha_ecs")
	seedBundle(t, pool, bundleN, GroupNotify, "sms_pack", "sms_x")

	got, err := NewPGStore(pool).Desired(context.Background(), GroupCMDB)
	if err != nil {
		t.Fatal(err)
	}
	// 只含本分组，按包名排序；停用的也在内；没有插件的包得到空切片而不是 NULL。
	if len(got) != 2 || got[0].Name != "cloud_pack" || got[1].Name != "off_pack" {
		t.Fatalf("desired = %+v", got)
	}
	b := got[0]
	if b.ID != bundleA || b.Version != "1.2.0" || b.FileName != "cloud_pack.bin" || len(b.SHA256) != 64 ||
		string(b.Signature) != "\x01\x02" || !b.Enabled || b.Revision != 3 || b.RestartSeq != 2 {
		t.Fatalf("bundle = %+v", b)
	}
	if len(b.Items) != 2 || b.Items[0].Name != "alpha_ecs" || b.Items[1].Name != "zeta_ecs" ||
		strings.Join(b.Items[0].Models, ",") != "cloud_host" || b.Items[0].Title != "" {
		t.Fatalf("items = %+v", b.Items)
	}
	if b.Limits.MemoryMB != 512 || b.Limits.CPUs != 0.5 || b.Limits.CallTimeoutMS != 3000 || b.Limits.PIDs != 0 {
		t.Fatalf("limits = %+v", b.Limits)
	}
	if got[1].Enabled || len(got[1].Items) != 0 {
		t.Fatalf("bundle without plugins = %+v", got[1])
	}
}

func TestPGStoreReport(t *testing.T) {
	pool := newIntegrationPool(t)
	ctx := context.Background()
	seedBundle(t, pool, bundleA, GroupCMDB, "cloud_pack", "alpha_ecs")
	seedBundle(t, pool, bundleB, GroupCMDB, "other_pack", "beta_ecs")
	seedBundle(t, pool, bundleN, GroupNotify, "sms_pack", "sms_x")
	store := NewPGStore(pool)

	type row struct {
		instance, bundle, state, isolation, lastErr string
		revision                                    int64
		pid                                         int
		fresh                                       bool
	}
	rows := func() []row {
		t.Helper()
		rs, err := pool.Query(ctx, `SELECT instance_id, bundle_id::text, state, isolation, last_error, revision, pid, report_time > now() - interval '1 minute'
			FROM plugin_instance ORDER BY instance_id, bundle_id`)
		if err != nil {
			t.Fatal(err)
		}
		out, err := pgx.CollectRows(rs, func(r pgx.CollectableRow) (row, error) {
			var x row
			return x, r.Scan(&x.instance, &x.bundle, &x.state, &x.isolation, &x.lastErr, &x.revision, &x.pid, &x.fresh)
		})
		if err != nil {
			t.Fatal(err)
		}
		return out
	}

	// 别的实例、别的分组、早已下线的实例各留一行。
	for _, q := range []string{
		`INSERT INTO plugin_instance (instance_id, bundle_id, group_code, state) VALUES ('cmdb@other', '` + bundleA + `', 'cmdb', 'running')`,
		`INSERT INTO plugin_instance (instance_id, bundle_id, group_code, state) VALUES ('notify@n1', '` + bundleN + `', 'notify', 'running')`,
		`INSERT INTO plugin_instance (instance_id, bundle_id, group_code, state, report_time) VALUES ('cmdb@dead', '` + bundleA + `', 'cmdb', 'running', now() - interval '2 days')`,
		`INSERT INTO plugin_instance (instance_id, bundle_id, group_code, state, report_time) VALUES ('notify@dead', '` + bundleN + `', 'notify', 'running', now() - interval '2 days')`,
	} {
		if _, err := pool.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}

	long := strings.Repeat("错", maxLastError) // 按字节截断会切在字符中间
	if err := store.Report(ctx, "cmdb@me", GroupCMDB, plugin.IsolationCgroup, []InstanceState{
		{BundleID: bundleA, Revision: 3, Version: "1.2.0", State: plugin.StateRunning, PID: 4242, Starts: 2, MemoryBytes: 1 << 20},
		{BundleID: bundleB, State: StateFailed, LastError: long},
		{BundleID: "0193f1a0-0000-7000-8000-0000000000ff", State: plugin.StateRunning}, // 包刚被删除：跳过，不让整批失败
	}); err != nil {
		t.Fatal(err)
	}
	got := rows()
	want := map[string]bool{"cmdb@me/" + bundleA: true, "cmdb@me/" + bundleB: true, "cmdb@other/" + bundleA: true, "notify@n1/" + bundleN: true, "notify@dead/" + bundleN: true}
	if len(got) != len(want) {
		t.Fatalf("rows = %+v", got)
	}
	for _, r := range got {
		if !want[r.instance+"/"+r.bundle] {
			t.Fatalf("unexpected row %+v (cmdb@dead must be purged; other groups untouched)", r)
		}
		switch r.instance + "/" + r.bundle {
		case "cmdb@me/" + bundleA:
			if r.state != plugin.StateRunning || r.isolation != "cgroup" || r.revision != 3 || r.pid != 4242 || !r.fresh {
				t.Fatalf("row = %+v", r)
			}
		case "cmdb@me/" + bundleB:
			if r.state != StateFailed || len(r.lastErr) == 0 || len(r.lastErr) > maxLastError || !strings.HasPrefix(long, r.lastErr) {
				t.Fatalf("truncated last_error has %d bytes", len(r.lastErr))
			}
		}
	}

	// 下一轮整体覆盖：更新已有的行，本实例不再有的包删掉，别的实例不动。
	if err := store.Report(ctx, "cmdb@me", GroupCMDB, plugin.IsolationWatchdog, []InstanceState{
		{BundleID: bundleA, Revision: 4, Version: "1.3.0", State: plugin.StateQuarantined, LastError: "process crashed"},
	}); err != nil {
		t.Fatal(err)
	}
	got = rows()
	if len(got) != 4 {
		t.Fatalf("rows after second report = %+v", got)
	}
	for _, r := range got {
		if r.instance == "cmdb@me" && (r.bundle != bundleA || r.state != plugin.StateQuarantined || r.isolation != "watchdog" || r.revision != 4 || r.pid != 0 || r.lastErr != "process crashed") {
			t.Fatalf("row = %+v", r)
		}
	}

	// 一个包都没有：本实例的行清空。
	if err := store.Report(ctx, "cmdb@me", GroupCMDB, plugin.IsolationWatchdog, nil); err != nil {
		t.Fatal(err)
	}
	for _, r := range rows() {
		if r.instance == "cmdb@me" {
			t.Fatalf("row left after an empty report: %+v", r)
		}
	}

	// 删除包级联清掉它的状态行。
	if _, err := pool.Exec(ctx, `DELETE FROM plugin_bundle WHERE id = $1`, bundleA); err != nil {
		t.Fatal(err)
	}
	for _, r := range rows() {
		if r.bundle == bundleA {
			t.Fatalf("instance row survived bundle deletion: %+v", r)
		}
	}
}

func TestPGStoreHeartbeat(t *testing.T) {
	pool := newIntegrationPool(t)
	ctx := context.Background()
	store := NewPGStore(pool)
	type row struct {
		boot, isolation  string
		signed, conflict bool
		fresh            bool
	}
	get := func(id string) row {
		t.Helper()
		var r row
		if err := pool.QueryRow(ctx, `SELECT boot_id, isolation, signature_required, conflict, report_time > now() - interval '1 minute' FROM plugin_host WHERE instance_id = $1`, id).
			Scan(&r.boot, &r.isolation, &r.signed, &r.conflict, &r.fresh); err != nil {
			t.Fatal(err)
		}
		return r
	}
	a := HostInfo{InstanceID: "cmdb@same", Group: GroupCMDB, BootID: "boot-a", Isolation: plugin.IsolationCgroup, SignatureRequired: true}
	b := HostInfo{InstanceID: "cmdb@same", Group: GroupCMDB, BootID: "boot-b", Isolation: plugin.IsolationWatchdog}

	// 首次上报、同一进程的后续上报：没有冲突。
	if conflict, err := store.Heartbeat(ctx, a); err != nil || conflict {
		t.Fatalf("first heartbeat: %v %v", conflict, err)
	}
	a.Seen = true
	if conflict, err := store.Heartbeat(ctx, a); err != nil || conflict {
		t.Fatalf("second heartbeat: %v %v", conflict, err)
	}
	if r := get("cmdb@same"); r.boot != "boot-a" || r.isolation != "cgroup" || !r.signed || r.conflict || !r.fresh {
		t.Fatalf("row = %+v", r)
	}
	// 进程重启（新 boot_id、还没写过）：接管这一行，不算冲突。
	if conflict, err := store.Heartbeat(ctx, b); err != nil || conflict {
		t.Fatalf("takeover: %v %v", conflict, err)
	}
	// 旧进程其实还活着，下一次心跳发现这一行被别人改写了：冲突，并落在行上。
	if conflict, err := store.Heartbeat(ctx, a); err != nil || !conflict {
		t.Fatalf("old process after takeover: %v %v", conflict, err)
	}
	if r := get("cmdb@same"); !r.conflict || r.boot != "boot-a" {
		t.Fatalf("row after conflict = %+v", r)
	}
	// 另一个进程随后也发现了：两边都知道。
	b.Seen = true
	if conflict, err := store.Heartbeat(ctx, b); err != nil || !conflict {
		t.Fatalf("new process after the old one wrote again: %v %v", conflict, err)
	}

	// 早已下线的实例被清掉；别的分组不动。
	for _, q := range []string{
		`INSERT INTO plugin_host (instance_id, group_code, boot_id, report_time) VALUES ('cmdb@dead', 'cmdb', 'x', now() - interval '2 days')`,
		`INSERT INTO plugin_host (instance_id, group_code, boot_id, report_time) VALUES ('notify@dead', 'notify', 'x', now() - interval '2 days')`,
	} {
		if _, err := pool.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.Heartbeat(ctx, HostInfo{InstanceID: "cmdb@other", Group: GroupCMDB, BootID: "boot-c"}); err != nil {
		t.Fatal(err)
	}
	var ids []string
	rows, err := pool.Query(ctx, `SELECT instance_id FROM plugin_host ORDER BY instance_id`)
	if err != nil {
		t.Fatal(err)
	}
	if ids, err = pgx.CollectRows(rows, pgx.RowTo[string]); err != nil {
		t.Fatal(err)
	}
	if strings.Join(ids, ",") != "cmdb@other,cmdb@same,notify@dead" {
		t.Fatalf("hosts = %v", ids)
	}
}

func TestPGStoreReportDiscoveries(t *testing.T) {
	pool := newIntegrationPool(t)
	ctx := context.Background()
	store := NewPGStore(pool)
	manifest := []byte(`{"bundle":"p","group":"cmdb","version":"1","plugins":[{"name":"a","models":["cloud_host"]}]}`)
	sig := make([]byte, 64)
	count := func(where string) int {
		t.Helper()
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM plugin_discovery WHERE `+where).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	for _, q := range []string{
		`INSERT INTO plugin_discovery (instance_id, file_name, group_code, sha256) VALUES ('cmdb@other', 'x', 'cmdb', repeat('1', 64))`,
		`INSERT INTO plugin_discovery (instance_id, file_name, group_code, sha256, report_time) VALUES ('cmdb@dead', 'x', 'cmdb', repeat('1', 64), now() - interval '2 days')`,
		`INSERT INTO plugin_discovery (instance_id, file_name, group_code, sha256, report_time) VALUES ('notify@dead', 'x', 'notify', repeat('1', 64), now() - interval '2 days')`,
	} {
		if _, err := pool.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.ReportDiscoveries(ctx, "cmdb@me", GroupCMDB, []Discovery{
		{FileName: "good", SHA256: strings.Repeat("a", 64), Size: 123, Manifest: manifest, Signature: sig, SignatureOK: true},
		{FileName: "bare", SHA256: strings.Repeat("b", 64), Size: 5, ManifestError: "manifest file bare.manifest.json not found"},
	}); err != nil {
		t.Fatal(err)
	}
	if n := count(`instance_id = 'cmdb@me'`); n != 2 {
		t.Fatalf("rows for this instance = %d", n)
	}
	if n := count(`instance_id = 'cmdb@me' AND file_name = 'good' AND size_bytes = 123 AND signature_ok AND octet_length(signature) = 64 AND manifest->>'bundle' = 'p' AND manifest_error = ''`); n != 1 {
		t.Fatal("the good row was not stored as reported")
	}
	if n := count(`instance_id = 'cmdb@me' AND file_name = 'bare' AND manifest IS NULL AND signature IS NULL AND NOT signature_ok AND manifest_error <> ''`); n != 1 {
		t.Fatal("the bare row was not stored as reported")
	}
	if count(`instance_id = 'cmdb@dead'`) != 0 || count(`instance_id = 'cmdb@other'`) != 1 || count(`instance_id = 'notify@dead'`) != 1 {
		t.Fatal("stale rows of this group must be purged; other instances and groups left alone")
	}
	// 下一轮整体覆盖：变了的更新，没了的删掉。
	if err := store.ReportDiscoveries(ctx, "cmdb@me", GroupCMDB, []Discovery{
		{FileName: "good", SHA256: strings.Repeat("c", 64), Size: 124, ManifestError: "gone"},
	}); err != nil {
		t.Fatal(err)
	}
	if count(`instance_id = 'cmdb@me'`) != 1 || count(`instance_id = 'cmdb@me' AND sha256 = repeat('c', 64) AND manifest IS NULL AND signature IS NULL AND NOT signature_ok`) != 1 {
		t.Fatal("second report did not overwrite")
	}
	if err := store.ReportDiscoveries(ctx, "cmdb@me", GroupCMDB, nil); err != nil || count(`instance_id = 'cmdb@me'`) != 0 {
		t.Fatalf("empty report: %v", err)
	}
}
