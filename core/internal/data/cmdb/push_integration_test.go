//go:build integration

package data

import (
	"context"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

// 控制面写进推送型采集源的快照（容器平台、资源编排的登记兜底）：全量作废同源尚未消费的旧快照，已消费的不动；
// 增量不作废别的快照、逐份累积，空的不写，未消费的达到上限后拒绝（与数据面推送入口同一上限）。
func TestIntegration_PushSnapshots(t *testing.T) {
	d := openIntegrationCmdbData(t)
	ctx := context.Background()
	source := mustID(t)
	t.Cleanup(func() {
		_, _ = d.Pool.Exec(ctx, `DELETE FROM cmdb_sync_source WHERE id = $1`, source)
	})
	if _, err := d.Pool.Exec(ctx, `INSERT INTO cmdb_sync_source (id, name, provider, config) VALUES ($1, $2, $3, '{}')`,
		source, "push-"+source[:8], cmdbcontract.ProviderPush); err != nil {
		t.Fatal(err)
	}
	repo := NewPushSnapshotRepo(d)
	res := func(n int) []cmdbcontract.PluginResource {
		out := make([]cmdbcontract.PluginResource, n)
		for i := range out {
			out[i] = cmdbcontract.PluginResource{
				ModelCode: "cloud_host", ExternalID: "i-" + source[:4] + "-" + string(rune('a'+i%26)) + string(rune('a'+i/26)),
				Name: "h" + string(rune('a'+i%26)), Attrs: map[string]any{"n": i},
			}
		}
		return out
	}
	pending := func(mode string) (n int, count int) {
		t.Helper()
		if err := d.Pool.QueryRow(ctx, `SELECT count(*), COALESCE(sum(resource_count), 0) FROM cmdb_sync_push
			WHERE source_id = $1 AND consumed_time IS NULL AND mode = $2`, source, mode).Scan(&n, &count); err != nil {
			t.Fatal(err)
		}
		return n, count
	}

	// 全量两份：前一份还没消费，被后一份作废。
	for _, n := range []int{3, 2} {
		if err := repo.StoreSnapshot(ctx, source, res(n), nil); err != nil {
			t.Fatalf("StoreSnapshot(%d) error = %v", n, err)
		}
	}
	if n, count := pending(cmdbcontract.PushModeFull); n != 1 || count != 2 {
		t.Fatalf("full snapshots pending = %d carrying %d resources, want 1 carrying 2", n, count)
	}
	// 增量两份：都在，全量那份也还在。
	for range 2 {
		if err := repo.StoreMergeSnapshot(ctx, source, res(5)); err != nil {
			t.Fatalf("StoreMergeSnapshot() error = %v", err)
		}
	}
	if err := repo.StoreMergeSnapshot(ctx, source, nil); err != nil {
		t.Fatalf("an empty merge snapshot must be a no-op, got %v", err)
	}
	if n, count := pending(cmdbcontract.PushModeMerge); n != 2 || count != 10 {
		t.Fatalf("merge snapshots pending = %d carrying %d resources, want 2 carrying 10", n, count)
	}
	if n, _ := pending(cmdbcontract.PushModeFull); n != 1 {
		t.Fatalf("a merge snapshot must not drop the full one, pending full = %d", n)
	}
	// 一份增量已消费：之后的全量只作废还没消费的。
	if _, err := d.Pool.Exec(ctx, `UPDATE cmdb_sync_push SET consumed_time = now() WHERE source_id = $1 AND mode = $2
		AND id = (SELECT id FROM cmdb_sync_push WHERE source_id = $1 AND mode = $2 AND consumed_time IS NULL ORDER BY received_time, id LIMIT 1)`,
		source, cmdbcontract.PushModeMerge); err != nil {
		t.Fatal(err)
	}
	if err := repo.StoreSnapshot(ctx, source, res(1), nil); err != nil {
		t.Fatal(err)
	}
	if n, count := pending(cmdbcontract.PushModeFull); n != 1 || count != 1 {
		t.Fatalf("after a new full snapshot: pending full = %d carrying %d, want 1 carrying 1", n, count)
	}
	if n, _ := pending(cmdbcontract.PushModeMerge); n != 0 {
		t.Fatalf("the new full snapshot must supersede the unconsumed merge, pending merge = %d", n)
	}
	var consumed int
	if err := d.Pool.QueryRow(ctx, `SELECT count(*) FROM cmdb_sync_push WHERE source_id = $1 AND consumed_time IS NOT NULL`, source).Scan(&consumed); err != nil || consumed != 1 {
		t.Fatalf("consumed snapshots = %d, %v, want 1 (a consumed snapshot is never dropped)", consumed, err)
	}
	if _, ok, err := repo.LatestSnapshotTime(ctx, source); err != nil || !ok {
		t.Fatalf("LatestSnapshotTime() = %v, %v", ok, err)
	}

	// 权威范围：声明了才写进列里（空的全量快照也照常写入），不声明的快照这一列是 NULL。
	if err := repo.StoreSnapshot(ctx, source, res(0), []string{"cloud_host", "cloud_disk"}); err != nil {
		t.Fatalf("StoreSnapshot(authoritative) error = %v", err)
	}
	var scope []string
	var payload string
	if err := d.Pool.QueryRow(ctx, `SELECT authoritative_models, payload::text FROM cmdb_sync_push
		WHERE source_id = $1 AND consumed_time IS NULL AND mode = $2`, source, cmdbcontract.PushModeFull).Scan(&scope, &payload); err != nil {
		t.Fatal(err)
	}
	if len(scope) != 2 || scope[0] != "cloud_host" || scope[1] != "cloud_disk" || payload != "[]" {
		t.Fatalf("authoritative snapshot: scope = %v, payload = %s", scope, payload)
	}
	if err := repo.StoreSnapshot(ctx, source, res(1), nil); err != nil {
		t.Fatal(err)
	}
	if err := d.Pool.QueryRow(ctx, `SELECT authoritative_models FROM cmdb_sync_push
		WHERE source_id = $1 AND consumed_time IS NULL AND mode = $2`, source, cmdbcontract.PushModeFull).Scan(&scope); err != nil || scope != nil {
		t.Fatalf("an undeclared snapshot must leave the scope NULL, got %v, %v", scope, err)
	}

	// 未消费的增量达到上限后拒绝：先灌到只差一份，再写两份——前一份成功（正好到上限），后一份被拒。
	if _, err := d.Pool.Exec(ctx, `INSERT INTO cmdb_sync_push (id, source_id, resource_count, payload, mode)
		SELECT gen_random_uuid(), $1, 1, '[]'::jsonb, $2 FROM generate_series(1, $3::int)`, source, cmdbcontract.PushModeMerge, cmdbcontract.PushMaxPendingMerges-1); err != nil {
		t.Fatal(err)
	}
	if err := repo.StoreMergeSnapshot(ctx, source, res(1)); err != nil {
		t.Fatalf("StoreMergeSnapshot() below the limit error = %v", err)
	}
	if err := repo.StoreMergeSnapshot(ctx, source, res(1)); err == nil {
		t.Fatal("StoreMergeSnapshot() must refuse once PushMaxPendingMerges merge snapshots are unconsumed")
	}
	if n, _ := pending(cmdbcontract.PushModeMerge); n != cmdbcontract.PushMaxPendingMerges {
		t.Fatalf("pending merge snapshots = %d, want %d", n, cmdbcontract.PushMaxPendingMerges)
	}
}
