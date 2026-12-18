//go:build integration

package data

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

// 权威范围随快照取出（未消费的与重放的都带）；按快照同步的采集源在「消失过宽限期仍未退役」时补跑一次，
// 补跑过（或没有可重放的全量、还在宽限期内）就不再入队，最近一次失败则隔一段时间再补。
func TestIntegration_PushAuthoritativeAndRetireRerun(t *testing.T) {
	d := newIntegrationData(t)
	ctx := context.Background()
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := d.Pool.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	src := mustID(t)
	exec(`INSERT INTO cmdb_sync_source (id, name, provider, config, env, interval_seconds, grace_period_seconds, enabled, next_run_time, last_status)
	      VALUES ($1, $2, $3, '{"models":["cloud_host"]}', 'prod', 604800, 3600, true, now() + interval '7 days', 'never')`,
		src, "push-"+src[len(src)-12:], cmdbcontract.ProviderPush)
	pushes, sched := NewPushRepo(d), NewSchedulerRepo(d)
	enqueue := func() int {
		t.Helper()
		n, err := sched.EnqueueDue(ctx, time.Now())
		if err != nil {
			t.Fatalf("EnqueueDue: %v", err)
		}
		return n
	}
	finishTasks := func() {
		t.Helper()
		exec(`UPDATE cmdb_sync_task SET status = $2 WHERE source_id = $1 AND status IN (`+cmdbcontract.SQLTaskActive+`)`, src, cmdbcontract.TaskSucceeded)
	}

	// 一份带权威范围的空全量快照：Take 带出范围；没有未消费的之后重放它，范围仍在。
	id, err := pushes.Store(ctx, src, []byte(`[]`), 0, cmdbcontract.PushModeFull)
	if err != nil {
		t.Fatal(err)
	}
	exec(`UPDATE cmdb_sync_push SET authoritative_models = $2 WHERE id = $1`, id, []string{"cloud_host"})
	for _, phase := range []string{"pending", "replayed"} {
		batch, err := pushes.Take(ctx, src)
		if err != nil || batch.Partial || len(batch.Snapshots) != 1 || !slices.Equal(batch.Snapshots[0].AuthoritativeModels, []string{"cloud_host"}) {
			t.Fatalf("%s Take() = %+v, %v", phase, batch, err)
		}
	}
	// 不带声明的快照：范围为空。
	plain, err := pushes.Store(ctx, src, []byte(`[]`), 0, cmdbcontract.PushModeFull)
	if err != nil {
		t.Fatal(err)
	}
	if batch, err := pushes.Take(ctx, src); err != nil || len(batch.Snapshots) != 1 || batch.Snapshots[0].ID != plain || batch.Snapshots[0].AuthoritativeModels != nil {
		t.Fatalf("undeclared Take() = %+v, %v", batch, err)
	}

	// 没有未消费的快照、没有消失的资源：不入队。
	if n := enqueue(); n != 0 {
		t.Fatalf("idle push source enqueued %d", n)
	}
	ci := mustID(t)
	exec(`INSERT INTO cmdb_ci (id, model_code, name, source, external_id, last_synced_at, missing_since)
	      VALUES ($1, 'cloud_host', $2, $3, $2, now(), now() - interval '10 minutes')`, ci, "gone-"+ci[len(ci)-12:], cmdbcontract.SourceOf(src))
	// 还在宽限期内：不入队。
	if n := enqueue(); n != 0 {
		t.Fatalf("resource still within its grace period enqueued %d", n)
	}
	// 过了宽限期、此后还没有运行过：补跑一次；已有活动任务时不重复入队。
	exec(`UPDATE cmdb_ci SET missing_since = now() - interval '2 hours' WHERE id = $1`, ci)
	exec(`UPDATE cmdb_sync_source SET last_run_time = now() - interval '90 minutes', last_status = $2 WHERE id = $1`, src, cmdbcontract.RunSucceeded)
	if n := enqueue(); n != 1 {
		t.Fatalf("overdue missing resource enqueued %d, want 1", n)
	}
	if n := enqueue(); n != 0 {
		t.Fatalf("a second tick with an active task enqueued %d", n)
	}
	// 补跑过了（最近一次运行晚于到期时刻）而资源仍未退役（受保护）：不再入队，不空转。
	finishTasks()
	exec(`UPDATE cmdb_sync_source SET last_run_time = now(), last_status = $2 WHERE id = $1`, src, cmdbcontract.RunSucceeded)
	if n := enqueue(); n != 0 {
		t.Fatalf("already re-run source enqueued %d", n)
	}
	// 补跑失败：刚失败不重入队，过了重试间隔才再补。
	exec(`UPDATE cmdb_sync_source SET last_status = $2 WHERE id = $1`, src, cmdbcontract.RunFailed)
	if n := enqueue(); n != 0 {
		t.Fatalf("freshly failed re-run enqueued %d", n)
	}
	exec(`UPDATE cmdb_sync_source SET last_run_time = now() - $2::interval - interval '1 minute' WHERE id = $1`, src, cmdbcontract.PushRetireRetryInterval)
	if n := enqueue(); n != 1 {
		t.Fatalf("failed re-run past the retry interval enqueued %d, want 1", n)
	}
	finishTasks()
	// 退役之后条件不再成立。
	exec(`UPDATE cmdb_ci SET status = $2 WHERE id = $1`, ci, cmdbcontract.CIStatusRetired)
	if n := enqueue(); n != 0 {
		t.Fatalf("retired resource enqueued %d", n)
	}
	// 没有可重放的全量：不补。
	exec(`UPDATE cmdb_ci SET status = 'active' WHERE id = $1`, ci)
	exec(`DELETE FROM cmdb_sync_push WHERE source_id = $1`, src)
	if n := enqueue(); n != 0 {
		t.Fatalf("source without a full snapshot enqueued %d", n)
	}
}
