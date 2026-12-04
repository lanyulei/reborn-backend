//go:build integration

package data

import (
	"context"
	"errors"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/k8s"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	kc "github.com/lanyulei/reborn/backend/kit/k8scontract"
	"github.com/lanyulei/reborn/backend/kit/workq"
)

// 「申请权限」变更单的执行队列（workq.Store）：领取置为执行中、尝试次数 +1、租约期内不被重领；Retry 到期后可重领；
// 落账以「仍是执行中且尝试次数等于领取时的值」为围栏（旧句柄 ErrFenceLost）；Release 退回已批准且退掉本次尝试；
// Drop 置为失败并记原因；过了失效时间的不领取、由 Expire 作废；积压自报与领取同一口径。
func TestIntegration_PermissionQueue(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	if _, err := e.pool.Exec(ctx, "TRUNCATE TABLE k8s_change"); err != nil {
		t.Fatal(err)
	}
	cluster := e.create("queue-a", kc.AccessAgent, nil)
	changes := NewChangeRepo(e.data)
	approve := func(ttl string) string {
		id, _ := idgen.NewID()
		c := &biz.Change{
			ID: id, Kind: kc.ChangeKindPermission, ClusterID: cluster.ID, ClusterName: cluster.Name, Action: "permission_request",
			Summary: "s", Display: &kc.ChangeDisplay{}, Params: []byte(`{"namespace":"team-a","level":2}`), Status: kc.ChangePending,
			RequesterID: uAlice, RequesterName: "alice",
		}
		if err := changes.Create(ctx, c, nil); err != nil {
			t.Fatal(err)
		}
		if _, err := e.pool.Exec(ctx, "UPDATE k8s_change SET status = $2, approve_time = now(), expire_time = now() + $3::interval WHERE id = $1",
			id, kc.ChangeApproved, ttl); err != nil {
			t.Fatal(err)
		}
		return id
	}
	state := func(id string) (status int32, attempts int32, message string) {
		t.Helper()
		if err := e.pool.QueryRow(ctx, "SELECT status, attempts, message FROM k8s_change WHERE id = $1", id).Scan(&status, &attempts, &message); err != nil {
			t.Fatal(err)
		}
		return status, attempts, message
	}
	backlog := func() (int64, bool) {
		t.Helper()
		var n int64
		var oldest *time.Time
		if err := e.pool.QueryRow(ctx, changes.Backlog().BacklogSQL()).Scan(&n, &oldest); err != nil {
			t.Fatalf("backlog sql: %v", err)
		}
		return n, oldest != nil
	}

	first := approve("1 hour")
	expired := approve("-1 second")
	if n, has := backlog(); n != 1 || !has {
		t.Fatalf("backlog = %d (oldest %v), want 1 pending (the expired one does not count)", n, has)
	}

	// 领取：置为执行中、次数 1；租约期内第二次领不到。
	items, err := changes.Claim(ctx, 10, 2*time.Minute)
	if err != nil || len(items) != 1 || items[0].ID != first || items[0].Attempts != 1 || items[0].Kind != kc.ChangeKindPermission {
		t.Fatalf("Claim() = %+v, %v; want the approved change with attempts 1", items, err)
	}
	held := items[0]
	if st, at, _ := state(first); st != kc.ChangeExecuting || at != 1 {
		t.Fatalf("after claim: status = %d attempts = %d", st, at)
	}
	if again, err := changes.Claim(ctx, 10, 2*time.Minute); err != nil || len(again) != 0 {
		t.Fatalf("second Claim() within the lease = %+v, %v; want none", again, err)
	}
	if n, _ := backlog(); n != 0 {
		t.Fatalf("backlog while held = %d, want 0", n)
	}

	// 暂时性失败：原因写下、租约到期（退避 0）即可重领，次数变 2；旧句柄的落账撞围栏。
	if err := changes.Retry(ctx, held, 0, "db down"); err != nil {
		t.Fatal(err)
	}
	if _, _, msg := state(first); msg != "db down" {
		t.Fatalf("message after Retry = %q", msg)
	}
	if n, _ := backlog(); n != 1 {
		t.Fatalf("backlog after Retry(0) = %d, want 1 (lease expired)", n)
	}
	items, err = changes.Claim(ctx, 10, 2*time.Minute)
	if err != nil || len(items) != 1 || items[0].Attempts != 2 {
		t.Fatalf("re-Claim() = %+v, %v; want attempts 2", items, err)
	}
	if err := changes.Done(ctx, held); !errors.Is(err, workq.ErrFenceLost) {
		t.Fatalf("Done() with the stale handle error = %v, want ErrFenceLost", err)
	}
	if err := changes.Retry(ctx, held, 0, "stale"); err != nil {
		t.Fatalf("Retry() with the stale handle must be a no-op, got %v", err)
	}
	if err := changes.Done(ctx, items[0]); err != nil {
		t.Fatal(err)
	}
	if st, at, msg := state(first); st != kc.ChangeSucceeded || at != 2 || msg != "" {
		t.Fatalf("after Done: status = %d attempts = %d message = %q", st, at, msg)
	}
	if err := changes.Done(ctx, items[0]); !errors.Is(err, workq.ErrFenceLost) {
		t.Fatalf("Done() twice error = %v, want ErrFenceLost", err)
	}

	// 停机放回：退回已批准、次数退掉；再领取从 1 开始；放弃写失败与原因。
	second := approve("1 hour")
	items, err = changes.Claim(ctx, 10, 2*time.Minute)
	if err != nil || len(items) != 1 || items[0].ID != second {
		t.Fatalf("Claim() = %+v, %v; want the second change", items, err)
	}
	if err := changes.Release(ctx, items[0]); err != nil {
		t.Fatal(err)
	}
	if st, at, _ := state(second); st != kc.ChangeApproved || at != 0 {
		t.Fatalf("after Release: status = %d attempts = %d; want approved / 0", st, at)
	}
	items, err = changes.Claim(ctx, 10, 2*time.Minute)
	if err != nil || len(items) != 1 || items[0].Attempts != 1 {
		t.Fatalf("Claim() after Release = %+v, %v; want attempts 1", items, err)
	}
	if err := changes.Drop(ctx, items[0], "not allowed"); err != nil {
		t.Fatal(err)
	}
	if st, _, msg := state(second); st != kc.ChangeFailed || msg != "not allowed" {
		t.Fatalf("after Drop: status = %d message = %q", st, msg)
	}

	// 过期的从未被领取；Expire 作废它。
	if st, at, _ := state(expired); st != kc.ChangeApproved || at != 0 {
		t.Fatalf("an expired change must never be claimed: status = %d attempts = %d", st, at)
	}
	if n, err := changes.Expire(ctx); err != nil || n != 1 {
		t.Fatalf("Expire() = %d, %v; want 1", n, err)
	}
	if st, _, _ := state(expired); st != kc.ChangeExpired {
		t.Fatalf("after Expire: status = %d", st)
	}
	if n, has := backlog(); n != 0 || has {
		t.Fatalf("final backlog = %d (oldest %v), want empty with no age", n, has)
	}
}
