//go:build integration

package data

import (
	"context"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/incident"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/txrun"
)

// 租约队列的通用 SQL（kit/dbx.LeaseQueue）在真实表上的语义：领取即持有租约（期内别的领取拿不到、尝试次数 +1）；
// 以过期的领取（尝试次数已变）续租 / 落账 / 重试都不生效；重试把下次可领取时间推到退避之后；放回（退避 0）立刻可重领；
// 终态之后不再被领取。四张队列表共用这一份实现，在故障动作表上验一次。
func TestIntegration_LeaseQueueSemantics(t *testing.T) {
	d := newIntegrationIncidentData(t)
	ctx := context.Background()
	repo := NewActionRepo(d)
	txm := basedata.NewTxManager(d)
	const incident = "018f3e1a-0000-7000-8000-00000000a001"
	// 同一故障、同一类动作的待执行行按 ref_id 唯一：两行各指向不同的建议。
	if _, err := d.Pool.Exec(ctx, "INSERT INTO incident_action (id, incident_id, kind, ref_id, payload) VALUES ($1, $2, $3, $4, '{}'), ($5, $2, $3, $6, '{}')",
		"018f3e1a-0000-7000-8000-00000000a101", incident, biz.ActionVerify, "018f3e1a-0000-7000-8000-00000000a201",
		"018f3e1a-0000-7000-8000-00000000a102", "018f3e1a-0000-7000-8000-00000000a202"); err != nil {
		t.Fatal(err)
	}
	claimed, err := repo.Claim(ctx, 10, time.Minute)
	if err != nil || len(claimed) != 2 || claimed[0].Attempts != 1 {
		t.Fatalf("Claim() = %+v, %v; want both rows with attempts 1", claimed, err)
	}
	if again, _ := repo.Claim(ctx, 10, time.Minute); len(again) != 0 {
		t.Fatalf("claimed again within the lease: %+v", again)
	}
	a, b := claimed[0], claimed[1]

	// 过期的领取（次数不符）：重试不生效，行保持原租约。
	stale := *a
	stale.Attempts = 7
	if err := repo.Retry(ctx, &stale, 0, "stale"); err != nil {
		t.Fatal(err)
	}
	if again, _ := repo.Claim(ctx, 10, time.Minute); len(again) != 0 {
		t.Fatalf("a stale retry must not release the lease: %+v", again)
	}
	// 放回（退避 0）：立刻可以重领，次数再 +1。
	if err := repo.Retry(ctx, a, 0, ""); err != nil {
		t.Fatal(err)
	}
	again, err := repo.Claim(ctx, 10, time.Minute)
	if err != nil || len(again) != 1 || again[0].ID != a.ID || again[0].Attempts != 2 {
		t.Fatalf("after release: Claim() = %+v, %v; want only a with attempts 2", again, err)
	}
	a = again[0]
	// 带退避的重试：退避期内领不到，原因已记下。
	if err := repo.Retry(ctx, a, time.Hour, "boom"); err != nil {
		t.Fatal(err)
	}
	var lastErr string
	var soon bool
	if err := d.Pool.QueryRow(ctx, "SELECT last_error, next_time > now() + interval '59 minutes' FROM incident_action WHERE id = $1", a.ID).Scan(&lastErr, &soon); err != nil {
		t.Fatal(err)
	}
	if lastErr != "boom" || !soon {
		t.Fatalf("after retry: last_error = %q, pushed an hour = %v", lastErr, soon)
	}
	// 落账：过期的领取不命中（返回 false），当前的命中；终态之后不再被领取。
	finish := func(act *biz.Action, status int32) bool {
		var ok bool
		if err := txm.WithinTx(ctx, func(tx txrun.Tx) error {
			var err error
			ok, err = repo.FinishTx(ctx, tx, act, status, "done")
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return ok
	}
	staleB := *b
	staleB.Attempts = 9
	if finish(&staleB, biz.OutboxDone) {
		t.Fatal("a stale finish must not hit the fence")
	}
	if !finish(b, biz.OutboxDone) {
		t.Fatal("the current claim must be able to finish")
	}
	if _, err := d.Pool.Exec(ctx, "UPDATE incident_action SET next_time = now() - interval '1 second' WHERE id IN ($1, $2)", a.ID, b.ID); err != nil {
		t.Fatal(err)
	}
	if again, _ := repo.Claim(ctx, 10, time.Minute); len(again) != 1 || again[0].ID != a.ID {
		t.Fatalf("after finishing b only a may be claimed: %+v", again)
	}
}
