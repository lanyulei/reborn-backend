package biz_test

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"
	"github.com/lanyulei/reborn/backend/provision/internal/biztest"
)

// 清扫器绝不重新排队：失联的运行置为结果未知、释放栈锁；会写状态的运行给栈设围栏期。
func TestSweepNeverRequeues(t *testing.T) {
	for kind, fenced := range map[string]bool{
		provisioncontract.RunApply: true,
		provisioncontract.RunSync:  true,
		provisioncontract.RunPlan:  false,
		provisioncontract.RunCheck: false,
	} {
		e := newEnv(t)
		id := e.queue(1, kind)
		if kind == provisioncontract.RunApply {
			e.addPlan(id, changeSet())
		}
		task := e.claim(id)
		started := e.store.Now()

		// 租约未到期：不动。
		e.store.Advance(59 * time.Second)
		if n, err := e.house.SweepLeases(ctx); err != nil || n != 0 {
			t.Fatalf("%s: sweep before expiry = %d, %v", kind, n, err)
		}
		e.store.Advance(2 * time.Second)
		if n, err := e.house.SweepLeases(ctx); err != nil || n != 1 {
			t.Fatalf("%s: sweep = %d, %v", kind, n, err)
		}
		run, stack := e.store.Run(id), e.store.Stack(stackID)
		if run.Status != provisioncontract.RunUnknown || run.Error != biz.LeaseExpiredReason || run.Finished.IsZero() || run.Outcome != "" {
			t.Fatalf("%s: run = %s %q", kind, run.Status, run.Error)
		}
		if run.LeaseToken != task.LeaseToken || run.RunnerID != runnerID {
			t.Fatalf("%s: lease token / runner must be kept so the node can still upload a pending state", kind)
		}
		if stack.LockRunID != "" || stack.LockToken != 1 {
			t.Fatalf("%s: stack lock = %+v", kind, stack)
		}
		wantFence := time.Time{}
		if fenced {
			wantFence = started.Add(time.Hour + 5*time.Minute) // 运行的最迟结束时间
		}
		if !stack.FenceUntil.Equal(wantFence) {
			t.Fatalf("%s: fence_until = %v, want %v", kind, stack.FenceUntil, wantFence)
		}
		// 不会再被任何人领到：没有重新排队这回事。
		e.claimNone()
		if n, _ := e.house.SweepLeases(ctx); n != 0 {
			t.Fatalf("%s: swept twice", kind)
		}
		if got := e.store.Run(id).Status; got != provisioncontract.RunUnknown {
			t.Fatalf("%s: run = %s after another claim attempt", kind, got)
		}
		if e.obs.Runs(biz.EventLeaseExpired) != 1 {
			t.Fatalf("%s: lease_expired = %d", kind, e.obs.Runs(biz.EventLeaseExpired))
		}
	}
}

func TestSweepFenceBlocksWritersOnly(t *testing.T) {
	e := newEnv(t)
	first := e.applyTask(1)
	e.store.Advance(2 * time.Minute)
	if n, _ := e.house.SweepLeases(ctx); n != 1 {
		t.Fatal("not swept")
	}
	e.store.UpdateStack(stackID, func(st *biztest.StackRow) { st.ActiveRunID = "" })

	// 围栏期内：只读核对照常派发，会写状态的不派发。
	check := e.claim(e.queue(2, provisioncontract.RunCheck))
	if check.FenceToken != first.FenceToken+1 {
		t.Fatalf("fence token = %d", check.FenceToken)
	}
	// 失联的那次运行的迟到写入：围栏令牌已过期。
	if err := e.write(first, stateJSON(lineage, 1)); !errors.Is(err, biz.ErrLeaseLost) {
		t.Fatalf("late write of the lost run: %v", err)
	}
	e.finish(check, provisioncontract.OutcomeOK)

	sync := e.queue(3, provisioncontract.RunSync)
	e.claimNone()
	e.store.Advance(2 * time.Hour)
	e.claim(sync)
}

func TestSweepStartupGrace(t *testing.T) {
	e := newEnv(t)
	wall := time.Unix(1_800_000_000, 0)
	e.house.WithOptions(biz.HousekeepOptions{SweepGrace: time.Minute, Clock: func() time.Time { return wall }})
	e.claim(e.queue(1, provisioncontract.RunCheck))
	e.store.Advance(10 * time.Minute) // 引擎全体停机期间租约早已过期

	if n, err := e.house.SweepLeases(ctx); err != nil || n != 0 {
		t.Fatalf("sweep within the startup grace = %d, %v", n, err)
	}
	if got := e.store.Run(runID(1)).Status; got != provisioncontract.RunRunning {
		t.Fatalf("run = %s", got)
	}
	wall = wall.Add(time.Minute)
	if n, err := e.house.SweepLeases(ctx); err != nil || n != 1 {
		t.Fatalf("sweep after the grace = %d, %v", n, err)
	}
}

func TestSweepStoreError(t *testing.T) {
	e := newEnv(t)
	e.store.SetErr(errors.New("db down"))
	if _, err := e.house.SweepLeases(ctx); err == nil {
		t.Fatal("sweep must surface a store failure")
	}
}

func TestPurge(t *testing.T) {
	e := newEnv(t)
	// 一条结束很久的运行，日志与事件远多于单批上限；一条刚结束的；一条还在跑的。
	old := e.claim(e.queue(1, provisioncontract.RunPlan))
	const chunks, events = 4500, 2500
	logs := make(map[int64]string, chunks)
	for i := int64(1); i <= chunks; i++ {
		logs[i] = "x"
	}
	e.store.UpdateRun(old.RunID, func(r *biztest.RunRow) {
		r.Logs, r.Events = logs, make([]provisioncontract.ProgressEvent, events)
	})
	if err := e.uc.Finish(ctx, e.runner, planFinish(old)); err != nil {
		t.Fatal(err)
	}
	e.store.UpdateStack(stackID, func(st *biztest.StackRow) { st.ActiveRunID = "" })
	e.store.AddPlan(biztest.PlanRow{PlanMaterial: biz.PlanMaterial{ID: planID, Status: provisioncontract.PlanApplied}, RunID: old.RunID}, nil)
	e.store.Advance(91 * 24 * time.Hour)

	recent := e.claim(e.queue(2, provisioncontract.RunCheck))
	e.report(recent, []provisioncontract.LogChunk{chunk(1, "keep")}, []provisioncontract.ProgressEvent{event(1)})
	e.finish(recent, provisioncontract.OutcomeOK)
	running := e.claim(e.queue(3, provisioncontract.RunCheck))
	e.report(running, []provisioncontract.LogChunk{chunk(1, "keep")}, nil)

	// 一轮就越过单批上限（不是只删最前面的一批）。
	n, err := e.house.Purge(ctx)
	if err != nil || n != chunks+events+1 {
		t.Fatalf("purge = %d, %v; want %d", n, err, chunks+events+1)
	}
	if run := e.store.Run(old.RunID); len(run.Logs) != 0 || len(run.Events) != 0 {
		t.Fatalf("old run keeps %d chunks, %d events", len(run.Logs), len(run.Events))
	}
	if e.store.PlanFile(old.RunID) != nil {
		t.Fatal("plan file of a finished plan not purged")
	}
	if run := e.store.Run(recent.RunID); len(run.Logs) != 1 || len(run.Events) != 1 {
		t.Fatal("logs within the retention were purged")
	}
	if run := e.store.Run(running.RunID); len(run.Logs) != 1 {
		t.Fatal("logs of a running run were purged")
	}
	if n, err := e.house.Purge(ctx); err != nil || n != 0 {
		t.Fatalf("second purge = %d, %v", n, err)
	}
}

func TestPurgeKeepsOpenPlanFilesAndHonoursZeroRetention(t *testing.T) {
	e := newEnv(t)
	e.house.WithOptions(biz.HousekeepOptions{LogRetention: 0}) // 0 = 永久保留日志
	task := e.claim(e.queue(1, provisioncontract.RunPlan))
	e.report(task, []provisioncontract.LogChunk{chunk(1, "keep")}, nil)
	if err := e.uc.Finish(ctx, e.runner, planFinish(task)); err != nil {
		t.Fatal(err)
	}
	e.store.AddPlan(biztest.PlanRow{PlanMaterial: biz.PlanMaterial{ID: planID, Status: provisioncontract.PlanApproved}, RunID: task.RunID}, nil)
	e.store.Advance(400 * 24 * time.Hour)
	if n, err := e.house.Purge(ctx); err != nil || n != 0 {
		t.Fatalf("purge = %d, %v", n, err)
	}
	if e.store.PlanFile(task.RunID) == nil || len(e.store.Run(task.RunID).Logs) != 1 {
		t.Fatal("an approved plan's file / logs under permanent retention were purged")
	}
}

func TestBlobRoundTripAndCorruption(t *testing.T) {
	c := biztest.NewCipher()
	raw := bytes.Repeat([]byte("state \x00\xff binary "), 5000)
	blob := biz.SealForTest(c, raw)
	if blob.Size != int64(len(raw)) || blob.SHA256 != sha(raw) || len(blob.Content) >= len(raw) {
		t.Fatalf("blob size %d sha %s stored %d bytes (must be compressed)", blob.Size, blob.SHA256, len(blob.Content))
	}
	got, err := biz.OpenForTest(c, blob, int64(len(raw)))
	if err != nil || !bytes.Equal(got, raw) {
		t.Fatalf("round trip: %v", err)
	}
	// 空内容也能往返。
	empty := biz.SealForTest(c, nil)
	if got, err := biz.OpenForTest(c, empty, 10); err != nil || len(got) != 0 {
		t.Fatalf("empty round trip: %q %v", got, err)
	}

	flipped := *blob
	flipped.Content = bytes.Clone(blob.Content)
	flipped.Content[len(flipped.Content)/2] ^= 1
	wrongSum := *blob
	wrongSum.SHA256 = sha([]byte("x"))
	plainSeal, _ := c.Seal("not gzip at all")
	for name, tc := range map[string]struct {
		b     *biz.Blob
		limit int64
	}{
		"bit flipped":     {&flipped, int64(len(raw))},
		"digest mismatch": {&wrongSum, int64(len(raw))},
		"over the limit":  {blob, int64(len(raw)) - 1},
		"not gzip":        {&biz.Blob{Content: plainSeal, SHA256: sha([]byte("not gzip at all"))}, 100},
		"not sealed":      {&biz.Blob{Content: []byte("plain bytes"), SHA256: sha([]byte("plain bytes"))}, 100},
		"empty content":   {&biz.Blob{SHA256: blob.SHA256}, 100},
	} {
		if got, err := biz.OpenForTest(c, tc.b, tc.limit); err == nil || got != nil {
			t.Errorf("%s: opened %d bytes, err %v", name, len(got), err)
		}
	}
}
