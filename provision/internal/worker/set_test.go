package worker

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"
	"github.com/lanyulei/reborn/backend/provision/internal/biztest"
	"github.com/lanyulei/reborn/backend/provision/internal/conf"

	"google.golang.org/protobuf/types/known/durationpb"
)

// stubLocker 恒可获取的锁。
type stubLocker struct {
	mu    sync.Mutex
	locks int
	// keys 各锁键被获取的次数。
	keys map[string]int
}

func (l *stubLocker) TryLock(_ context.Context, key string) (func(), bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.locks++
	if l.keys == nil {
		l.keys = map[string]int{}
	}
	l.keys[key]++
	return func() {}, true, nil
}

// recorder 记录各循环的迭代结果（并发安全：循环 goroutine 写、测试 goroutine 读）。
type recorder struct {
	mu    sync.Mutex
	items map[string]int
	runs  map[string]int
}

func (r *recorder) Record(_ context.Context, name string, items int, _ error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.items[name] += items
	r.runs[name]++
}

func (r *recorder) get(name string) (items, runs int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.items[name], r.runs[name]
}

const (
	runnerID  = "018f0000-0000-7000-8000-0000000000aa"
	accountID = "018f0000-0000-7000-8000-0000000000c1"
	stackID   = "018f0000-0000-7000-8000-0000000000d1"
	tplVerID  = "018f0000-0000-7000-8000-0000000000e1"
	revID     = "018f0000-0000-7000-8000-0000000000f1"
	runA      = "018f0000-0000-7000-8000-000000000001"
)

func TestNewSet(t *testing.T) {
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store, obs, cipher := biztest.NewStore(), biztest.NewObserver(), biztest.NewCipher()
	uc := biz.NewRunnerUsecase(biz.RunnerDeps{Runners: store, Queue: store, Progress: store, Cipher: cipher, Obs: obs, Logger: logger})
	states := biz.NewStateUsecase(store, store, store, cipher, obs, logger)
	house := biz.NewHousekeepUsecase(store, store, obs, logger)
	locker, rec := &stubLocker{}, &recorder{items: map[string]int{}, runs: map[string]int{}}
	audits := biztest.NewAuditStore()

	// 一条执行中的运行，带一块日志。
	seal := func(s string) []byte {
		out, err := cipher.Seal(s)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	runner := &biz.Runner{ID: runnerID, Enabled: true, Contract: provisioncontract.ContractVersion}
	store.AddRunner(biztest.RunnerRow{Runner: *runner})
	store.AddAccount(biztest.AccountRow{ID: accountID, Account: biz.Account{MaxConcurrency: 1, ReadEnv: seal(`{}`), WriteEnv: seal(`{}`)}})
	files := map[string]string{"main.tf": ""}
	store.AddTemplate(tplVerID, biz.TemplateVersion{Files: []byte(`{"main.tf":""}`), FilesSHA256: provisioncontract.FilesDigest(files), Providers: []byte(`[]`)})
	store.AddRevision(revID, biz.Revision{TemplateVersionID: tplVerID, Variables: []byte(`{}`), Refs: []byte(`[]`)})
	store.AddStack(biztest.StackRow{ID: stackID, ActiveRunID: runA})
	store.AddRun(biztest.RunRow{QueuedRun: biz.QueuedRun{ID: runA, StackID: stackID, AccountID: accountID, RevisionID: revID, Kind: provisioncontract.RunSync, TimeoutS: 600}})

	// 周期与租约取配置值；保留期 1h。
	set := NewSet(&conf.Engine{
		Lease: durationpb.New(20 * time.Second), StopGrace: durationpb.New(time.Minute),
		SweepInterval: durationpb.New(10 * time.Millisecond), AdoptInterval: durationpb.New(10 * time.Millisecond),
		PurgeInterval: durationpb.New(10 * time.Millisecond), LogRetention: durationpb.New(time.Hour),
	}, Usecases{
		Runners: uc, States: states, Restores: biz.NewRestoreUsecase(store, cipher, obs, logger), Housekeep: house,
		Audit: biz.NewAuditUsecase(audits, audits, audits, cipher, logger),
	}, locker, rec, logger)
	if len(set.Engine) != 6 || set.Engine[0].Name() != "lease-sweep" || set.Engine[1].Name() != "pending-adopt" ||
		set.Engine[2].Name() != "state-restore" || set.Engine[3].Name() != "purge" ||
		set.Engine[4].Name() != "audit-pull" || set.Engine[5].Name() != "audit-purge" {
		t.Fatalf("loops: %+v", set.Engine)
	}
	if uc.Lease() != 20*time.Second {
		t.Fatalf("lease = %v, want the configured 20s", uc.Lease())
	}

	task, err := uc.Claim(ctx, runner)
	if err != nil || task == nil || task.LeaseSeconds != 20 || task.DeadlineSeconds != 600 {
		t.Fatalf("claim: %+v %v", task, err)
	}
	if got := store.Run(runA).Deadline; !got.Equal(store.Now().Add(11 * time.Minute)) {
		t.Fatalf("deadline = %v, want start + timeout + configured stop grace", got)
	}
	if _, err := uc.Report(ctx, runner, &provisioncontract.ReportRequest{
		RunID: runA, LeaseToken: task.LeaseToken, Chunks: []provisioncontract.LogChunk{{Seq: 1, Content: "x"}},
	}); err != nil {
		t.Fatal(err)
	}
	// 节点失联后传回的状态，已被人批准采纳。
	raw := []byte(`{"version":4,"serial":1,"lineage":"5f0c2b1e-4c1f-0f5e-9a55-0f8a3b9f6a11","resources":[]}`)
	if err := states.SavePending(ctx, runner, biz.StateRef{RunID: runA, LeaseToken: task.LeaseToken}, raw); err != nil {
		t.Fatal(err)
	}
	store.SetPendingStatus(store.PendingRows()[0].ID, provisioncontract.PendingStateApproved)
	store.Advance(2 * time.Hour)

	// NewSet 给租约清扫设了启动宽限（一个租约）：刚启动时即便有过期的租约也不清扫。
	if n, err := house.SweepLeases(ctx); err != nil || n != 0 {
		t.Fatalf("sweep right after start = %d, %v; want the startup grace to hold it back", n, err)
	}
	// 宽限期已过（这里直接去掉宽限，其余参数同 NewSet 所设）。
	house.WithOptions(biz.HousekeepOptions{LogRetention: time.Hour})

	run := func(name string, done func() bool) {
		t.Helper()
		for _, l := range set.Engine {
			if l.Name() != name {
				continue
			}
			errc := make(chan error, 1)
			go func() { errc <- l.Start(ctx) }()
			deadline := time.Now().Add(10 * time.Second)
			for !done() && time.Now().Before(deadline) {
				time.Sleep(5 * time.Millisecond)
			}
			if err := l.Stop(ctx); err != nil {
				t.Fatal(err)
			}
			if err := <-errc; err != nil {
				t.Fatal(err)
			}
			if !done() {
				t.Fatalf("loop %s made no progress", name)
			}
			return
		}
		t.Fatalf("no loop %s", name)
	}
	items := func(name string) func() bool {
		return func() bool { n, _ := rec.get(name); return n > 0 }
	}

	// 采纳循环：栈还被失联的运行占着，推迟。
	if n, err := states.AdoptApproved(ctx); err != nil || n != 0 || store.Stack(stackID).StateSerial != 0 {
		t.Fatalf("adoption must wait until the stack is idle: %d %v", n, err)
	}
	run("lease-sweep", items("lease-sweep"))
	if got := store.Run(runA); got.Status != provisioncontract.RunUnknown || got.Error != biz.LeaseExpiredReason {
		t.Fatalf("sweeper loop did not expire the lease: %s %q", got.Status, got.Error)
	}
	store.UpdateStack(stackID, func(st *biztest.StackRow) { st.ActiveRunID = "" }) // core 落账
	run("pending-adopt", items("pending-adopt"))
	if st := store.Stack(stackID); st.StateSerial != 1 {
		t.Fatalf("adoption loop wrote serial %d", st.StateSerial)
	}
	store.Advance(2 * time.Hour)
	run("purge", items("purge"))
	if got := store.Run(runA); len(got.Logs) != 0 {
		t.Fatalf("purge loop left %d chunks", len(got.Logs))
	}
	// 只有保留期清理经选主锁执行。
	locker.mu.Lock()
	locks := locker.locks
	locker.mu.Unlock()
	if locks == 0 {
		t.Fatal("purge must run under the leader lock")
	}
	// 审计事件的过期清理有自己的选主锁：loop.Leader 非并发安全，不与保留期清理共用。
	run("audit-purge", func() bool { _, runs := rec.get("audit-purge"); return runs > 0 })
	locker.mu.Lock()
	purgeLocks, auditPurgeLocks := locker.keys[lockPurge], locker.keys[lockAuditPurge]
	locker.mu.Unlock()
	if purgeLocks == 0 || auditPurgeLocks == 0 {
		t.Fatalf("purge and audit-purge must each take their own leader lock: %d / %d", purgeLocks, auditPurgeLocks)
	}
	if _, sweeps := rec.get("lease-sweep"); sweeps == 0 {
		t.Fatal("sweep loop not recorded")
	}
}

func TestNewSetDefaults(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store, obs, cipher := biztest.NewStore(), biztest.NewObserver(), biztest.NewCipher()
	uc := biz.NewRunnerUsecase(biz.RunnerDeps{Runners: store, Queue: store, Progress: store, Cipher: cipher, Obs: obs, Logger: logger})
	audits := biztest.NewAuditStore()
	set := NewSet(nil, Usecases{
		Runners: uc, States: biz.NewStateUsecase(store, store, store, cipher, obs, logger),
		Restores: biz.NewRestoreUsecase(store, cipher, obs, logger), Housekeep: biz.NewHousekeepUsecase(store, store, obs, logger),
		Audit: biz.NewAuditUsecase(audits, audits, audits, cipher, logger),
	}, nil, nil, logger)
	if len(set.Engine) != 6 || uc.Lease() != biz.DefaultLease {
		t.Fatalf("defaults: %d loops, lease %v", len(set.Engine), uc.Lease())
	}
}
