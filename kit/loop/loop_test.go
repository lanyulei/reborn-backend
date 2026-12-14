package loop

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func testLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

type countRec struct{ runs, items atomic.Int64 }

func (r *countRec) Record(_ context.Context, _ string, items int, _ error) {
	r.runs.Add(1)
	r.items.Add(int64(items))
}

func TestLoop_BusyIdleAndStop(t *testing.T) {
	t.Parallel()
	var calls atomic.Int64
	rec := &countRec{}
	l := New("t", time.Hour, testLogger(), rec, func(context.Context) (int, error) {
		n := calls.Add(1)
		if n <= 3 {
			return 1, nil // 忙：立即下一轮
		}
		return 0, nil // 闲：等待 1h → Stop 必须能打断
	})
	done := make(chan error, 1)
	go func() { done <- l.Start(context.Background()) }()
	deadline := time.Now().Add(5 * time.Second)
	for calls.Load() < 4 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := l.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 4 || rec.runs.Load() != 4 || rec.items.Load() != 3 {
		t.Fatalf("calls=%d runs=%d items=%d", calls.Load(), rec.runs.Load(), rec.items.Load())
	}
	if err := l.Stop(ctx); err != nil {
		t.Fatal("second Stop must be no-op")
	}
}

func TestLoop_ErrorBackoff(t *testing.T) {
	t.Parallel()
	var calls atomic.Int64
	l := New("t", 10*time.Millisecond, testLogger(), nil, func(context.Context) (int, error) {
		calls.Add(1)
		return 0, errors.New("boom")
	})
	go func() { _ = l.Start(context.Background()) }()
	time.Sleep(150 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = l.Stop(ctx)
	// 退避：10ms → 20 → 40 → 80 → 160：150ms 内最多 4~5 次，而非 15 次。
	if n := calls.Load(); n < 2 || n > 6 {
		t.Fatalf("expected backoff, got %d calls", n)
	}
}

type fakeLocker struct {
	held     bool
	released int
	fail     bool
}

func (f *fakeLocker) TryLock(context.Context, string) (func(), bool, error) {
	if f.fail {
		return nil, false, errors.New("db down")
	}
	if f.held {
		return nil, false, nil
	}
	f.held = true
	return func() { f.held = false; f.released++ }, true, nil
}

func TestLeader(t *testing.T) {
	t.Parallel()
	lk := &fakeLocker{held: true}
	ld := NewLeader("k", lk, testLogger())
	ran := 0
	fn := func(context.Context) (int, error) { ran++; return 1, nil }
	if n, err := ld.Run(context.Background(), fn); n != 0 || err != nil || ran != 0 {
		t.Fatal("must not run while someone else holds the lock")
	}
	lk.held = false
	if n, err := ld.Run(context.Background(), fn); n != 1 || err != nil || !lk.held {
		t.Fatalf("leader must run after acquiring: n=%d err=%v", n, err)
	}
	if _, err := ld.Run(context.Background(), func(context.Context) (int, error) { return 0, errors.New("x") }); err == nil || lk.held || lk.released != 1 {
		t.Fatal("error must release the lock")
	}
	lk.fail = true
	if _, err := ld.Run(context.Background(), fn); err == nil {
		t.Fatal("lock error must propagate")
	}
	ld.Release()
}

// probeLocker 模拟 dbx.TryAdvisoryLock：获取成功后经 ctx 探针槽位登记连接探活。
type probeLocker struct {
	fakeLocker
	connErr error
	// takenOver 模拟连接断开后锁已被其它实例接任：本实例重新竞争失败。
	takenOver bool
}

func (p *probeLocker) TryLock(ctx context.Context, key string) (func(), bool, error) {
	if p.takenOver {
		return nil, false, nil
	}
	release, ok, err := p.fakeLocker.TryLock(ctx, key)
	if ok {
		if probe := LockProbeFromContext(ctx); probe != nil {
			probe.Check = func(context.Context) error { return p.connErr }
		}
	}
	return release, ok, err
}

// 持锁连接断开：下一轮探活失败即放弃领导权并重新竞争，而非继续以主身份执行。
func TestLeader_DropsLeadershipWhenLockConnLost(t *testing.T) {
	t.Parallel()
	lk := &probeLocker{}
	ld := NewLeader("k", lk, testLogger())
	ran := 0
	fn := func(context.Context) (int, error) { ran++; return 1, nil }
	for i := range 2 {
		if _, err := ld.Run(context.Background(), fn); err != nil || ran != i+1 || lk.released != 0 {
			t.Fatalf("healthy conn must keep leadership: err=%v ran=%d released=%d", err, ran, lk.released)
		}
	}
	// 连接断开且锁已被他人接任：释放旧持有，本轮不得执行 fn。
	lk.connErr, lk.takenOver = errors.New("conn closed"), true
	if n, err := ld.Run(context.Background(), fn); n != 0 || err != nil || ran != 2 || lk.released != 1 {
		t.Fatalf("lost conn must drop leadership: n=%d err=%v ran=%d released=%d", n, err, ran, lk.released)
	}
	// 他人释放后重新竞争成功，恢复执行。
	lk.connErr, lk.takenOver = nil, false
	if n, err := ld.Run(context.Background(), fn); n != 1 || err != nil || ran != 3 {
		t.Fatalf("leader must re-acquire: n=%d err=%v ran=%d", n, err, ran)
	}
}

// 迭代里的 panic 被兜住并当作一次失败：循环继续跑，不会带着进程退出。
func TestLoop_RecoversFromPanic(t *testing.T) {
	var calls atomic.Int32
	done := make(chan struct{})
	l := New("panicky", time.Millisecond, slog.New(slog.NewTextHandler(io.Discard, nil)), nil, func(context.Context) (int, error) {
		switch calls.Add(1) {
		case 1:
			panic("boom")
		case 2:
			var m map[string]int
			m["x"] = 1 //nolint:staticcheck // 故意触发运行时 panic（nil map 写入），验证循环兜得住。
		case 3:
			close(done)
		}
		return 0, nil
	})
	go func() { _ = l.Start(context.Background()) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("the loop did not keep running after a panic (calls = %d)", calls.Load())
	}
	if err := l.Stop(context.Background()); err != nil {
		t.Fatalf("Stop() error = %v", err)
	}
}

// Stop 关闭准入后，在途迭代须在未被取消的 ctx 上跑完（notify/AGENTS.md 13.7「处理完在途 → 退出」），且不再开始新迭代。
func TestLoop_StopDrainsInFlight(t *testing.T) {
	t.Parallel()
	var runs atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	var seenCancelled atomic.Bool
	l := New("t", time.Hour, testLogger(), nil, func(ctx context.Context) (int, error) {
		if runs.Add(1) == 1 {
			close(started)
			<-release
			seenCancelled.Store(ctx.Err() != nil)
		}
		return 1, nil // 忙：若准入未关闭会立刻进入下一轮
	})
	done := make(chan error, 1)
	go func() { done <- l.Start(context.Background()) }()
	<-started
	stopped := make(chan struct{})
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = l.Stop(ctx)
		close(stopped)
	}()
	select {
	case <-stopped:
		t.Fatal("Stop must wait for the in-flight iteration")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("Stop did not return after iteration finished")
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if seenCancelled.Load() {
		t.Fatal("in-flight iteration must not observe cancellation during drain")
	}
	if n := runs.Load(); n != 1 {
		t.Fatalf("no new iteration may start after Stop, runs = %d", n)
	}
}

// 停机时限用尽才硬中止在途迭代：在途迭代这时才看到 ctx 取消。
func TestLoop_StopTimeoutAborts(t *testing.T) {
	t.Parallel()
	aborted := make(chan struct{})
	started := make(chan struct{})
	l := New("t", time.Hour, testLogger(), nil, func(ctx context.Context) (int, error) {
		close(started)
		<-ctx.Done()
		close(aborted)
		return 0, ctx.Err()
	})
	go func() { _ = l.Start(context.Background()) }()
	<-started
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := l.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-aborted:
	case <-time.After(time.Second):
		t.Fatal("iteration must be aborted after stop timeout")
	}
}

// 在途迭代 panic 时 Stop 照样能干净退出（兜底与两段式停机并存）。
func TestLoop_StopAfterPanicInFlight(t *testing.T) {
	t.Parallel()
	started := make(chan struct{})
	var once sync.Once
	l := New("t", time.Hour, testLogger(), nil, func(context.Context) (int, error) {
		once.Do(func() { close(started) })
		panic("boom")
	})
	done := make(chan error, 1)
	go func() { done <- l.Start(context.Background()) }()
	<-started
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := l.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Start did not return after Stop")
	}
}

// Stop 先于 Start 到达（kratos 里别的 Server 的 Start 立即失败、ctx 取消触发并发 Stop）：Start 必须立即返回，
// 而不是建好 ctx 永远轮询让 app.Run 卡死。
func TestLoop_StartAfterStopReturnsImmediately(t *testing.T) {
	t.Parallel()
	var runs atomic.Int32
	l := New("t", time.Millisecond, testLogger(), nil, func(context.Context) (int, error) {
		runs.Add(1)
		return 1, nil
	})
	if err := l.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- l.Start(context.Background()) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Start must return immediately when Stop already arrived")
	}
	if runs.Load() != 0 {
		t.Fatalf("no iteration may run after Stop, runs = %d", runs.Load())
	}
	if err := l.Stop(context.Background()); err != nil {
		t.Fatal("Stop after an early-returned Start must still be a no-op")
	}
}
