package workq

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// item 测试用的队列条目。
type item struct {
	id       string
	attempts int32
}

// memStore 内存队列：记录每条的终态与调用序列。
type memStore struct {
	mu       sync.Mutex
	items    []*item
	done     []string
	dropped  map[string]string
	retried  map[string][]time.Duration
	reasons  map[string]string
	released []string
	renewed  []string
	failDone map[string]error
	failDrop map[string]error
	retryErr error
	stolen   map[string]bool
}

func newStore(ids ...string) *memStore {
	s := &memStore{dropped: map[string]string{}, retried: map[string][]time.Duration{}, reasons: map[string]string{}, failDone: map[string]error{}, failDrop: map[string]error{}, stolen: map[string]bool{}}
	for _, id := range ids {
		s.items = append(s.items, &item{id: id, attempts: 1})
	}
	return s
}

func (s *memStore) Claim(context.Context, int, time.Duration) ([]*item, error) {
	return s.items, nil
}

func (s *memStore) Done(_ context.Context, it *item) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.failDone[it.id]; err != nil {
		return err
	}
	s.done = append(s.done, it.id)
	return nil
}

func (s *memStore) Drop(_ context.Context, it *item, reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.failDrop[it.id]; err != nil {
		return err
	}
	s.dropped[it.id] = reason
	return nil
}

func (s *memStore) Retry(_ context.Context, it *item, backoff time.Duration, reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.retryErr != nil {
		return s.retryErr
	}
	s.retried[it.id] = append(s.retried[it.id], backoff)
	s.reasons[it.id] = reason
	return nil
}

func (s *memStore) Renew(_ context.Context, it *item, _ time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.renewed = append(s.renewed, it.id)
	return !s.stolen[it.id], nil
}

// releasingStore 实现 Releaser。
type releasingStore struct{ *memStore }

func (s releasingStore) Release(_ context.Context, it *item) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.released = append(s.released, it.id)
	return nil
}

func policy(name string) Policy[*item] {
	return Policy[*item]{
		Name: name, Batch: 10, Lease: time.Minute,
		Attempts:    func(it *item) int32 { return it.attempts },
		MaxAttempts: func(*item) int32 { return 3 },
		Backoff:     func(attempts int32) time.Duration { return time.Duration(attempts) * time.Second },
		Logger:      slog.New(slog.DiscardHandler),
		Attrs:       func(it *item) []any { return []any{"id", it.id} },
	}
}

var errBoom = errors.New("boom")

func TestRunner_SuccessDropRetryAndPermanent(t *testing.T) {
	t.Parallel()
	s := newStore("ok", "transient", "permanent", "exhausted", "settled")
	s.items[3].attempts = 3
	r := MustNew(s, func(_ context.Context, it *item) (Finisher, error) {
		switch it.id {
		case "transient", "exhausted":
			return nil, errBoom
		case "permanent":
			return nil, Permanent("object %s is gone", it.id)
		case "settled":
			return nil, ErrSettled
		}
		return nil, nil
	}, policy("t"))
	n, err := r.Run(context.Background())
	if err != nil || n != 5 {
		t.Fatalf("Run() = %d, %v; want 5 settled and no error", n, err)
	}
	if !slices.Equal(s.done, []string{"ok"}) {
		t.Errorf("done = %v", s.done)
	}
	if !slices.Equal(s.retried["transient"], []time.Duration{time.Second}) || s.reasons["transient"] != "boom" {
		t.Errorf("transient: retried %v reason %q", s.retried["transient"], s.reasons["transient"])
	}
	if s.dropped["permanent"] != "object permanent is gone" {
		t.Errorf("permanent dropped with %q", s.dropped["permanent"])
	}
	if s.dropped["exhausted"] != "boom" || len(s.retried["exhausted"]) != 0 {
		t.Errorf("exhausted must be dropped, got dropped=%q retried=%v", s.dropped["exhausted"], s.retried["exhausted"])
	}
	if _, ok := s.dropped["settled"]; ok || slices.Contains(s.done, "settled") {
		t.Error("a settled item must not be recorded again")
	}
}

func TestRunner_OverClaimedIsDroppedWithoutExecuting(t *testing.T) {
	t.Parallel()
	s := newStore("a")
	s.items[0].attempts = 4
	executed := false
	r := MustNew(s, func(context.Context, *item) (Finisher, error) { executed = true; return nil, nil }, policy("t"))
	if _, err := r.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if executed || s.dropped["a"] != DefaultOverClaimedReason {
		t.Fatalf("executed = %v, dropped = %q", executed, s.dropped["a"])
	}
}

func TestRunner_CustomFinisherAndFenceLost(t *testing.T) {
	t.Parallel()
	s := newStore("a", "b")
	var custom []string
	r := MustNew(s, func(_ context.Context, it *item) (Finisher, error) {
		if it.id == "a" {
			return func(context.Context) error { custom = append(custom, it.id); return nil }, nil
		}
		return func(context.Context) error { return ErrFenceLost }, nil
	}, policy("t"))
	n, err := r.Run(context.Background())
	if err != nil || n != 2 || !slices.Equal(custom, []string{"a"}) || len(s.done) != 0 {
		t.Fatalf("Run() = %d, %v, custom %v, done %v", n, err, custom, s.done)
	}
	if len(s.retried) != 0 || len(s.dropped) != 0 {
		t.Fatal("a lost fence is settled, not a failure")
	}
}

// 落账失败：外部效果已经发生，按一次暂时性失败处理（退避后重做），同批后面的照常处理。
func TestRunner_RecordFailureIsRetriedWithBackoff(t *testing.T) {
	t.Parallel()
	s := newStore("a", "b")
	s.failDone["a"] = errBoom
	r := MustNew(s, func(context.Context, *item) (Finisher, error) { return nil, nil }, policy("t"))
	n, err := r.Run(context.Background())
	if err != nil || n != 2 {
		t.Fatalf("Run() = %d, %v", n, err)
	}
	if !slices.Equal(s.retried["a"], []time.Duration{time.Second}) || !slices.Equal(s.done, []string{"b"}) {
		t.Fatalf("retried %v, done %v", s.retried, s.done)
	}
}

// 落账彻底失败（Retry 也失败 = 数据库不可用）：这一批停下，剩下的放回，错误返回给循环。
func TestRunner_DatabaseDownStopsBatchAndReleasesTheRest(t *testing.T) {
	t.Parallel()
	s := newStore("a", "b", "c")
	s.failDone["b"] = errBoom
	s.retryErr = errBoom
	r := MustNew(s, func(context.Context, *item) (Finisher, error) { return nil, nil }, policy("t"))
	n, err := r.Run(context.Background())
	if !errors.Is(err, errBoom) || n != 1 || !slices.Equal(s.done, []string{"a"}) {
		t.Fatalf("Run() = %d, %v, done %v", n, err, s.done)
	}
	// 放回走 Retry(0)，这里 Retry 也坏了：只能记日志等租约到期（不 panic、不丢）。
}

func TestRunner_ShutdownReleasesInFlightAndRemaining(t *testing.T) {
	t.Parallel()
	s := newStore("a", "b", "c")
	rs := releasingStore{s}
	ctx, cancel := context.WithCancel(context.Background())
	r := MustNew[*item](rs, func(ctx context.Context, it *item) (Finisher, error) {
		if it.id == "b" {
			cancel()
			return nil, ctx.Err()
		}
		return nil, nil
	}, policy("t"))
	n, err := r.Run(ctx)
	if !errors.Is(err, context.Canceled) || n != 1 {
		t.Fatalf("Run() = %d, %v", n, err)
	}
	if !slices.Equal(s.done, []string{"a"}) || !slices.Equal(s.released, []string{"b", "c"}) || len(s.retried) != 0 {
		t.Fatalf("done %v released %v retried %v; the interrupted item and the rest go back without a failure", s.done, s.released, s.retried)
	}
}

func TestRunner_RenewBeforeEachAndLostLeaseSkips(t *testing.T) {
	t.Parallel()
	s := newStore("a", "b", "c")
	s.stolen["b"] = true
	p := policy("t")
	p.Renew = true
	r := MustNew(s, func(context.Context, *item) (Finisher, error) { return nil, nil }, p)
	n, err := r.Run(context.Background())
	if err != nil || n != 2 {
		t.Fatalf("Run() = %d, %v", n, err)
	}
	if !slices.Equal(s.renewed, []string{"b", "c"}) || !slices.Equal(s.done, []string{"a", "c"}) {
		t.Fatalf("renewed %v done %v; the first is fresh, the stolen one is skipped", s.renewed, s.done)
	}
}

func TestRunner_ParallelHandlesAllAndRecoversPanics(t *testing.T) {
	t.Parallel()
	s := newStore("a", "b", "c", "d")
	p := policy("t")
	p.Concurrency = 2
	var inflight, peak int
	var mu sync.Mutex
	r := MustNew(s, func(_ context.Context, it *item) (Finisher, error) {
		mu.Lock()
		inflight++
		peak = max(peak, inflight)
		mu.Unlock()
		defer func() { mu.Lock(); inflight--; mu.Unlock() }()
		time.Sleep(5 * time.Millisecond)
		if it.id == "c" {
			panic("bad row")
		}
		return nil, nil
	}, p)
	n, err := r.Run(context.Background())
	if err != nil || n != 4 || peak > 2 {
		t.Fatalf("Run() = %d, %v, peak %d", n, err, peak)
	}
	slices.Sort(s.done)
	if !slices.Equal(s.done, []string{"a", "b", "d"}) || len(s.retried["c"]) != 1 {
		t.Fatalf("done %v retried %v; the panicking row is retried, the others complete", s.done, s.retried)
	}
}

func TestNew_Validates(t *testing.T) {
	t.Parallel()
	s := newStore()
	h := func(context.Context, *item) (Finisher, error) { return nil, nil }
	if _, err := New(s, h, Policy[*item]{}); err == nil {
		t.Fatal("Attempts/MaxAttempts are required")
	}
	p := policy("t")
	p.Renew = true
	if _, err := New[*item](noRenew{s}, h, p); err == nil {
		t.Fatal("Renew without a Renewer must be rejected")
	}
}

// noRenew 只实现 Store 的四个方法（不嵌入，免得把 Renew 一起带进来）。
type noRenew struct{ s *memStore }

func (n noRenew) Claim(ctx context.Context, limit int, lease time.Duration) ([]*item, error) {
	return n.s.Claim(ctx, limit, lease)
}

func (n noRenew) Done(ctx context.Context, it *item) error { return n.s.Done(ctx, it) }

func (n noRenew) Drop(ctx context.Context, it *item, reason string) error {
	return n.s.Drop(ctx, it, reason)
}

func (n noRenew) Retry(ctx context.Context, it *item, b time.Duration, reason string) error {
	return n.s.Retry(ctx, it, b, reason)
}

func TestBackoffAndTruncate(t *testing.T) {
	t.Parallel()
	if d := Backoff(1, time.Second, time.Minute); d != time.Second {
		t.Fatal(d)
	}
	if d := Backoff(3, time.Second, time.Minute); d != 4*time.Second {
		t.Fatal(d)
	}
	if d := Backoff(30, time.Second, time.Minute); d != time.Minute {
		t.Fatal(d)
	}
	if got := Truncate("héllo", 2); got != "h" {
		t.Fatalf("Truncate = %q, must not split a rune", got)
	}
}

// ---- Drain ----

type row struct{ id string }

func TestDrain_RecordsFailuresSkipsThemAndStopsOnStreak(t *testing.T) {
	t.Parallel()
	queue := []string{"r1", "bad1", "bad2", "r2"}
	within := func(_ context.Context, fn func(tx int) error) error { return fn(0) }
	var failed []string
	h := RowHandler[row, int]{
		Claim: func(_ context.Context, _ int, exclude []string) (*row, error) {
			for _, id := range queue {
				if !slices.Contains(exclude, id) {
					return &row{id: id}, nil
				}
			}
			return nil, nil
		},
		ID: func(r *row) string { return r.id },
		Process: func(_ context.Context, _ int, r *row) error {
			if strings.HasPrefix(r.id, "bad") {
				return errBoom
			}
			queue = slices.DeleteFunc(queue, func(id string) bool { return id == r.id })
			return nil
		},
		Fail: func(_ context.Context, r *row, cause error) error { failed = append(failed, r.id); return nil },
	}
	n, err := Drain(context.Background(), within, DrainOptions{Name: "t", Batch: 10, MaxConsecutiveFailures: 3}, h)
	if err != nil || n != 2 || !slices.Equal(failed, []string{"bad1", "bad2"}) {
		t.Fatalf("Drain() = %d, %v, failed %v", n, err, failed)
	}
	// 连续失败达到上限：收手并报错。
	queue = []string{"bad1", "bad2", "bad3", "r1"}
	failed = nil
	n, err = Drain(context.Background(), within, DrainOptions{Name: "t", Batch: 10, MaxConsecutiveFailures: 2}, h)
	if err == nil || n != 0 || len(failed) != 2 {
		t.Fatalf("Drain() = %d, %v, failed %v; want a streak error after two failures", n, err, failed)
	}
	// 没有 Fail：首次失败即停止并返回该错误。
	h.Fail = nil
	queue = []string{"r1", "bad1", "r2"}
	n, err = Drain(context.Background(), within, DrainOptions{Name: "t", Batch: 10}, h)
	if !errors.Is(err, errBoom) || n != 1 {
		t.Fatalf("Drain() = %d, %v", n, err)
	}
}

func TestRecordFailure(t *testing.T) {
	t.Parallel()
	err := RecordFailure(context.Background(), slog.New(slog.DiscardHandler), "t", []any{"id", 1}, errBoom,
		func(_ context.Context, reason string) (bool, error) {
			if reason != "boom" {
				t.Fatalf("reason = %q", reason)
			}
			return true, nil
		})
	if err != nil {
		t.Fatal(err)
	}
	err = RecordFailure(context.Background(), nil, "t", nil, errBoom, func(context.Context, string) (bool, error) { return false, errors.New("db") })
	if err == nil || !errors.Is(err, errBoom) {
		t.Fatalf("a failed record must surface both errors, got %v", err)
	}
}

// ---- Rotation ----

func TestRotation_ContinuesThenWraps(t *testing.T) {
	t.Parallel()
	all := []string{"1", "2", "3", "4", "5"}
	read := func(_ context.Context, after string, limit int) ([]string, error) {
		var out []string
		for _, id := range all {
			if id > after && len(out) < limit {
				out = append(out, id)
			}
		}
		return out, nil
	}
	r := NewRotation(func(s string) string { return s })
	for i, want := range [][]string{{"1", "2"}, {"3", "4"}, {"5"}, {"1", "2"}} {
		got, err := r.Read(context.Background(), 2, read)
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("round %d = %v, %v; want %v", i, got, err, want)
		}
	}
	if _, err := r.Read(context.Background(), 2, func(context.Context, string, int) ([]string, error) { return nil, errBoom }); err == nil {
		t.Fatal("read errors propagate")
	}
	if r.Position() != "2" {
		t.Fatalf("position after a failed read = %q, want unchanged", r.Position())
	}
}

// ---- Walk ----

func TestWalk_AdvancesOnlyPastSuccessesAndReportsBacklog(t *testing.T) {
	t.Parallel()
	read := func(_ context.Context, after int64, limit int) ([]int64, error) {
		var out []int64
		for k := after + 1; k <= 10 && len(out) < limit; k++ {
			out = append(out, k)
		}
		return out, nil
	}
	w := Walk[int64, int64]{
		Read: read, Key: func(k int64) int64 { return k }, Less: func(a, b int64) bool { return a < b },
		Batch: 3, MaxPages: 2,
		Handle: func(_ context.Context, k int64) error {
			if k == 5 {
				return errBoom
			}
			return nil
		},
	}
	// 失败即停：水位线停在 5 之前。
	got, err := w.Run(context.Background(), 0)
	if err != nil || got.Mark != 4 || !errors.Is(got.Failed, errBoom) || got.Processed != 4 || got.Backlog {
		t.Fatalf("stop mode: %+v, %v", got, err)
	}
	// 继续模式：后面的照常处理，但水位线仍停在 5 之前；读满两页报告积压。
	w.ContinueAfterFailure = true
	got, err = w.Run(context.Background(), 0)
	if err != nil || got.Mark != 4 || got.Processed != 5 || !got.Backlog {
		t.Fatalf("continue mode: %+v, %v", got, err)
	}
	// 没有失败：水位线是最后一条；读到头不报积压。
	got, err = w.Run(context.Background(), 5)
	if err != nil || got.Mark != 10 || got.Failed != nil || got.Backlog || got.Processed != 5 {
		t.Fatalf("clean run: %+v, %v", got, err)
	}
	// 没有条目：水位线不动。
	got, err = w.Run(context.Background(), 10)
	if err != nil || got.Mark != 10 || got.Processed != 0 {
		t.Fatalf("empty run: %+v, %v", got, err)
	}
}
