package breaker

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"
)

// rateConfig 通知管道的参数：1 分钟滑窗、≥10 样本、失败率 >50% → 打开 60s。
func rateConfig(now *time.Time) Config {
	return Config{Window: time.Minute, MinSamples: 10, FailureRate: 0.5, OpenFor: 60 * time.Second, Now: func() time.Time { return *now }}
}

// consecutiveConfig 监控引擎的参数：连续 3 次失败 → 打开 30s。
func consecutiveConfig(now *time.Time) Config {
	return Config{ConsecutiveFailures: 3, OpenFor: 30 * time.Second, Now: func() time.Time { return *now }}
}

// 比例判定（原 notify biz.Breaker 的用例）：样本不足不开；10 样本全失败打开；半开只放一个探测；探测失败再开；
// 探测成功关闭；窗口滑动后旧失败不计。
func TestBreakerRateWindow(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_800_000_000, 0)
	b := New(rateConfig(&now))
	const ch = "c1"
	for range 9 {
		b.Report(ch, false)
	}
	if !b.Allow(ch) {
		t.Fatal("below min samples must stay closed")
	}
	if opened := b.Report(ch, false); !opened { // 10 样本，100% 失败 → 打开
		t.Fatal("tenth failure must open the breaker")
	}
	if b.Allow(ch) || !b.Open(ch) || b.OpenUntil(ch) != now.Add(60*time.Second) {
		t.Fatal("breaker should be open for 60s")
	}
	if keys := b.OpenKeys(); len(keys) != 1 || keys[ch] != now.Add(60*time.Second) {
		t.Fatalf("OpenKeys = %v", keys)
	}
	now = now.Add(61 * time.Second)
	if !b.Allow(ch) {
		t.Fatal("half-open must allow one probe")
	}
	if b.Allow(ch) {
		t.Fatal("half-open must allow only one probe")
	}
	if s := b.Snapshot(ch); s.State != HalfOpen || s.ProbeDeadline != now.Add(60*time.Second) {
		t.Fatalf("Snapshot = %+v", s)
	}
	if b.Open(ch) || !b.OpenUntil(ch).IsZero() || len(b.OpenKeys()) != 0 {
		t.Fatal("an expired breaker is not reported as open")
	}
	b.ReportProbe(ch, false) // 探测失败 → 再开 60s（不是「刚打开」：ReportProbe 不报 opened）
	if b.Allow(ch) {
		t.Fatal("failed probe must reopen")
	}
	now = now.Add(61 * time.Second)
	if !b.Allow(ch) {
		t.Fatal("second probe expected")
	}
	b.ReportProbe(ch, true) // 探测成功 → 关闭
	if !b.Allow(ch) || b.Open(ch) || b.Len() != 0 {
		t.Fatal("successful probe must close the breaker and drop its state")
	}
	// 窗口滑动：旧失败样本过期后不触发。
	for range 6 {
		b.Report(ch, false)
	}
	now = now.Add(2 * time.Minute)
	for range 10 {
		b.Report(ch, true)
	}
	if !b.Allow(ch) {
		t.Fatal("old failures outside window must not count")
	}
	// 打开期间迟到的成功只记样本，不关闭（比例判定没有「一次成功即恢复」）。
	now = now.Add(2 * time.Minute) // 上面的 10 个成功样本滑出窗口
	for range 10 {
		b.Report(ch, false)
	}
	if !b.Open(ch) {
		t.Fatal("precondition: open")
	}
	b.Report(ch, true)
	if !b.Open(ch) {
		t.Fatal("a late success must not close a rate-mode breaker")
	}
}

func TestBreakerCancelProbe(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_800_000_000, 0)
	b := New(rateConfig(&now))
	const ch = "c1"
	for range 10 {
		b.Report(ch, false)
	}
	now = now.Add(61 * time.Second)
	if !b.Allow(ch) || b.Allow(ch) {
		t.Fatal("half-open must allow exactly one probe")
	}
	b.CancelProbe(ch) // 探测没真正发出 → 归还名额
	if !b.Allow(ch) {
		t.Fatal("cancelled probe slot must be available again")
	}
	// 探测方失联：超过 ProbeTimeout 没有结果，再放一个。
	if b.Allow(ch) {
		t.Fatal("probe in flight")
	}
	now = now.Add(60 * time.Second)
	if !b.Allow(ch) {
		t.Fatal("a probe without a result past ProbeTimeout must be replaced")
	}
}

// 连续失败判定（原 monitor dsBreaker 的用例）：连续 3 次失败打开；成功清零并关闭；打开期间再失败顺延；
// 半开只放一个探测；探测失败继续开；探测成功关闭且不留状态。
func TestBreakerConsecutive(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	b := New(consecutiveConfig(&now))
	const ds = "ds"
	if !b.Allow(ds) {
		t.Fatal("a key without failures must be allowed")
	}
	for range 10 {
		if b.Report(ds, true) {
			t.Fatal("successes must not open the breaker")
		}
	}
	b.Report(ds, false)
	b.Report(ds, false)
	b.Report(ds, true)
	for i := range 2 {
		if b.Report(ds, false) {
			t.Fatalf("a success in between must reset the count (failure %d opened the breaker)", i+1)
		}
	}
	if !b.Report(ds, false) {
		t.Fatal("the breaker must open on the 3rd consecutive failure")
	}
	if b.Report(ds, false) {
		t.Fatal("an already open breaker must not report opening again")
	}
	if b.Allow(ds) || b.OpenUntil(ds) != now.Add(30*time.Second) {
		t.Fatalf("open until %v, want %v", b.OpenUntil(ds), now.Add(30*time.Second))
	}
	if !b.Allow("other") {
		t.Fatal("another key must not be affected")
	}
	later := now.Add(31 * time.Second)
	now = later
	if !b.Allow(ds) {
		t.Fatal("one probe must be let through after the open period")
	}
	if b.Allow(ds) {
		t.Fatal("only one probe may run at a time")
	}
	b.ReportProbe(ds, false)
	if b.Allow(ds) {
		t.Fatal("a failed probe keeps the breaker open")
	}
	now = now.Add(31 * time.Second)
	if !b.Allow(ds) {
		t.Fatal("second probe expected")
	}
	b.ReportProbe(ds, true)
	if !b.Allow(ds) || b.Len() != 0 {
		t.Fatalf("a successful probe must close the breaker and leave no state (len %d)", b.Len())
	}
	// 打开期间迟到的成功：连续失败判定视为已恢复。
	for range 3 {
		b.Report(ds, false)
	}
	if !b.Open(ds) {
		t.Fatal("precondition: open")
	}
	b.Report(ds, true)
	if b.Open(ds) || b.Len() != 0 {
		t.Fatal("a late success must close a consecutive-mode breaker")
	}
}

func TestBreakerDo(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_800_000_000, 0)
	var transitions []string
	cfg := Default()
	cfg.Now = func() time.Time { return now }
	cfg.Observer = ObserverFunc(func(key string, from, to State) {
		transitions = append(transitions, key+":"+from.String()+">"+to.String())
	})
	b := New(cfg)
	ctx := context.Background()
	boom := errors.New("boom")
	for i := range 5 {
		if err := b.Do(ctx, "k", func(context.Context) error { return boom }); !errors.Is(err, boom) {
			t.Fatalf("call %d: err = %v", i, err)
		}
	}
	ran := false
	if err := b.Do(ctx, "k", func(context.Context) error { ran = true; return nil }); !errors.Is(err, ErrOpen) || ran {
		t.Fatalf("open breaker must return ErrOpen without running fn: err = %v ran = %v", err, ran)
	}
	// 调用方取消不计结果、归还探测名额。
	now = now.Add(31 * time.Second)
	cctx, cancel := context.WithCancel(ctx)
	if err := b.Do(cctx, "k", func(ctx context.Context) error { cancel(); return ctx.Err() }); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
	if !b.Allow("k") {
		t.Fatal("a cancelled probe must give its slot back")
	}
	b.ReportProbe("k", true)
	if len(transitions) != 3 || transitions[0] != "k:closed>open" || transitions[1] != "k:open>half-open" || transitions[2] != "k:half-open>closed" {
		t.Fatalf("transitions = %v", transitions)
	}
	// 自定义失败判定：只有特定错误算失败。
	cfg.IsFailure = func(err error) bool { return errors.Is(err, boom) }
	b = New(cfg)
	for range 10 {
		_ = b.Do(ctx, "k", func(context.Context) error { return errors.New("client side") })
	}
	if !b.Allow("k") {
		t.Fatal("errors the predicate ignores must not open the breaker")
	}
}

// 共享状态内存桩（模拟多实例共享同一行）。
type storeStub struct {
	open     map[string]time.Time
	probing  map[string]bool
	fails    map[string]int
	claims   int
	failNext bool
	now      func() time.Time
}

func newStoreStub(now func() time.Time) *storeStub {
	return &storeStub{open: map[string]time.Time{}, probing: map[string]bool{}, fails: map[string]int{}, now: now}
}

func (s *storeStub) Record(_ context.Context, id string, ok bool) (time.Time, error) {
	if s.failNext {
		return time.Time{}, errors.New("db down")
	}
	if s.probing[id] {
		s.probing[id] = false
		if ok {
			delete(s.open, id)
			return time.Time{}, nil
		}
		s.open[id] = s.now().Add(60 * time.Second)
		return s.open[id], nil
	}
	if !ok {
		s.fails[id]++
	}
	if s.fails[id] >= 10 {
		s.fails[id] = 0
		s.open[id] = s.now().Add(60 * time.Second)
	}
	return s.open[id], nil
}

func (s *storeStub) ClaimProbe(_ context.Context, id string) (bool, bool, error) {
	until, ok := s.open[id]
	if !ok {
		return false, true, nil
	}
	if s.now().Before(until) || s.probing[id] {
		return false, false, nil
	}
	s.probing[id] = true
	s.claims++
	return true, false, nil
}

func (s *storeStub) CancelProbe(_ context.Context, id string) error {
	s.probing[id] = false
	return nil
}

func (s *storeStub) ListOpen(context.Context) (map[string]time.Time, error) {
	out := map[string]time.Time{}
	for k, v := range s.open {
		out[k] = v
	}
	return out, nil
}

// 两个副本共享状态：A 累计失败打开 → B 刷新后拒绝；到期后仅一方领到探测名额；探测成功双方放行；存储故障退化到本地判定。
func TestSharedMultiInstance(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_800_000_000, 0)
	cfg := rateConfig(&now)
	store := newStoreStub(cfg.Now)
	log := slog.New(slog.DiscardHandler)
	a, b := NewShared(store, cfg, log), NewShared(store, cfg, log)
	ctx := context.Background()
	const ch = "c1"
	for range 10 {
		if !a.Allow(ctx, ch) {
			t.Fatal("must allow before trip")
		}
		a.Report(ctx, ch, false)
	}
	if !a.Open(ch) || a.Allow(ctx, ch) {
		t.Fatal("A must see open state immediately from Report")
	}
	if !b.Allow(ctx, ch) {
		t.Fatal("B has not refreshed yet: local view still allows")
	}
	now = now.Add(3 * time.Second)
	b.Refresh(ctx)
	if b.Allow(ctx, ch) || len(b.OpenKeys()) != 1 {
		t.Fatal("B must deny after refresh propagated the open state")
	}
	// 到期：两副本同时竞争探测名额，仅一方成功。
	now = now.Add(61 * time.Second)
	allowed := 0
	for _, br := range []*Shared{a, b} {
		if br.Allow(ctx, ch) {
			allowed++
		}
	}
	if allowed != 1 || store.claims != 1 {
		t.Fatalf("probe claims = %d allowed = %d, want exactly one", store.claims, allowed)
	}
	// 探测成功 → 关闭；另一副本下次 Allow 经 ClaimProbe 得知已关闭 → 放行并清视图。
	a.ReportProbe(ctx, ch, true)
	if !a.Allow(ctx, ch) || !b.Allow(ctx, ch) || b.Open(ch) || len(b.view()) != 0 {
		t.Fatal("both replicas must allow after successful probe")
	}
	// 存储故障：Report / Allow 退化到本地熔断器，不阻塞调用。
	store.failNext = true
	for range 10 {
		a.Report(ctx, ch, false)
	}
	if a.Allow(ctx, ch) {
		t.Fatal("local fallback breaker should be open after 10 local failures")
	}
	// Do 走同一套判定。
	if err := a.Do(ctx, ch, func(context.Context) error { return nil }); !errors.Is(err, ErrOpen) {
		t.Fatalf("Do on an open shared breaker = %v", err)
	}
	// 无存储：纯本地。
	solo := NewShared(nil, cfg, nil)
	if !solo.Allow(ctx, ch) || solo.Local() == nil {
		t.Fatal("nil store must behave as local breaker")
	}
}

func TestDefaultsAndObservers(t *testing.T) {
	t.Parallel()
	cfg := Config{}.withDefaults()
	if cfg.OpenFor != 30*time.Second || cfg.ProbeTimeout != 30*time.Second || cfg.RefreshEvery != 2*time.Second || cfg.IsFailure == nil || cfg.Now == nil {
		t.Fatalf("defaults = %+v", cfg)
	}
	if !DefaultIsFailure(context.DeadlineExceeded) || DefaultIsFailure(context.Canceled) || DefaultIsFailure(nil) {
		t.Fatal("DefaultIsFailure: timeouts count, cancellation and nil do not")
	}
	// 永不打开的配置（没有启用任何判定）。
	b := New(Config{})
	for range 100 {
		b.Report("k", false)
	}
	if !b.Allow("k") {
		t.Fatal("a breaker without any trip rule never opens")
	}
	var got []string
	LogObserver(slog.New(slog.DiscardHandler)).OnTransition("k", Closed, Open)
	LogObserver(nil).OnTransition("k", Open, HalfOpen)
	Observers(nil, ObserverFunc(func(key string, from, to State) { got = append(got, key) })).OnTransition("k", HalfOpen, Closed)
	if len(got) != 1 || Closed.String() != "closed" || Open.String() != "open" || HalfOpen.String() != "half-open" {
		t.Fatalf("observers / String: %v", got)
	}
}

// 半开探测在路上时，普通调用（打开之前就放出去的 straggler、长流）的结果只记样本：失败不把半开再开一轮，
// 成功也不替探测关闭；只有 ReportProbe 回答探测。
func TestBreakerStragglerDoesNotAffectHalfOpen(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_800_000_000, 0)
	var transitions []string
	cfg := consecutiveConfig(&now)
	cfg.Observer = ObserverFunc(func(key string, from, to State) {
		transitions = append(transitions, from.String()+">"+to.String())
	})
	b := New(cfg)
	const k = "k"
	for range 3 {
		b.Report(k, false)
	}
	now = now.Add(31 * time.Second)
	allowed, probe := b.AllowProbe(k)
	if !allowed || !probe {
		t.Fatalf("AllowProbe = (%v, %v), want the probe slot", allowed, probe)
	}
	// 普通失败：半开不变、探测名额仍在路上。
	if b.Report(k, false) {
		t.Fatal("a straggler failure must not report opening")
	}
	if s := b.Snapshot(k); s.State != HalfOpen || s.ProbeDeadline.IsZero() {
		t.Fatalf("after a straggler failure Snapshot = %+v, want half-open with the probe still in flight", s)
	}
	if ok, _ := b.AllowProbe(k); ok {
		t.Fatal("the probe slot must still be held after a straggler failure")
	}
	// 普通成功：同样不替探测关闭。
	b.Report(k, true)
	if s := b.Snapshot(k); s.State != HalfOpen {
		t.Fatalf("after a straggler success Snapshot = %+v, want still half-open", s)
	}
	// 探测本身的答复才决定去向。
	b.ReportProbe(k, false)
	if !b.Open(k) || b.OpenUntil(k) != now.Add(30*time.Second) {
		t.Fatal("a failed probe must reopen")
	}
	now = now.Add(31 * time.Second)
	if ok, probe := b.AllowProbe(k); !ok || !probe {
		t.Fatal("second probe expected")
	}
	b.ReportProbe(k, true)
	if b.Open(k) || b.Len() != 0 {
		t.Fatal("a successful probe must close the breaker")
	}
	want := []string{"closed>open", "open>half-open", "half-open>open", "open>half-open", "half-open>closed"}
	if len(transitions) != len(want) {
		t.Fatalf("transitions = %v, want %v", transitions, want)
	}
	for i := range want {
		if transitions[i] != want[i] {
			t.Fatalf("transitions = %v, want %v", transitions, want)
		}
	}
	// 名额已不在手里（归还过）时 ReportProbe 按普通样本处理：不占名额，也不会凭空关闭；连续失败判定下它和
	// 任何一次普通失败一样再次达到阈值、顺延打开（与 Report 同一条路）。
	for range 3 {
		b.Report(k, false)
	}
	now = now.Add(31 * time.Second)
	b.AllowProbe(k)
	b.CancelProbe(k)
	b.ReportProbe(k, true)
	if s := b.Snapshot(k); s.State != Closed {
		t.Fatalf("ReportProbe(ok) without the slot = %+v, want the same outcome as a plain success (closed in consecutive mode)", s)
	}
	for range 3 {
		b.Report(k, false)
	}
	now = now.Add(31 * time.Second)
	b.AllowProbe(k)
	b.CancelProbe(k)
	b.ReportProbe(k, false)
	if s := b.Snapshot(k); s.State != Open || !s.ProbeDeadline.IsZero() {
		t.Fatalf("ReportProbe(fail) without the slot = %+v, want the same outcome as a plain failure (open extended, no probe in flight)", s)
	}
}

// 一条在熔断打开之前就放行的长流被取消时，不得归还别人在半开期间领走的探测名额（否则会放出第二个并发探测）。
func TestBreakerCancelledLongCallKeepsOthersProbe(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_800_000_000, 0)
	cfg := consecutiveConfig(&now)
	b := New(cfg)
	const k = "k"
	// 长流：关闭状态下放行（probe=false），一直挂着。
	streamCtx, cancelStream := context.WithCancel(context.Background())
	entered, finished := make(chan struct{}), make(chan error, 1)
	go func() {
		finished <- b.Do(streamCtx, k, func(ctx context.Context) error {
			close(entered)
			<-ctx.Done()
			return ctx.Err()
		})
	}()
	<-entered
	// 期间别的调用把熔断打开、到期后领走探测名额。
	for range 3 {
		b.Report(k, false)
	}
	now = now.Add(31 * time.Second)
	if ok, probe := b.AllowProbe(k); !ok || !probe {
		t.Fatal("precondition: the probe slot is taken by someone else")
	}
	cancelStream()
	if err := <-finished; !errors.Is(err, context.Canceled) {
		t.Fatalf("stream err = %v", err)
	}
	if ok, _ := b.AllowProbe(k); ok {
		t.Fatal("cancelling a non-probe call must not give back someone else's probe slot")
	}
	if s := b.Snapshot(k); s.State != HalfOpen || s.ProbeDeadline.IsZero() {
		t.Fatalf("Snapshot = %+v, want the probe still in flight", s)
	}
	// 共享版同款：普通放行的取消不碰存储侧名额。
	store := newStoreStub(cfg.Now)
	sh := NewShared(store, rateConfig(&now), slog.New(slog.DiscardHandler))
	ctx := context.Background()
	sctx, cancel := context.WithCancel(ctx)
	sentered := make(chan struct{})
	go func() {
		finished <- sh.Do(sctx, k, func(ctx context.Context) error { close(sentered); <-ctx.Done(); return ctx.Err() })
	}()
	<-sentered
	for range 10 {
		sh.Report(ctx, k, false)
	}
	now = now.Add(61 * time.Second)
	if ok, probe := sh.AllowProbe(ctx, k); !ok || !probe || !store.probing[k] {
		t.Fatal("precondition: shared probe slot claimed")
	}
	cancel()
	if err := <-finished; !errors.Is(err, context.Canceled) {
		t.Fatalf("shared stream err = %v", err)
	}
	if !store.probing[k] {
		t.Fatal("cancelling a non-probe call must not cancel the shared probe slot")
	}
}
