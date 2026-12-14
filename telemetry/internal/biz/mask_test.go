package biz

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// blockingRules 可控的规则仓储：可以让读库阻塞（gate）、按次返回错误，并记调用次数。
type blockingRules struct {
	mu    sync.Mutex
	calls int
	err   error
	rules []tc.MaskRule
	// gate 非 nil 时每次读库都先等它关闭。
	gate chan struct{}
}

func (r *blockingRules) ListEnabled(ctx context.Context) ([]tc.MaskRule, error) {
	r.mu.Lock()
	gate, err, rules := r.gate, r.err, r.rules
	r.calls++
	r.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return rules, err
}

func (r *blockingRules) set(err error, rules []tc.MaskRule) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.err, r.rules = err, rules
}

func (r *blockingRules) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

var phoneRule = tc.MaskRule{ID: "phone", Pattern: `1[3-9]\d{9}`, Mode: tc.MaskModeReplace, Enabled: true}

// 第一次就读不出来：报错，不放出未脱敏的数据；之后读出来了正常；再读失败时沿用旧的一代。
func TestMaskCache_FailuresKeepPreviousGeneration(t *testing.T) {
	t.Parallel()
	repo := &blockingRules{err: errors.New("db down")}
	c := NewMaskCache(repo, slog.New(slog.DiscardHandler))
	now := time.Unix(1_700_000_000, 0)
	c.now = func() time.Time { return now }
	ctx := context.Background()

	if _, err := c.For(ctx, logDS); err == nil || repo.count() != 1 {
		t.Fatalf("first load failure must surface: err=%v calls=%d", err, repo.count())
	}
	// 还没有任何一代：下一个请求再试一次（不等 TTL）。
	repo.set(nil, []tc.MaskRule{phoneRule})
	m, err := c.For(ctx, logDS)
	must(t, err)
	if m.Empty() || repo.count() != 2 || m.Message("call 13812345678") != "call ***" {
		t.Fatalf("second load: masker=%v calls=%d", m.Empty(), repo.count())
	}
	// TTL 之内不读库；同一数据源复用同一个 Masker。
	if m2, err := c.For(ctx, logDS); err != nil || m2 != m || repo.count() != 2 {
		t.Fatalf("cached: err=%v same=%v calls=%d", err, m2 == m, repo.count())
	}
	// TTL 过了、库又坏了：用旧的一代，并退避到下一个周期。
	now = now.Add(maskRuleTTL)
	repo.set(errors.New("db down again"), nil)
	if m3, err := c.For(ctx, logDS); err != nil || m3 != m || repo.count() != 3 {
		t.Fatalf("stale + failure: err=%v same=%v calls=%d", err, m3 == m, repo.count())
	}
	if _, err := c.For(ctx, logDS); err != nil || repo.count() != 3 {
		t.Fatalf("backoff after a failed refresh: calls=%d", repo.count())
	}
	// 退避期过了、库好了：换代，旧的 Masker 不再用。
	now = now.Add(maskRuleTTL)
	repo.set(nil, nil)
	if m4, err := c.For(ctx, logDS); err != nil || !m4.Empty() || repo.count() != 4 {
		t.Fatalf("recovered: err=%v empty=%v calls=%d", err, m4.Empty(), repo.count())
	}
}

// 刷新期间不持锁读库：第一个发现过期的调用者去读，其余调用者立刻拿到旧的一代，不排队等库。
func TestMaskCache_RefreshDoesNotBlockOthers(t *testing.T) {
	t.Parallel()
	repo := &blockingRules{rules: []tc.MaskRule{phoneRule}}
	c := NewMaskCache(repo, slog.New(slog.DiscardHandler))
	now := time.Unix(1_700_000_000, 0)
	c.now = func() time.Time { return now }
	ctx := context.Background()
	old, err := c.For(ctx, logDS)
	must(t, err)

	now = now.Add(maskRuleTTL)
	gate := make(chan struct{})
	repo.mu.Lock()
	repo.gate, repo.rules = gate, nil
	repo.mu.Unlock()
	refreshed := make(chan *tc.Masker, 1)
	go func() {
		m, _ := c.For(ctx, logDS)
		refreshed <- m
	}()
	// 等刷新者进到读库里。
	for repo.count() < 2 {
		time.Sleep(time.Millisecond)
	}
	done := make(chan *tc.Masker, 1)
	go func() {
		m, _ := c.For(ctx, logDS)
		done <- m
	}()
	select {
	case m := <-done:
		if m != old {
			t.Fatal("a caller during the refresh must get the previous generation")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("a caller during the refresh must not wait for the database")
	}
	if repo.count() != 2 {
		t.Fatalf("only one refresher may hit the database: calls=%d", repo.count())
	}
	close(gate)
	if m := <-refreshed; m == old || !m.Empty() {
		t.Fatal("the refresher must get the new generation")
	}
}

// 第一代还在读时其他调用者等它（受各自 ctx 约束）；读完后共用同一代，不再读库。
func TestMaskCache_FirstLoadIsShared(t *testing.T) {
	t.Parallel()
	gate := make(chan struct{})
	repo := &blockingRules{rules: []tc.MaskRule{phoneRule}, gate: gate}
	c := NewMaskCache(repo, slog.New(slog.DiscardHandler))
	ctx := context.Background()
	loaded := make(chan error, 1)
	go func() {
		_, err := c.For(ctx, logDS)
		loaded <- err
	}()
	for repo.count() < 1 {
		time.Sleep(time.Millisecond)
	}
	// 等待者自己的 ctx 到期：拿到的是 ctx 的错误，不是别人的。
	short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if _, err := c.For(short, logDS); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiter with an expired ctx = %v", err)
	}
	waited := make(chan error, 1)
	go func() {
		_, err := c.For(ctx, logDS)
		waited <- err
	}()
	close(gate)
	must(t, <-loaded)
	must(t, <-waited)
	if repo.count() != 1 {
		t.Fatalf("the first load must be shared: calls=%d", repo.count())
	}
}
