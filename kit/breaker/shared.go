package breaker

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"sync"
	"time"
)

// Store 跨实例共享的熔断状态（如通知管道的 notify_channel_health 表）：状态流转在存储侧单语句原子完成，多实例同一视图。
type Store interface {
	// Record 记一次结果并重算状态；返回打开截止（零值 = 关闭）。
	Record(ctx context.Context, key string, ok bool) (openUntil time.Time, err error)
	// ClaimProbe 打开到期后领取半开探测名额：claimed=true 本副本发一个探测；closed=true 表示已被他人关闭（直接放行）；
	// 两者皆 false = 他人正在探测。
	ClaimProbe(ctx context.Context, key string) (claimed, closed bool, err error)
	// CancelProbe 归还本副本领取但没真正用掉的探测名额，让其他副本或下一轮立即可再领取。
	CancelProbe(ctx context.Context, key string) error
	// ListOpen 列出打开中（含刚到期待探测）的键及其截止时间。
	ListOpen(ctx context.Context) (map[string]time.Time, error)
}

// Shared 跨实例共享熔断：状态落 Store，本地只持只读视图（Record 的返回值 + 周期 ListOpen 刷新）。
// 存储故障时退化为进程内 Breaker 判定（存储不可用不得阻塞调用），恢复后自然收敛。store 为 nil 时等价于纯进程内 Breaker。
type Shared struct {
	store Store
	local *Breaker
	log   *slog.Logger
	cfg   Config

	mu        sync.Mutex
	open      map[string]time.Time // key → open_until（含刚到期待探测的）
	refreshed time.Time
	degraded  bool // 最近一次存储操作失败：判定退化到本地熔断器，成功后恢复
}

// NewShared new a Shared；cfg 同时给退化用的本地熔断器。
func NewShared(store Store, cfg Config, log *slog.Logger) *Shared {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	cfg = cfg.withDefaults()
	return &Shared{store: store, local: New(cfg), log: log, cfg: cfg, open: map[string]time.Time{}}
}

// Local 暴露进程内熔断器（测试 / 退化路径）。
func (b *Shared) Local() *Breaker { return b.local }

// Refresh 到期即从存储刷新打开视图（调用方每轮调用一次，内部按 RefreshEvery 节流）。
func (b *Shared) Refresh(ctx context.Context) {
	if b.store == nil {
		return
	}
	b.mu.Lock()
	due := b.cfg.Now().Sub(b.refreshed) >= b.cfg.RefreshEvery
	if due {
		b.refreshed = b.cfg.Now()
	}
	b.mu.Unlock()
	if !due {
		return
	}
	open, err := b.store.ListOpen(ctx)
	b.mu.Lock()
	defer b.mu.Unlock()
	if err != nil {
		b.degraded = true
		b.log.WarnContext(ctx, "breaker store refresh failed, keeping local view", "error", err)
		return
	}
	b.degraded = false
	b.open = open
}

// Allow 报告此刻是否放行：视图中未打开 → 放行；打开未到期 → 拒绝；到期 → 向存储领取探测名额（集群内仅一副本放一个）。
// 只给不随后报告结果的判定用；围住调用的用 AllowProbe（见 Breaker.Allow）。
func (b *Shared) Allow(ctx context.Context, key string) bool {
	ok, _ := b.AllowProbe(ctx, key)
	return ok
}

// AllowProbe 同 Allow，并报告这次放行是不是探测（语义同 Breaker.AllowProbe）。
func (b *Shared) AllowProbe(ctx context.Context, key string) (allowed, probe bool) {
	if b.store == nil {
		return b.local.AllowProbe(key)
	}
	b.mu.Lock()
	until, isOpen := b.open[key]
	degraded := b.degraded
	b.mu.Unlock()
	if degraded {
		return b.local.AllowProbe(key)
	}
	if !isOpen {
		return true, false
	}
	if b.cfg.Now().Before(until) {
		return false, false
	}
	claimed, closed, err := b.store.ClaimProbe(ctx, key)
	if err != nil {
		b.mu.Lock()
		b.degraded = true
		b.mu.Unlock()
		b.log.WarnContext(ctx, "claim breaker probe failed, falling back to local breaker", "key", key, "error", err)
		return b.local.AllowProbe(key)
	}
	if closed {
		b.mu.Lock()
		delete(b.open, key)
		b.mu.Unlock()
		return true, false
	}
	return claimed, claimed
}

// Report 记普通调用的结果到共享状态并更新本地视图（本地熔断器同步记一份，退化时接得上）。
//
// 存储契约只有一条 Record，区分不了普通样本与探测结果：存储侧按自己的 probing 标志判定，一条在探测期间到达的
// 普通样本会被当成探测结果（与改造前一致）。本地视图（Breaker）按 probe 标志区分；要让共享侧也区分需要给 Store
// 加探测专用的落账语句，这里不改存储契约。
func (b *Shared) Report(ctx context.Context, key string, ok bool) {
	b.local.Report(key, ok)
	b.record(ctx, key, ok)
}

// ReportProbe 报告半开探测的结果（语义同 Breaker.ReportProbe）；共享侧同样走 Store.Record。
func (b *Shared) ReportProbe(ctx context.Context, key string, ok bool) {
	b.local.ReportProbe(key, ok)
	b.record(ctx, key, ok)
}

func (b *Shared) record(ctx context.Context, key string, ok bool) {
	if b.store == nil {
		return
	}
	until, err := b.store.Record(ctx, key, ok)
	b.mu.Lock()
	defer b.mu.Unlock()
	if err != nil {
		b.degraded = true
		b.log.WarnContext(ctx, "record breaker result failed, degraded to local view", "key", key, "error", err)
		return
	}
	b.degraded = false
	if until.IsZero() {
		delete(b.open, key)
	} else {
		b.open[key] = until
	}
}

// CancelProbe 归还半开探测名额（本地 + 共享；共享侧失败只记日志，由存储侧的探测失联接管兜底）。
func (b *Shared) CancelProbe(ctx context.Context, key string) {
	b.local.CancelProbe(key)
	if b.store == nil {
		return
	}
	b.mu.Lock()
	degraded := b.degraded
	b.mu.Unlock()
	if degraded {
		return
	}
	if err := b.store.CancelProbe(ctx, key); err != nil {
		b.log.WarnContext(ctx, "cancel breaker probe failed", "key", key, "error", err)
	}
}

// Do 包住一次调用（语义同 Breaker.Do）。
func (b *Shared) Do(ctx context.Context, key string, fn func(ctx context.Context) error) error {
	ok, probe := b.AllowProbe(ctx, key)
	if !ok {
		return ErrOpen
	}
	err := fn(ctx)
	if err != nil && errors.Is(ctx.Err(), context.Canceled) {
		if probe {
			b.CancelProbe(context.WithoutCancel(ctx), key)
		}
		return err
	}
	if probe {
		b.ReportProbe(context.WithoutCancel(ctx), key, !b.cfg.IsFailure(err))
	} else {
		b.Report(context.WithoutCancel(ctx), key, !b.cfg.IsFailure(err))
	}
	return err
}

// OpenKeys 当前打开中的键（本地视图；已到期待探测的不计）。返回新 map。
func (b *Shared) OpenKeys() map[string]time.Time {
	if b.store == nil {
		return b.local.OpenKeys()
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.cfg.Now()
	out := make(map[string]time.Time, len(b.open))
	for key, until := range b.open {
		if now.Before(until) {
			out[key] = until
		}
	}
	return out
}

// OpenUntil 返回打开截止（本地视图；零值 = 未打开或已到期）。
func (b *Shared) OpenUntil(key string) time.Time {
	if b.store == nil {
		return b.local.OpenUntil(key)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	until, ok := b.open[key]
	if !ok || !b.cfg.Now().Before(until) {
		return time.Time{}
	}
	return until
}

// Open 报告 key 是否处于打开状态（本地视图）。
func (b *Shared) Open(key string) bool { return !b.OpenUntil(key).IsZero() }

// view 当前视图的拷贝（测试用）。
func (b *Shared) view() map[string]time.Time {
	b.mu.Lock()
	defer b.mu.Unlock()
	return maps.Clone(b.open)
}
