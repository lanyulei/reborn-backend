// Package breaker 熔断器：按键（渠道 / 数据源 / 采集源 / 集群 / 模型）记出站调用的结果，连续失败或滑窗内失败率超阈值
// 就在一段时间内不再放行，到期放出一个探测，探测成功即关闭、失败再开一段时间。
//
// 两种用法：Do(ctx, key, fn) 包住一次调用（开着直接返回 ErrOpen，不执行）；或 AllowProbe / Report / ReportProbe
// （/ CancelProbe）自己围住调用——调用前后不在同一处、或「要不要计入」由调用方按结果判定时用它。自己围住时
// 必须带着 AllowProbe 返回的 probe 标志走完全程：探测的结果报 ReportProbe、取消时 CancelProbe；普通放行的结果报
// Report、取消时什么都不做。半开期间普通调用（长流、放行在打开之前的 straggler）的结果只记样本、不改状态——否则一条
// 迟到的失败会被当成探测失败再开一轮、一次取消会归还别人的探测名额放出第二个并发探测。
//
// 进程内状态，各实例各自判定，只是优化、不承担正确性；要跨实例共享视图用 Shared（状态落 Store，本地只持只读视图，
// 存储故障退化为进程内判定）。半开探测名额恒为 1：同一键同一时刻只有一个探测在路上。
package breaker

import (
	"context"
	"errors"
	"sync"
	"time"
)

// ErrOpen Do 在熔断打开时返回（调用没有执行）。
var ErrOpen = errors.New("breaker: circuit open")

// State 熔断状态。
type State int

const (
	// Closed 正常放行。
	Closed State = iota
	// Open 打开：拒绝到 OpenUntil。
	Open
	// HalfOpen 打开已到期，放出探测、等它的结果。
	HalfOpen
)

// String implements fmt.Stringer.
func (s State) String() string {
	switch s {
	case Open:
		return "open"
	case HalfOpen:
		return "half-open"
	default:
		return "closed"
	}
}

// Observer 状态变化钩子（出指标 / 记日志）；在锁外调用，不得阻塞太久。
type Observer interface {
	// OnTransition 键 key 的状态从 from 变成 to。
	OnTransition(key string, from, to State)
}

// Config 熔断参数。比例判定与连续失败判定可只启用一种，也可同时启用（任一满足即打开）；两者都没启用则永不打开。
type Config struct {
	// Window 滑窗长度；MinSamples 窗口内至少多少样本才判定；FailureRate 失败率严格大于它即打开。
	// 三者都为正时启用比例判定。
	Window      time.Duration
	MinSamples  int
	FailureRate float64
	// ConsecutiveFailures 连续失败达到它即打开（> 0 启用）。启用它时，打开期间的一次成功（迟到的结果）视为已恢复、
	// 立即关闭；只启用比例判定时打开期间的结果只记样本、不改状态。
	ConsecutiveFailures int
	// OpenFor 打开时长，到期进入半开；缺省 30s。
	OpenFor time.Duration
	// ProbeTimeout 探测名额被领走后多久没有结果就视为探测方失联、允许再放一个；缺省 = OpenFor。
	ProbeTimeout time.Duration
	// IsFailure 判定 Do 里 fn 的错误是否计为失败；nil 取 DefaultIsFailure（非 ctx 取消的错误都算）。
	IsFailure func(error) bool
	// Observer 状态变化钩子；nil 不通知。
	Observer Observer
	// Now 时钟（测试注入）；nil 取 time.Now。
	Now func() time.Time
	// RefreshEvery 仅 Shared：从存储刷新打开视图的最小间隔；缺省 2s。
	RefreshEvery time.Duration
}

// Default 缺省宽松参数：连续 5 次失败打开 30s，半开放一个探测。
func Default() Config { return Config{ConsecutiveFailures: 5, OpenFor: 30 * time.Second} }

// DefaultIsFailure Do 的缺省失败判定：有错误且不是调用方取消。超时（DeadlineExceeded）算失败——等到超时正是熔断要挡的。
func DefaultIsFailure(err error) bool { return err != nil && !errors.Is(err, context.Canceled) }

const defaultOpenFor = 30 * time.Second

// withDefaults 填缺省值。
func (c Config) withDefaults() Config {
	if c.OpenFor <= 0 {
		c.OpenFor = defaultOpenFor
	}
	if c.ProbeTimeout <= 0 {
		c.ProbeTimeout = c.OpenFor
	}
	if c.IsFailure == nil {
		c.IsFailure = DefaultIsFailure
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.RefreshEvery <= 0 {
		c.RefreshEvery = 2 * time.Second
	}
	return c
}

func (c Config) rateMode() bool { return c.Window > 0 && c.MinSamples > 0 && c.FailureRate >= 0 }

func (c Config) consecutiveMode() bool { return c.ConsecutiveFailures > 0 }

type sample struct {
	at time.Time
	ok bool
}

// state 一个键的状态。关闭、无样本、无连续失败时整条删除（条目数与出过问题的键数成正比）。
type state struct {
	samples   []sample // 比例判定的滑窗样本
	failures  int      // 连续失败数
	openUntil time.Time
	probing   bool
	probeAt   time.Time
	// halfOpen 本次打开到期后已通知过半开（CancelProbe 归还名额、探测失联再放一个都不重复通知）。
	halfOpen bool
}

func (st *state) empty() bool {
	return st.openUntil.IsZero() && len(st.samples) == 0 && st.failures == 0 && !st.probing
}

// Breaker 进程内按键的熔断器。并发安全。
type Breaker struct {
	cfg    Config
	mu     sync.Mutex
	states map[string]*state
}

// New new a Breaker.
func New(cfg Config) *Breaker {
	return &Breaker{cfg: cfg.withDefaults(), states: make(map[string]*state)}
}

// Snapshot 一个键此刻的状态（指标 / 日志）。
type Snapshot struct {
	State State
	// OpenUntil 打开截止（Open / HalfOpen 时有值）。
	OpenUntil time.Time
	// ProbeDeadline 半开且探测已放出时，探测方被视为失联、允许再放一个的时刻。
	ProbeDeadline time.Time
}

// Allow 报告此刻是否放行：关闭 → 放行；打开未到期 → 拒绝；到期 → 放出一个探测（之后的调用在探测有结果或
// 超时之前都被拒绝）。只给「不会随后报告结果」的判定用（如看一眼要不要跳过）；围住调用的用 AllowProbe——放行了
// 探测的调用方必须用 ReportProbe 报告结果，没真正发出去就 CancelProbe 归还名额，Allow 丢掉了这个标志。
func (b *Breaker) Allow(key string) bool {
	ok, _ := b.AllowProbe(key)
	return ok
}

// AllowProbe 同 Allow，并报告这次放行是不是半开探测：拿到探测名额的调用方用 ReportProbe 报结果、没发出去
// CancelProbe；普通放行的用 Report 报结果，取消时不得归还别人的名额（否则会放出第二个并发探测）。
func (b *Breaker) AllowProbe(key string) (allowed, probe bool) {
	b.mu.Lock()
	st := b.states[key]
	if st == nil || st.openUntil.IsZero() {
		b.mu.Unlock()
		return true, false
	}
	now := b.cfg.Now()
	if now.Before(st.openUntil) {
		b.mu.Unlock()
		return false, false
	}
	if st.probing && now.Before(st.probeAt.Add(b.cfg.ProbeTimeout)) {
		b.mu.Unlock()
		return false, false
	}
	first := !st.halfOpen
	st.probing, st.probeAt, st.halfOpen = true, now, true
	b.mu.Unlock()
	if first {
		b.notify(key, Open, HalfOpen)
	}
	return true, true
}

// Report 记一次普通调用（AllowProbe 报 probe=false 的放行）的结果并重算状态；返回熔断器是否因此刚刚打开
// （调用方据此记一条日志）。半开探测在路上时普通样本只记统计、不关闭也不再开：它说明不了探测要回答的问题
// （集群 / 渠道现在恢复了没有），而且可能是打开之前就放出去的 straggler。
func (b *Breaker) Report(key string, ok bool) (opened bool) {
	return b.report(key, ok, false)
}

// ReportProbe 报告半开探测（AllowProbe 报 probe=true 的放行）的结果：成功关闭并清零，失败再开一段时间。探测名额
// 已不在本调用方手里（CancelProbe 归还过、或超过 ProbeTimeout 被判失联后另放了一个）时按普通样本处理。
func (b *Breaker) ReportProbe(key string, ok bool) {
	b.report(key, ok, true)
}

func (b *Breaker) report(key string, ok, probe bool) (opened bool) {
	b.mu.Lock()
	st := b.states[key]
	if st == nil {
		st = &state{}
		b.states[key] = st
	}
	now := b.cfg.Now()
	from, to := Closed, Closed
	switch {
	case st.probing && probe:
		// 探测结果：成功关闭并清零，失败再开一段时间。
		st.probing = false
		from = HalfOpen
		if ok {
			*st = state{}
			to = Closed
		} else {
			st.openUntil, st.halfOpen = now.Add(b.cfg.OpenFor), false
			to = Open
		}
	case st.probing:
		// 探测在路上时的普通样本：只进统计，等探测回答。
		b.record(st, ok, now)
	default:
		wasOpen := !st.openUntil.IsZero()
		b.record(st, ok, now)
		switch {
		case b.tripped(st):
			st.openUntil, st.halfOpen = now.Add(b.cfg.OpenFor), false
			st.samples = nil
			if !wasOpen {
				from, to, opened = Closed, Open, true
			} else {
				from, to = Open, Open // 打开期间再次达到阈值：顺延
			}
		case wasOpen && ok && b.cfg.consecutiveMode():
			// 连续失败判定下，一次成功就是恢复的证据。
			*st = state{}
			from, to = Open, Closed
		case wasOpen:
			from, to = Open, Open
		}
	}
	if st.empty() {
		delete(b.states, key)
	}
	b.mu.Unlock()
	if from != to {
		b.notify(key, from, to)
	}
	return opened
}

// record 记样本 / 连续失败计数并裁掉窗口外的样本。
func (b *Breaker) record(st *state, ok bool, now time.Time) {
	if b.cfg.rateMode() {
		st.samples = append(st.samples, sample{at: now, ok: ok})
		cutoff := now.Add(-b.cfg.Window)
		i := 0
		for i < len(st.samples) && st.samples[i].at.Before(cutoff) {
			i++
		}
		st.samples = st.samples[i:]
	}
	if b.cfg.consecutiveMode() {
		if ok {
			st.failures = 0
		} else {
			st.failures++
		}
	}
}

// tripped 报告当前样本 / 计数是否达到打开条件。
func (b *Breaker) tripped(st *state) bool {
	if b.cfg.consecutiveMode() && st.failures >= b.cfg.ConsecutiveFailures {
		return true
	}
	if b.cfg.rateMode() && len(st.samples) >= b.cfg.MinSamples {
		failed := 0
		for _, s := range st.samples {
			if !s.ok {
				failed++
			}
		}
		return float64(failed)/float64(len(st.samples)) > b.cfg.FailureRate
	}
	return false
}

// CancelProbe 归还 AllowProbe 放出的半开探测名额（探测没有真正发出：限流无令牌、本实例做不了、调用方取消……）。
// 不归还的话该键要等到 ProbeTimeout 才会再放探测。只有拿到名额（probe=true）的调用方可以调它。
func (b *Breaker) CancelProbe(key string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if st := b.states[key]; st != nil {
		st.probing = false
	}
}

// Do 包住一次调用：打开时返回 ErrOpen 且不执行；否则执行 fn 并按 IsFailure 记结果（探测的结果走 ReportProbe，普通
// 调用走 Report）。调用方取消（ctx 被 cancel）时不计结果、只有探测才归还名额；ctx 到期（给这次调用设的超时）照常按
// IsFailure 判定——等到超时正是要挡的。返回 fn 的错误。
func (b *Breaker) Do(ctx context.Context, key string, fn func(ctx context.Context) error) error {
	ok, probe := b.AllowProbe(key)
	if !ok {
		return ErrOpen
	}
	err := fn(ctx)
	if err != nil && errors.Is(ctx.Err(), context.Canceled) {
		if probe {
			b.CancelProbe(key)
		}
		return err
	}
	if probe {
		b.ReportProbe(key, !b.cfg.IsFailure(err))
	} else {
		b.Report(key, !b.cfg.IsFailure(err))
	}
	return err
}

// Snapshot 返回 key 此刻的状态。
func (b *Breaker) Snapshot(key string) Snapshot {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.snapshot(b.states[key], b.cfg.Now())
}

func (b *Breaker) snapshot(st *state, now time.Time) Snapshot {
	if st == nil || st.openUntil.IsZero() {
		return Snapshot{}
	}
	if now.Before(st.openUntil) {
		return Snapshot{State: Open, OpenUntil: st.openUntil}
	}
	s := Snapshot{State: HalfOpen, OpenUntil: st.openUntil}
	if st.probing {
		s.ProbeDeadline = st.probeAt.Add(b.cfg.ProbeTimeout)
	}
	return s
}

// Open 报告 key 是否处于打开状态（未到期）。
func (b *Breaker) Open(key string) bool { return b.Snapshot(key).State == Open }

// OpenUntil 返回打开截止；零值 = 未打开或已到期。
func (b *Breaker) OpenUntil(key string) time.Time {
	s := b.Snapshot(key)
	if s.State != Open {
		return time.Time{}
	}
	return s.OpenUntil
}

// OpenKeys 当前打开中（未到期）的键及其截止（指标）。返回新 map，调用方可改。
func (b *Breaker) OpenKeys() map[string]time.Time {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.cfg.Now()
	out := make(map[string]time.Time)
	for key, st := range b.states {
		if s := b.snapshot(st, now); s.State == Open {
			out[key] = s.OpenUntil
		}
	}
	return out
}

// Len 当前持有状态的键数（关闭且无样本的键不占条目）。
func (b *Breaker) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.states)
}

func (b *Breaker) notify(key string, from, to State) {
	if b.cfg.Observer != nil {
		b.cfg.Observer.OnTransition(key, from, to)
	}
}
