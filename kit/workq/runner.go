// Package workq 后台「出队处理」循环的公共骨架。core 的十几个循环（工单自动动作、故障动作与 Webhook 出站、
// 监控动作、流程作业、知识库导入与索引、各域通知发件箱……）此前各写一遍领取、续租、失败分类、退避重试、放弃、
// 停机放回的逻辑，审计里反复出现的几类问题（分页只取前 N 条不轮转、落账失败丢掉整批、停机消耗尝试次数、
// 续租与围栏缺失）都出在这些手写副本里。本包把这套流程写成一份，各域只提供「怎么领取 / 落账」（Store）
// 与「处理一条」（Handler），策略（批大小、租约、尝试上限、退避、永久失败的判定）以 Policy 给出。
//
// 三个构件：
//   - Runner：租约批处理（一条语句 SKIP LOCKED 领取一批并推后下次可领取时间，逐条处理，落账以围栏判定）。
//   - Drain：逐行事务处理（事务内行锁领取一行、处理、同事务提交；失败回滚后独立记一次失败）。
//   - Rotation / Walk：轮转游标与水位线读取（「看一批、下一轮接着看、看到头从头来」与「按键序推进、失败停在
//     那条之前、只在成功后推进」）。
//
// 包内不依赖任何模块的 internal，也不依赖数据库驱动：事务与 SQL 都由调用方的 Store / 回调提供。
package workq

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"
)

// 缺省策略。
const (
	defaultFinishTimeout = 10 * time.Second
	defaultBackoffBase   = 30 * time.Second
	defaultBackoffMax    = 30 * time.Minute
	defaultReasonBytes   = 500
	// DefaultOverClaimedReason 领取次数已超过上限却还是待处理（前几次都执行到一半进程就没了）时的放弃原因。
	DefaultOverClaimedReason = "gave up after repeated attempts that never finished"
)

// Outcome 一条的处置结果（指标用）。
type Outcome string

// 处置结果取值。
const (
	OutcomeDone     Outcome = "done"     // 成功落账
	OutcomeRetried  Outcome = "retried"  // 暂时性失败，已按退避重排
	OutcomeDropped  Outcome = "dropped"  // 放弃（永久失败 / 次数耗尽 / 领取次数超限）
	OutcomeReleased Outcome = "released" // 停机或数据库不可用时放回
	OutcomeSkipped  Outcome = "skipped"  // 续租未命中（已被别的实例领走）或处理器自行处置
)

// Recorder 处置结果的观测钩子（进程级，由 server 的指标实现）；nil 安全。
type Recorder interface {
	RecordOutcome(ctx context.Context, queue string, outcome Outcome)
}

var (
	recorderMu sync.RWMutex
	recorder   Recorder
)

// SetRecorder 设置全进程的处置结果观测钩子（装配期调用一次；传 nil 关闭）。
func SetRecorder(r Recorder) {
	recorderMu.Lock()
	defer recorderMu.Unlock()
	recorder = r
}

func record(ctx context.Context, queue string, outcome Outcome) {
	recorderMu.RLock()
	r := recorder
	recorderMu.RUnlock()
	if r != nil {
		r.RecordOutcome(ctx, queue, outcome)
	}
}

// ErrFenceLost Store 的落账方法用它表示「这条已不归本次领取所有」（租约到期被别的实例重新领取，或已终结）：
// Runner 按已处置对待，不再重试也不报错。
var ErrFenceLost = errors.New("workq: item is no longer held by this claim")

// ErrSettled Handler 返回它表示这条已由自己处置完毕（例如按精确时刻重排到以后），Runner 不再落账。
var ErrSettled = errors.New("workq: item settled by the handler")

// PermanentError 不可能成功的失败（对象已不存在、配置不对）：不重试，直接放弃。Policy.Permanent 未设置时
// 以它判定；各域有自己的判定口径（如 Kratos 4xx）时设置 Policy.Permanent。
type PermanentError struct {
	Msg string
	Err error
}

func (e *PermanentError) Error() string {
	if e.Err != nil {
		return e.Msg + ": " + e.Err.Error()
	}
	return e.Msg
}

func (e *PermanentError) Unwrap() error { return e.Err }

// Permanent 构造一个永久失败。
func Permanent(format string, a ...any) error {
	return &PermanentError{Msg: fmt.Sprintf(format, a...)}
}

// IsPermanent 报告 err 是否为 PermanentError（缺省的永久失败判定）。
func IsPermanent(err error) bool {
	var pe *PermanentError
	return errors.As(err, &pe)
}

// Store 队列的存储操作。四个写操作都须以围栏判定（仍是待处理且尝试次数 / 租约等于领取时的值），
// 未命中返回 ErrFenceLost 或当作空操作；时间一律取数据库时钟。
type Store[T any] interface {
	// Claim 领取至多 limit 条到期的待处理条目，并把它们的下次可领取时间推后 lease（尝试次数 +1）。
	Claim(ctx context.Context, limit int, lease time.Duration) ([]T, error)
	// Done 处理成功，置为已完成。
	Done(ctx context.Context, item T) error
	// Drop 放弃（永久失败或重试耗尽），置为失败并记下原因。
	Drop(ctx context.Context, item T, reason string) error
	// Retry 暂时性失败：记下原因，下次可领取时间推到 backoff 之后（backoff 为 0 即立刻可被重领）。
	Retry(ctx context.Context, item T, backoff time.Duration, reason string) error
}

// Renewer 可选：续租。Policy.Renew 为真时，顺序处理的第二条起先续租再执行，续租未命中（已被别的实例领走）
// 就跳过它。
type Renewer[T any] interface {
	Renew(ctx context.Context, item T, lease time.Duration) (bool, error)
}

// Releaser 可选：停机或数据库不可用时把还没处理的条目放回队列（不计本次尝试）。未实现时用
// Retry(item, 0, "") 代替（下次可领取时间拉回现在；尝试次数仍计）。
type Releaser[T any] interface {
	Release(ctx context.Context, item T) error
}

// Finisher 处理成功后的落账动作；Handler 返回 nil 表示用 Store.Done。需要随终态一起提交别的写入
// （时间线、评论）的处理器返回自己的落账函数。它在不受停机取消的 ctx 下调用（带 FinishTimeout）。
type Finisher func(ctx context.Context) error

// Handler 处理一条。返回：
//   - (f, nil)：成功，用 f（nil 则 Store.Done）落账；
//   - (nil, ErrSettled)：已自行处置，不落账；
//   - (nil, err)：失败——Policy.Permanent(err) 为真或尝试次数已到上限则 Drop，否则 Retry；
//     ctx 已取消（停机）时不算失败，这条连同后面的一起放回。
type Handler[T any] func(ctx context.Context, item T) (Finisher, error)

// Policy 一个队列的处理策略。Attempts 与 MaxAttempts 必填。
type Policy[T any] struct {
	// Name 日志里的队列名（建议与循环名一致）。
	Name string
	// Batch 一轮领取的条数；Lease 领取后的租约（处理一批的最长时间要在租约之内，否则开 Renew）。
	Batch int
	Lease time.Duration
	// Concurrency 一批内并发处理的条数；≤1 顺序处理。并发时不续租。
	Concurrency int
	// Renew 顺序处理时第二条起先续租（Store 须实现 Renewer）。
	Renew bool
	// Attempts 条目领取时的尝试次数（领取已 +1）。
	Attempts func(item T) int32
	// MaxAttempts 尝试次数上限：失败时次数已达上限即放弃。
	MaxAttempts func(item T) int32
	// CrashLimit 领取次数超过它却还是待处理（前几次都没走到落账）就不再执行、直接放弃；nil 取 MaxAttempts。
	CrashLimit func(item T) int32
	// Permanent 失败是否不可能成功；nil 取 IsPermanent。
	Permanent func(err error) bool
	// Backoff 第 attempts 次失败后的等待；nil 取 30s × 2^(attempts-1)，封顶 30 分钟。
	Backoff func(attempts int32) time.Duration
	// Reason 记入存储的失败原因；nil 取错误文本截断到 500 字节。
	Reason func(item T, err error) string
	// OverClaimedReason 超过 CrashLimit 时的放弃原因；空取 DefaultOverClaimedReason。
	OverClaimedReason string
	// FinishTimeout 落账（Done / Drop / Retry / Release）的独立超时；0 取 10 秒。
	FinishTimeout time.Duration
	// Logger 日志；nil 丢弃。Attrs 给一条的日志属性（如 id、kind）。
	Logger *slog.Logger
	Attrs  func(item T) []any
}

// Runner 租约批处理器。一轮（Run）：领取一批 → 逐条处理并落账 → 停机或数据库不可用时把没处理的放回。
//
// 处理一条的规则（handle）：
//  1. 领取次数超过 CrashLimit：不执行，Drop（OverClaimedReason）。
//  2. 执行成功：Finisher / Done 落账；落账未命中围栏（ErrFenceLost）按已处置对待。落账失败（数据库故障）
//     按一次暂时性失败处理——外部效果已经发生，等退避期再重做（幂等由处理器保证），不丢掉也不立刻重领。
//  3. 执行失败且 ctx 已取消（停机）：不算失败，这条与后面的一起放回（Release / Retry 0）。
//  4. 永久失败或尝试次数已到上限：Drop；否则 Retry(Backoff(attempts))。
//  5. Drop / Retry 本身失败：数据库已不可用，这一批停下，剩下的放回，错误返回给循环（退避重试）。
//
// 返回已处置（落账或已自行处置）的条数；error 只代表领取不了或这一批中途停下。
type Runner[T any] struct {
	store  Store[T]
	handle Handler[T]
	p      Policy[T]
	log    *slog.Logger
}

// New 构造 Runner；Attempts / MaxAttempts 缺失、Renew 却没实现 Renewer 时报错（装配期发现）。
func New[T any](store Store[T], handle Handler[T], p Policy[T]) (*Runner[T], error) {
	if store == nil || handle == nil {
		return nil, errors.New("workq: store and handler are required")
	}
	if p.Attempts == nil || p.MaxAttempts == nil {
		return nil, fmt.Errorf("workq %s: Attempts and MaxAttempts are required", p.Name)
	}
	if p.Renew {
		if _, ok := store.(Renewer[T]); !ok {
			return nil, fmt.Errorf("workq %s: Renew requires the store to implement Renewer", p.Name)
		}
	}
	if p.Batch <= 0 {
		p.Batch = 1
	}
	if p.FinishTimeout <= 0 {
		p.FinishTimeout = defaultFinishTimeout
	}
	if p.OverClaimedReason == "" {
		p.OverClaimedReason = DefaultOverClaimedReason
	}
	log := p.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Runner[T]{store: store, handle: handle, p: p, log: log}, nil
}

// MustNew 同 New，装配错误直接 panic（只在构造函数里用）。
func MustNew[T any](store Store[T], handle Handler[T], p Policy[T]) *Runner[T] {
	r, err := New(store, handle, p)
	if err != nil {
		panic(err)
	}
	return r
}

// Run 领取并处理一批。
func (r *Runner[T]) Run(ctx context.Context) (int, error) {
	items, err := r.store.Claim(ctx, r.p.Batch, r.p.Lease)
	if err != nil {
		return 0, err
	}
	return r.RunClaimed(ctx, items)
}

// RunClaimed 处理一批已经领取到的条目（领取语句有额外参数的队列自己领取后交给它）。
func (r *Runner[T]) RunClaimed(ctx context.Context, items []T) (int, error) {
	if len(items) == 0 {
		return 0, nil
	}
	if r.p.Concurrency > 1 {
		return r.runParallel(ctx, items)
	}
	return r.runSequential(ctx, items)
}

func (r *Runner[T]) runSequential(ctx context.Context, items []T) (int, error) {
	renewer, _ := r.store.(Renewer[T])
	done := 0
	for i, it := range items {
		if ctx.Err() != nil {
			r.release(ctx, items[i:])
			return done, ctx.Err()
		}
		if r.p.Renew && i > 0 {
			// 同批靠后的条目开始前先续租：前面的可能已耗掉大半租约，不续租的话执行中途租约到期，别的实例
			// 会重新领取并与本实例同时执行同一条。续租出错（数据库故障或正在停机）时不知道租约还在不在：
			// 这一批停下、连同后面的一起放回，而不是悄悄跳过让它占着租约等到期。
			ok, err := renewer.Renew(ctx, it, r.p.Lease)
			if err != nil {
				r.release(ctx, items[i:])
				return done, fmt.Errorf("%s: renew lease: %w", r.p.Name, err)
			}
			if !ok {
				r.log.WarnContext(ctx, "work item lease lost before execution, skipping", r.attrs(it)...)
				record(ctx, r.p.Name, OutcomeSkipped)
				continue
			}
		}
		if err := r.handleOne(ctx, it); err != nil {
			r.release(ctx, items[i:])
			return done, err
		}
		done++
	}
	return done, nil
}

// runParallel 一批内至多 Concurrency 条同时处理。某一条让整批停下（停机、落账失败）后不再开始新的，
// 还没开始的放回；已开始的跑完。
func (r *Runner[T]) runParallel(ctx context.Context, items []T) (int, error) {
	var (
		mu      sync.Mutex
		wg      sync.WaitGroup
		stopErr error
		done    int
		held    []T
		// interrupted 在途时被停机打断的条目（goroutine 里写，受 mu 保护；held 只在本 goroutine 里写）。
		interrupted []T
	)
	sem := make(chan struct{}, r.p.Concurrency)
	for _, it := range items {
		mu.Lock()
		stopped := stopErr != nil
		mu.Unlock()
		if stopped || ctx.Err() != nil {
			held = append(held, it)
			continue
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			held = append(held, it)
			continue
		}
		wg.Add(1)
		go func(it T) {
			defer wg.Done()
			defer func() { <-sem }()
			err := r.handleOne(ctx, it)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				if stopErr == nil {
					stopErr = err
				}
				if ctx.Err() != nil {
					// 被停机打断的在途条目同样放回（与顺序模式一致）：否则它占着租约到期，这次尝试也白白计数。
					interrupted = append(interrupted, it)
				}
				return
			}
			done++
		}(it)
	}
	wg.Wait()
	held = append(held, interrupted...)
	if len(held) > 0 {
		r.release(ctx, held)
	}
	if stopErr == nil && ctx.Err() != nil && len(held) > 0 {
		stopErr = ctx.Err()
	}
	return done, stopErr
}

// handleOne 处理一条并落账。返回 error 只在这一批必须停下时（停机、数据库不可用）。
func (r *Runner[T]) handleOne(ctx context.Context, it T) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			// 一条坏数据不带走整个进程：按暂时性失败落账（退避后重做），原文与调用栈只进日志。
			r.log.ErrorContext(ctx, "work item handler panicked", append(r.attrs(it), "panic", rec, "stack", string(debug.Stack()))...)
			err = r.settleFailure(ctx, it, fmt.Errorf("handler panicked: %v", rec))
		}
	}()
	attempts := r.p.Attempts(it)
	if attempts > r.crashLimit(it) {
		r.log.ErrorContext(ctx, "work item given up: every attempt was interrupted", append(r.attrs(it), "attempts", attempts)...)
		fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.p.FinishTimeout)
		defer cancel()
		return r.settled(ctx, OutcomeDropped, r.store.Drop(fctx, it, r.p.OverClaimedReason))
	}
	finish, herr := r.handle(ctx, it)
	if errors.Is(herr, ErrSettled) {
		record(ctx, r.p.Name, OutcomeSkipped)
		return nil
	}
	if herr != nil && ctx.Err() != nil {
		// 正在停机：执行被取消，不记失败（否则每次停机都消耗一次尝试，恰逢最后一次还会被直接丢弃）。
		return ctx.Err()
	}
	if herr == nil {
		fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.p.FinishTimeout)
		defer cancel()
		var ferr error
		if finish != nil {
			ferr = finish(fctx)
		} else {
			ferr = r.store.Done(fctx, it)
		}
		if ferr == nil || errors.Is(ferr, ErrFenceLost) {
			record(ctx, r.p.Name, OutcomeDone)
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// 落账失败（数据库不可用等）：外部效果已经发生，按一次失败处理——退避到期后重做（处理器幂等）。
		r.log.WarnContext(ctx, "work item could not be recorded, will retry", append(r.attrs(it), "error", ferr)...)
		herr = ferr
	}
	return r.settleFailure(ctx, it, herr)
}

// settleFailure 失败落账：永久失败或尝试耗尽则放弃，否则退避重试。
func (r *Runner[T]) settleFailure(ctx context.Context, it T, cause error) error {
	attempts := r.p.Attempts(it)
	reason := r.reason(it, cause)
	// 落账不随停机取消：外部调用已经发生，结果要记下来。
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.p.FinishTimeout)
	defer cancel()
	if !r.permanent(cause) && attempts < r.p.MaxAttempts(it) {
		r.log.WarnContext(ctx, "work item failed, will retry after backoff", append(r.attrs(it), "attempts", attempts, "error", cause)...)
		return r.settled(ctx, OutcomeRetried, r.store.Retry(fctx, it, r.backoff(attempts), reason))
	}
	r.log.ErrorContext(ctx, "work item given up", append(r.attrs(it), "attempts", attempts, "error", cause)...)
	return r.settled(ctx, OutcomeDropped, r.store.Drop(fctx, it, reason))
}

// release 把这一批里还没处理（或被停机打断）的条目放回队列。不受停机取消影响，整批共用一个超时；
// 放回失败的保持原租约，到期后自然可以被重领。
func (r *Runner[T]) release(ctx context.Context, items []T) {
	if len(items) == 0 {
		return
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.p.FinishTimeout)
	defer cancel()
	releaser, hasRelease := r.store.(Releaser[T])
	for _, it := range items {
		var err error
		if hasRelease {
			err = releaser.Release(rctx, it)
		} else {
			err = r.store.Retry(rctx, it, 0, "")
		}
		if err != nil && !errors.Is(err, ErrFenceLost) {
			r.log.WarnContext(ctx, "work item lease not released, it will expire", append(r.attrs(it), "error", err)...)
			continue
		}
		record(ctx, r.p.Name, OutcomeReleased)
	}
}

// settled 落账的结果：成功（含围栏丢失）记一次处置并返回 nil；失败包装后返回（这一批停下）。
func (r *Runner[T]) settled(ctx context.Context, outcome Outcome, err error) error {
	if err := r.finishErr(err); err != nil {
		return err
	}
	record(ctx, r.p.Name, outcome)
	return nil
}

func (r *Runner[T]) finishErr(err error) error {
	if err == nil || errors.Is(err, ErrFenceLost) {
		return nil
	}
	return fmt.Errorf("%s: record outcome: %w", r.p.Name, err)
}

func (r *Runner[T]) crashLimit(it T) int32 {
	if r.p.CrashLimit != nil {
		return r.p.CrashLimit(it)
	}
	return r.p.MaxAttempts(it)
}

func (r *Runner[T]) permanent(err error) bool {
	if r.p.Permanent != nil {
		return r.p.Permanent(err)
	}
	return IsPermanent(err)
}

func (r *Runner[T]) backoff(attempts int32) time.Duration {
	if r.p.Backoff != nil {
		return r.p.Backoff(attempts)
	}
	return Backoff(attempts, defaultBackoffBase, defaultBackoffMax)
}

func (r *Runner[T]) reason(it T, err error) string {
	if r.p.Reason != nil {
		return r.p.Reason(it, err)
	}
	return Truncate(err.Error(), defaultReasonBytes)
}

func (r *Runner[T]) attrs(it T) []any {
	attrs := []any{"queue", r.p.Name}
	if r.p.Attrs != nil {
		attrs = append(attrs, r.p.Attrs(it)...)
	}
	return attrs
}

// Backoff 第 attempts 次失败后的等待：base × 2^(attempts-1)，封顶 maxWait。
func Backoff(attempts int32, base, maxWait time.Duration) time.Duration {
	d := base
	for i := int32(1); i < attempts && d < maxWait; i++ {
		d *= 2
	}
	return min(d, maxWait)
}

// Truncate 把 s 截到至多 n 字节，不切断 UTF-8 字符。
func Truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	cut := n
	for cut > 0 && s[cut]&0xC0 == 0x80 {
		cut--
	}
	return s[:cut]
}
