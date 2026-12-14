// Package loop 把一个"处理一批、返回条数"的函数包装为 kratos 托管的后台循环
// （transport.Server）：忙则连续、闲则按周期轮询、出错指数退避、迭代里的 panic 兜住当作一次失败。
// 停机口径（notify/AGENTS.md 13.7「处理完在途 → 退出」）：Stop 只关闭准入（不再开始新迭代），在途迭代
// 继续在**不受 Stop 取消的 ctx** 上跑完——一批里已经发出去的消息必须落账，否则行停在处理中直到
// 租约到期被回收重发；Stop ctx 超时才硬中止在途迭代（abort），作为最后兜底。
// 无裸 goroutine：每个循环恰一个 goroutine，由 kratos App 生命周期管理。
// 另提供 Leader：持 PG advisory lock 者执行，未持锁实例每 tick 尝试获取。
package loop

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"github.com/lanyulei/reborn/backend/kit/probe"
)

// Recorder 每轮迭代回调（指标钩子）；nil 安全。
type Recorder interface {
	Record(ctx context.Context, loop string, items int, err error)
}

// 退避参数：出错后 interval × 2^min(failures,5)，封顶 30s。
const (
	defaultInterval = 200 * time.Millisecond
	maxBackoff      = 30 * time.Second
	maxBackoffShift = 5
	// abortGrace 硬中止后再等在途迭代退出的时限。
	abortGrace = 2 * time.Second
)

// Loop 周期循环：fn 返回处理条数；>0 立即进入下一轮（忙），否则等待 interval。
type Loop struct {
	name     string
	interval time.Duration
	fn       func(ctx context.Context) (int, error)
	log      *slog.Logger
	rec      Recorder
	// maxBackoff 失败退避的上限；0 = 包级缺省（maxBackoff）。见 WithMaxBackoff。
	maxBackoff time.Duration

	mu     sync.Mutex
	cancel context.CancelFunc // 关闭准入：不再开始新迭代
	abort  context.CancelFunc // 硬中止在途迭代（仅 Stop 超时后）
	done   chan struct{}
	// stopped Stop 已到达：Start 之后再来的 Stop 经 cancel 生效；先于 Start 到达的 Stop 靠它让 Start 立即返回。
	// kratos 对全部 Server 并发 Start / Stop：某个 Server 的 Start 立即失败（端口占用）时其余 Server 的 Stop 可能
	// 赶在 Start 之前——不记下来的话 Start 随后建好 ctx 永远轮询，app.Run 卡死。
	stopped bool
}

// New new a Loop（interval ≤0 取 200ms）。
func New(name string, interval time.Duration, log *slog.Logger, rec Recorder, fn func(ctx context.Context) (int, error)) *Loop {
	if interval <= 0 {
		interval = defaultInterval
	}
	return &Loop{name: name, interval: interval, fn: fn, log: log, rec: rec}
}

// WithMaxBackoff 设置失败退避的上限（Start 之前调用），返回自身。心跳、续租这类「必须在某个期限内成功一次」
// 的循环用它把退避压在期限之内：缺省的指数退避在连续失败几次后会超过期限，数据库恢复了循环却还在等。
func (l *Loop) WithMaxBackoff(d time.Duration) *Loop {
	l.maxBackoff = d
	return l
}

// Name 循环名。
func (l *Loop) Name() string { return l.name }

// Start implements transport.Server：阻塞运行直至 Stop。Stop 已先到达则立即返回。
func (l *Loop) Start(ctx context.Context) error {
	l.mu.Lock()
	if l.stopped {
		l.mu.Unlock()
		return nil
	}
	base := context.WithoutCancel(ctx)
	admit, cancel := context.WithCancel(base)
	run, abort := context.WithCancel(base)
	l.cancel, l.abort, l.done = cancel, abort, make(chan struct{})
	done := l.done
	l.mu.Unlock()
	defer close(done)
	defer abort()
	l.log.Info("worker loop started", "loop", l.name, "interval", l.interval)
	failures := 0
	for {
		n, err := l.run(run)
		if l.rec != nil {
			l.rec.Record(run, l.name, n, err)
		}
		wait := l.interval
		if err != nil {
			if admit.Err() != nil || run.Err() != nil {
				return nil
			}
			failures++
			limit := maxBackoff
			if l.maxBackoff > 0 {
				limit = l.maxBackoff
			}
			wait = min(l.interval*time.Duration(1<<min(failures, maxBackoffShift)), limit)
			l.log.ErrorContext(run, "worker loop iteration failed", "loop", l.name, "error", err, "retry_in", wait)
		} else {
			failures = 0
			if n > 0 {
				wait = 0
			}
		}
		if wait == 0 {
			if admit.Err() != nil {
				return nil
			}
			continue
		}
		select {
		case <-admit.Done():
			return nil
		case <-time.After(wait):
		}
	}
}

// run 执行一次迭代。迭代里的 panic 在这里兜住并转成错误（带调用栈记日志），与普通失败一样进入退避重试：
// 一条让用例 panic 的数据不应该带着整个进程——以及同进程的全部接口与其它循环——一起退出。
func (l *Loop) run(ctx context.Context) (n int, err error) {
	defer func() {
		if r := recover(); r != nil {
			l.log.ErrorContext(ctx, "worker loop iteration panicked", "loop", l.name, "panic", r, "stack", string(debug.Stack()))
			n, err = 0, fmt.Errorf("loop %s panicked: %v", l.name, r)
		}
	}()
	return l.fn(ctx)
}

// Stop implements transport.Server：关闭准入并等待在途迭代自然完成；ctx 超时才硬中止在途迭代
// （再给 abortGrace 退出时限）。幂等；先于 Start 到达时记下来，让之后的 Start 立即返回。
func (l *Loop) Stop(ctx context.Context) error {
	l.mu.Lock()
	cancel, abort, done := l.cancel, l.abort, l.done
	l.stopped = true
	l.mu.Unlock()
	if cancel == nil {
		return nil
	}
	cancel()
	select {
	case <-done:
	case <-ctx.Done():
		l.log.Warn("worker loop drain timed out, aborting in-flight iteration", "loop", l.name)
		abort()
		select {
		case <-done:
		case <-time.After(abortGrace):
			l.log.Error("worker loop did not exit after abort", "loop", l.name)
		}
	}
	l.log.Info("worker loop stopped", "loop", l.name)
	return nil
}

// Locker 分布式互斥（PG advisory lock，专用连接会话级持有）。
type Locker interface {
	// TryLock 非阻塞尝试；ok=false 表示他人持有。release 释放锁与连接。
	TryLock(ctx context.Context, key string) (release func(), ok bool, err error)
}

// LockProbe 持锁连接的健康探针槽位（定义在 kit/probe；这里保留名字给既有调用方）。
type LockProbe = probe.LockProbe

// WithLockProbe 返回携带探针槽位的 ctx（= probe.WithLock）。
func WithLockProbe(ctx context.Context, p *LockProbe) context.Context { return probe.WithLock(ctx, p) }

// LockProbeFromContext 取出探针槽位；未携带返回 nil（= probe.LockFromContext）。
func LockProbeFromContext(ctx context.Context) *LockProbe { return probe.LockFromContext(ctx) }

// lockCheckTimeout 单次持锁连接探活的超时。
const lockCheckTimeout = 3 * time.Second

// Leader 选主执行器：持锁者执行 fn；未持锁则每次调用尝试获取；持锁后由专用连接
// 保持会话，每次执行前探活该连接——连接断即失主（PG 已随会话释放锁，他人可能
// 已接任），本实例放弃领导权并重新竞争；fn 出错或 ctx 已结束同样释放并重新竞争。
// 非并发安全：由单个 Loop 驱动。
type Leader struct {
	key     string
	locker  Locker
	log     *slog.Logger
	release func()
	check   func(ctx context.Context) error
	held    bool
}

// NewLeader new a Leader.
func NewLeader(key string, locker Locker, log *slog.Logger) *Leader {
	return &Leader{key: key, locker: locker, log: log}
}

// Run 尝试以主身份执行 fn；未持锁返回 (0, nil)。
func (ld *Leader) Run(ctx context.Context, fn func(ctx context.Context) (int, error)) (int, error) {
	if ld.held && ld.check != nil {
		cctx, cancel := context.WithTimeout(ctx, lockCheckTimeout)
		err := ld.check(cctx)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				ld.Release()
				return 0, ctx.Err()
			}
			ld.log.Warn("leader lock connection lost, dropping leadership", "key", ld.key, "error", err)
			ld.Release()
		}
	}
	if !ld.held {
		p := &LockProbe{}
		release, ok, err := ld.locker.TryLock(WithLockProbe(ctx, p), ld.key)
		if err != nil {
			return 0, err
		}
		if !ok {
			return 0, nil
		}
		ld.release, ld.check, ld.held = release, p.Check, true
		ld.log.Info("leader lock acquired", "key", ld.key)
	}
	n, err := fn(ctx)
	if err != nil || ctx.Err() != nil {
		// 任一错误都放弃领导权（可能是连接断），下轮重新竞争；fn 自身幂等。ctx 结束（硬中止）同样释放。
		ld.Release()
	}
	return n, err
}

// Release 释放锁（幂等）。
func (ld *Leader) Release() {
	if ld.held && ld.release != nil {
		ld.release()
		ld.log.Info("leader lock released", "key", ld.key)
	}
	ld.held, ld.release, ld.check = false, nil, nil
}
