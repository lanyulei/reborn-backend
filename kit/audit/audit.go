// Package audit 追加式审计日志的异步缓冲：请求路径上只往有界队列里放一条记录，后台按批写入 Sink
// （数据库 / 文件 / 总线），写不动时丢弃并计数而不是拖慢请求。适合「每个写操作记一行」这类量大、
// 允许极端情况下丢失、但绝不能阻塞业务的审计。
//
// 不适合必须与业务同事务落账的审计（那类直接在用例事务里写表）。
package audit

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

// Sink 批量落账。实现负责自己的超时；返回错误只记日志（这一批丢弃，不重试：审计缓冲不是队列）。
type Sink[T any] interface {
	WriteBatch(ctx context.Context, entries []T) error
}

// SinkFunc 函数形式的 Sink。
type SinkFunc[T any] func(ctx context.Context, entries []T) error

// WriteBatch implements Sink.
func (f SinkFunc[T]) WriteBatch(ctx context.Context, entries []T) error { return f(ctx, entries) }

// Options 缓冲参数；零值取缺省。
type Options struct {
	// Queue 队列容量（条），满了就丢；缺省 4096。
	Queue int
	// Batch 单批上限；缺省 200。
	Batch int
	// FlushInterval 没凑满一批也最多等这么久；缺省 500ms。
	FlushInterval time.Duration
	// WriteTimeout 单批写入上界；缺省 5s。
	WriteTimeout time.Duration
	// Logger 丢弃 / 写失败的日志；nil = slog.Default。
	Logger *slog.Logger
	// Name 日志与指标里的名字。
	Name string
}

// Buffer 异步批量缓冲。
type Buffer[T any] struct {
	sink    Sink[T]
	opts    Options
	queue   chan T
	dropped atomic.Int64
	failed  atomic.Int64
	written atomic.Int64

	// mu 让「检查 closed + 入队」成为临界区：Close 持写锁置位后才通知 run 收尾，不会有记录在 run 退出后才进队列。
	mu        sync.RWMutex
	closing   bool
	closeOnce sync.Once
	closed    chan struct{}
	done      chan struct{}
	lastWarn  atomic.Int64
}

// ErrClosed 缓冲已关闭。
var ErrClosed = errors.New("audit: buffer closed")

// New 启动缓冲（后台 goroutine 随之启动；Close 停止）。
func New[T any](sink Sink[T], opts Options) *Buffer[T] {
	if opts.Queue <= 0 {
		opts.Queue = 4096
	}
	if opts.Batch <= 0 {
		opts.Batch = 200
	}
	if opts.FlushInterval <= 0 {
		opts.FlushInterval = 500 * time.Millisecond
	}
	if opts.WriteTimeout <= 0 {
		opts.WriteTimeout = 5 * time.Second
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Name == "" {
		opts.Name = "audit"
	}
	b := &Buffer[T]{sink: sink, opts: opts, queue: make(chan T, opts.Queue), closed: make(chan struct{}), done: make(chan struct{})}
	go b.run()
	return b
}

// Record 入队一条记录；队列满或已关闭时丢弃（计数 + 限频 WARN），从不阻塞。
func (b *Buffer[T]) Record(entry T) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closing {
		b.drop("buffer closed")
		return
	}
	select {
	case b.queue <- entry:
	default:
		b.drop("queue full")
	}
}

// Close 停止接收并把队列里剩下的写完（受 ctx 约束）。幂等。
func (b *Buffer[T]) Close(ctx context.Context) error {
	b.closeOnce.Do(func() {
		b.mu.Lock()
		b.closing = true
		b.mu.Unlock()
		close(b.closed)
	})
	select {
	case <-b.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Stats 计数：已写、丢弃、写失败（条）。
func (b *Buffer[T]) Stats() (written, dropped, failed int64) {
	return b.written.Load(), b.dropped.Load(), b.failed.Load()
}

func (b *Buffer[T]) drop(reason string) {
	n := b.dropped.Add(1)
	now := time.Now().Unix()
	last := b.lastWarn.Load()
	if now-last >= 60 && b.lastWarn.CompareAndSwap(last, now) {
		b.opts.Logger.Warn("audit entries dropped", "name", b.opts.Name, "reason", reason, "dropped_total", n)
	}
}

func (b *Buffer[T]) run() {
	defer close(b.done)
	ticker := time.NewTicker(b.opts.FlushInterval)
	defer ticker.Stop()
	batch := make([]T, 0, b.opts.Batch)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), b.opts.WriteTimeout)
		err := b.sink.WriteBatch(ctx, batch)
		cancel()
		if err != nil {
			b.failed.Add(int64(len(batch)))
			b.opts.Logger.Error("audit batch write failed; entries lost", "name", b.opts.Name, "count", len(batch), "error", err)
		} else {
			b.written.Add(int64(len(batch)))
		}
		batch = batch[:0]
	}
	for {
		select {
		case e := <-b.queue:
			batch = append(batch, e)
			if len(batch) >= b.opts.Batch {
				flush()
			}
		case <-ticker.C:
			flush()
		case <-b.closed:
			// 停机：把队列里剩下的全部写完再退出。
			for {
				select {
				case e := <-b.queue:
					batch = append(batch, e)
					if len(batch) >= b.opts.Batch {
						flush()
					}
				default:
					flush()
					return
				}
			}
		}
	}
}
