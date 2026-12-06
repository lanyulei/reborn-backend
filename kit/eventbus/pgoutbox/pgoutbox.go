// Package pgoutbox 事件发件箱的 PostgreSQL 实现（仅 data / worker 层）：
//   - Store：把一张发件箱表接成 kit/workq.Store（领取 / 已发布 / 放弃 / 重试都走 kit/dbx.LeaseQueue 的围栏语句）；
//   - NewRelay：发件箱 → 总线的 relay 循环（kit/workq.Runner），每个发布服务一条，多副本安全。
//
// 表结构不限于标准发件箱：Select / Scan 可以把任何带 status / attempts / next_time 列的表当作发件箱
// （监控引擎的自监控事件表就是这样接入的），只要能从一行拼出一条 Event。
package pgoutbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/loop"
	"github.com/lanyulei/reborn/backend/kit/workq"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// relay 参数。
const (
	relayBatch       = 200
	relayLease       = time.Minute
	relayMaxAttempts = 1 << 20 // 发布失败不按次数放弃（NATS 恢复后要补发），只按退避重试
	relayBackoffBase = 2 * time.Second
	relayBackoffMax  = 30 * time.Second
)

// Row 发件箱的一行（领取后在内存里的形态）。
type Row struct {
	Event    *eventbus.Event
	Attempts int32
}

// Store 一张发件箱表。
type Store struct {
	pool  *pgxpool.Pool
	queue dbx.LeaseQueue
	// sel RETURNING 的列（以 t. 引用表），scan 把它们拼成事件。
	sel  string
	scan func(row pgx.CollectableRow) (*Row, error)
	// published 发布成功后写入的状态（标准表为 eventbus.OutboxPublished；兼作发件箱的业务表可另定）。
	published int32
}

// Standard 标准发件箱表（结构见 kit/eventbus/sql.go）。
func Standard(pool *pgxpool.Pool, table string) *Store {
	return &Store{
		pool:      pool,
		queue:     dbx.LeaseQueue{Table: table, Pending: eventbus.OutboxPending, DoneCol: "publish_time", OrderCol: "event_time"},
		published: eventbus.OutboxPublished,
		sel:       "t.id::text, t.producer, t.topic, t.key, t.trace_id, t.payload, t.event_time, t.attempts",
		scan: func(row pgx.CollectableRow) (*Row, error) {
			var r Row
			ev := &eventbus.Event{Version: eventbus.SchemaVersion}
			var payload []byte
			if err := row.Scan(&ev.ID, &ev.Producer, &ev.Topic, &ev.Key, &ev.TraceID, &payload, &ev.Time, &r.Attempts); err != nil {
				return nil, err
			}
			ev.Payload = payload
			r.Event = ev
			return &r, nil
		},
	}
}

// Custom 把别的表当作发件箱：queue 给出表名、待发布状态与列名映射，published 给出发布成功后的状态，
// sel / scan 给出怎么从一行拼事件（scan 须填 Row.Attempts）。
func Custom(pool *pgxpool.Pool, queue dbx.LeaseQueue, published int32, sel string, scan func(row pgx.CollectableRow) (*Row, error)) *Store {
	return &Store{pool: pool, queue: queue, published: published, sel: sel, scan: scan}
}

// Claim implements workq.Store.
func (s *Store) Claim(ctx context.Context, limit int, lease time.Duration) ([]*Row, error) {
	rows, err := s.queue.Claim(ctx, s.pool, limit, lease, s.sel, "")
	if err != nil {
		return nil, fmt.Errorf("claim %s: %w", s.queue.Table, err)
	}
	out, err := pgx.CollectRows(rows, s.scan)
	if err != nil {
		return nil, fmt.Errorf("scan %s: %w", s.queue.Table, err)
	}
	return out, nil
}

// Done implements workq.Store：已发布。
func (s *Store) Done(ctx context.Context, r *Row) error {
	_, err := s.queue.Finish(ctx, s.pool, r.Event.ID, r.Attempts, s.published, "")
	return err
}

// Drop implements workq.Store：放弃（只有事件本身不合法时才会走到这里）。
func (s *Store) Drop(ctx context.Context, r *Row, reason string) error {
	_, err := s.queue.Finish(ctx, s.pool, r.Event.ID, r.Attempts, eventbus.OutboxGivenUp, reason)
	return err
}

// Retry implements workq.Store.
func (s *Store) Retry(ctx context.Context, r *Row, backoff time.Duration, reason string) error {
	return s.queue.Retry(ctx, s.pool, r.Event.ID, r.Attempts, backoff, reason)
}

// Publisher relay 用的发布面（natsbus.Bus 满足）。
type Publisher interface {
	Publish(ctx context.Context, ev *eventbus.Event) error
}

// RelayOptions relay 的可选项。
type RelayOptions struct {
	// Ordered 保序：选主单实例执行（内部包 kit/loop.Leader），一批按事件时间 / id 排好序逐条发布，某条发布失败就停在它
	// 那里——它与后面的放回、整条流在退避期内不再领取（失败的那条不被越过，期间新入箱的也排在它后面）——
	// 同一对象的先后事件（「不可用」→「已恢复」）按写入顺序到达总线。
	// 为假时多实例并发 relay，失败的条目单独退避、其余照发；只有消费者对顺序没有要求（每条事件自含完整状态）时才用。
	// 保序要求发件箱的 LeaseQueue 设了 OrderCol（入箱 / 事件时间列，Standard 表是 event_time）：按 next_time 领取的话，
	// 发布失败放回的旧事件 next_time 会被推到放回时刻，积压时更早入箱的新事件会越过它。
	Ordered bool
	// Locker / LockKey 保序时的选主锁（Ordered 为真时必填；LockKey 在同一数据库内须唯一，如 "monitor:event-relay"）。
	Locker  loop.Locker
	LockKey string
}

// NewRelay 构造发件箱 → 总线的 relay 循环（返回值交给 kit/loop.New 托管）。发布失败不按次数放弃：NATS 不可用期间
// 事件留在发件箱按退避重试，恢复后补发；只有信封本身不合法（Validate 不过）才放弃。
func NewRelay(name string, store *Store, pub Publisher, log *slog.Logger, o RelayOptions) (func(ctx context.Context) (int, error), error) {
	if o.Ordered && (o.Locker == nil || o.LockKey == "") {
		return nil, fmt.Errorf("pgoutbox %s: Ordered relay requires Locker and LockKey", name)
	}
	if o.Ordered && store.queue.OrderCol == "" {
		return nil, fmt.Errorf("pgoutbox %s: Ordered relay requires the outbox LeaseQueue to set OrderCol (the event / enqueue time column)", name)
	}
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	// 保序时由处理器调用：让这一批停在失败的那条（Runner 把它与后面的放回），并记下它的尝试次数算退避。
	var (
		halt           func(error)
		failedAttempts int32
	)
	handle := func(ctx context.Context, r *Row) (workq.Finisher, error) {
		if err := r.Event.Validate(); err != nil {
			return nil, &workq.PermanentError{Msg: err.Error()}
		}
		err := pub.Publish(ctx, r.Event)
		if err != nil && o.Ordered && ctx.Err() == nil {
			failedAttempts = r.Attempts
			halt(err)
		}
		return nil, err
	}
	runner, err := workq.New[*Row](store, handle, workq.Policy[*Row]{
		Name: name, Batch: relayBatch, Lease: relayLease,
		Attempts:    func(r *Row) int32 { return r.Attempts },
		MaxAttempts: func(*Row) int32 { return relayMaxAttempts },
		CrashLimit:  func(*Row) int32 { return relayMaxAttempts },
		Backoff:     func(attempts int32) time.Duration { return workq.Backoff(attempts, relayBackoffBase, relayBackoffMax) },
		Logger:      log,
		Attrs:       func(r *Row) []any { return []any{"event", r.Event.ID, "topic", r.Event.Topic} },
	})
	if err != nil {
		return nil, err
	}
	if !o.Ordered {
		return runner.Run, nil
	}
	leader := loop.NewLeader(o.LockKey, o.Locker, log)
	var holdUntil time.Time // 发布失败后整条流的退避截止（领导者进程内；换了领导者就立即重试）
	return func(ctx context.Context) (int, error) {
		return leader.Run(ctx, func(ctx context.Context) (int, error) {
			if time.Now().Before(holdUntil) {
				return 0, nil
			}
			items, err := store.Claim(ctx, relayBatch, relayLease)
			if err != nil {
				return 0, err
			}
			// 领取语句的 RETURNING 不保证顺序：按事件时间、再按 id（UUIDv7，时间有序）排成入箱顺序。
			slices.SortFunc(items, func(a, b *Row) int {
				if c := a.Event.Time.Compare(b.Event.Time); c != 0 {
					return c
				}
				return strings.Compare(a.Event.ID, b.Event.ID)
			})
			bctx, stop := context.WithCancelCause(ctx)
			defer stop(nil)
			halt = stop
			n, err := runner.RunClaimed(bctx, items)
			if cause := context.Cause(bctx); err != nil && ctx.Err() == nil && cause != nil && !errors.Is(cause, context.Canceled) {
				// 这一批是被发布失败停下的（不是停机）：失败的那条与后面的已放回（随时可再领取），整条流按失败那条的
				// 尝试次数退避；期间新入箱的事件也等着，不越过它。不算循环出错，下一轮再来。
				backoff := workq.Backoff(failedAttempts, relayBackoffBase, relayBackoffMax)
				holdUntil = time.Now().Add(backoff)
				log.WarnContext(ctx, "ordered relay stopped at a failed publish, the whole stream waits", "relay", name, "backoff", backoff.String(), "error", cause)
				return n, nil
			}
			return n, err
		})
	}, nil
}
