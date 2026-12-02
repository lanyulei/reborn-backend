// Package pgoutbox 事件发件箱的 PostgreSQL 实现（仅 data / worker 层）：
//   - Store：把一张发件箱表接成 kit/workq.Store（领取 / 已发布 / 放弃 / 重试都走 kit/dbx.LeaseQueue 的围栏语句）；
//   - NewRelay：发件箱 → 总线的 relay 循环（kit/workq.Runner），每个发布服务一条，多副本安全。
//
// 表结构不限于标准发件箱：Select / Scan 可以把任何带 status / attempts / next_time 列的表当作发件箱
// （监控引擎的自监控事件表就是这样接入的），只要能从一行拼出一条 Event。
package pgoutbox

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/eventbus"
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
		queue:     dbx.LeaseQueue{Table: table, Pending: eventbus.OutboxPending, DoneCol: "publish_time"},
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

// NewRelay 构造发件箱 → 总线的 relay 循环（返回值交给 kit/loop.New 托管）。发布失败不按次数放弃：NATS 不可用期间
// 事件留在发件箱按退避重试，恢复后补发；只有信封本身不合法（Validate 不过）才放弃。
func NewRelay(name string, store *Store, pub Publisher, log *slog.Logger) (func(ctx context.Context) (int, error), error) {
	runner, err := workq.New[*Row](store, func(ctx context.Context, r *Row) (workq.Finisher, error) {
		if err := r.Event.Validate(); err != nil {
			return nil, &workq.PermanentError{Msg: err.Error()}
		}
		return nil, pub.Publish(ctx, r.Event)
	}, workq.Policy[*Row]{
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
	return runner.Run, nil
}
