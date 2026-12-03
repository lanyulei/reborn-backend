package eventbus

import (
	"context"
	"fmt"
	"time"
)

// 发件箱表与消费门闩表的标准结构（迁移在 core/migrations，每个发布 / 消费服务各一张，归各自的数据库角色）：
//
//	CREATE TABLE <svc>_event_outbox (
//	    id           uuid         PRIMARY KEY,
//	    producer     varchar(32)  NOT NULL,
//	    topic        varchar(128) NOT NULL,
//	    key          varchar(128) NOT NULL DEFAULT '',
//	    trace_id     varchar(64)  NOT NULL DEFAULT '',
//	    payload      jsonb        NOT NULL DEFAULT '{}',
//	    event_time   timestamptz  NOT NULL DEFAULT now(),
//	    status       smallint     NOT NULL DEFAULT 1,   -- 1 待发布 2 已发布 3 已放弃
//	    attempts     integer      NOT NULL DEFAULT 0,
//	    next_time    timestamptz  NOT NULL DEFAULT now(),
//	    last_error   varchar(512) NOT NULL DEFAULT '',
//	    publish_time timestamptz  NULL
//	);
//	CREATE INDEX ON <svc>_event_outbox (next_time) WHERE status = 1;
//
//	CREATE TABLE <svc>_event_consumed (
//	    consumer     varchar(64) NOT NULL,
//	    event_id     uuid        NOT NULL,
//	    consume_time timestamptz NOT NULL DEFAULT now(),
//	    PRIMARY KEY (consumer, event_id)
//	);
//	CREATE INDEX ON <svc>_event_consumed (consume_time);

// 发件箱状态。
const (
	OutboxPending   int32 = 1
	OutboxPublished int32 = 2
	OutboxGivenUp   int32 = 3
)

// OutboxInsertSQL 往发件箱写一条事件的语句（放进业务事务）。参数见 OutboxInsertArgs。
func OutboxInsertSQL(table string) string {
	return fmt.Sprintf(`INSERT INTO %s (id, producer, topic, key, trace_id, payload, event_time) VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7)`, table)
}

// OutboxInsertArgs OutboxInsertSQL 的参数；事件须已通过 Validate（空载荷写 {}）。
func OutboxInsertArgs(e *Event) []any {
	payload := e.Payload
	if len(payload) == 0 {
		payload = []byte("{}")
	}
	return []any{e.ID, e.Producer, e.Topic, e.Key, e.TraceID, string(payload), e.Time}
}

// OutboxInsertDelayedSQL 同 OutboxInsertSQL，但下次发布时间推后 $8 秒（延后发布：如「结果未知」等一段宽限期再通知）。
func OutboxInsertDelayedSQL(table string) string {
	return fmt.Sprintf(`INSERT INTO %s (id, producer, topic, key, trace_id, payload, event_time, next_time)
 VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7, now() + make_interval(secs => $8::float8))`, table)
}

// OutboxCancelPendingSQL 撤回同一业务键下尚未发布的事件（如延后发布的「结果未知」被真实结果取代）。
// 参数：$1 主题，$2 业务键。只删待发布的行：已发布的撤不回，由消费方按最新状态判定。
func OutboxCancelPendingSQL(table string) string {
	return fmt.Sprintf(`DELETE FROM %s WHERE topic = $1 AND key = $2 AND status = %d`, table, OutboxPending)
}

// 发件箱的保留期（各服务共用同一口径）：已发布 / 已放弃的行保留 OutboxRetention 后删除；待发布的行超过
// OutboxPendingTTL 仍未发出（服务一直没接总线，或总线长期不可用）置为已放弃——它早已超过流的保留期，消费方不该再
// 按一条陈旧的事件行动；放弃的条数进指标与日志，便于发现「一直没接总线」的部署。
const (
	OutboxRetention  = 7 * 24 * time.Hour
	OutboxPendingTTL = 7 * 24 * time.Hour
	// OutboxExpiredReason 过期放弃的行写进 last_error 的说明。
	OutboxExpiredReason = "expired before publish"
)

// OutboxExpirePendingSQL 把入箱超过 $1 秒仍待发布的行置为已放弃（至多 $2 条）。
func OutboxExpirePendingSQL(table string) string {
	return fmt.Sprintf(`UPDATE %[1]s SET status = %[2]d, last_error = '%[3]s', publish_time = now()
 WHERE id IN (SELECT id FROM %[1]s WHERE status = %[4]d AND event_time < now() - make_interval(secs => $1::float8) LIMIT $2)`,
		table, OutboxGivenUp, OutboxExpiredReason, OutboxPending)
}

// OutboxPruneSQL 删除已发布 / 已放弃且落定超过 $1 秒的行（至多 $2 条）。
func OutboxPruneSQL(table string) string {
	return fmt.Sprintf(`DELETE FROM %[1]s WHERE id IN (SELECT id FROM %[1]s WHERE status <> %[2]d AND publish_time < now() - make_interval(secs => $1::float8) LIMIT $2)`,
		table, OutboxPending)
}

// HousekeepOutbox 发件箱的保留期维护：先把陈旧的待发布行放弃（返回 expired），再删落定已久的行（返回 pruned）。
// 每个发布服务一条小时级循环调用它；接没接总线都要跑（没接总线时发件箱只进不出，全靠它封顶）。
func HousekeepOutbox(ctx context.Context, exec ExecFunc, table string, pendingTTL, retention time.Duration, limit int) (expired, pruned int, err error) {
	n, err := exec(ctx, OutboxExpirePendingSQL(table), pendingTTL.Seconds(), limit)
	if err != nil {
		return 0, 0, fmt.Errorf("eventbus: expire pending %s: %w", table, err)
	}
	m, err := exec(ctx, OutboxPruneSQL(table), retention.Seconds(), limit)
	if err != nil {
		return int(n), 0, fmt.Errorf("eventbus: prune %s: %w", table, err)
	}
	return int(n), int(m), nil
}

// ExecFunc 处理器所在事务的执行面（core 的 txrun.Tx.Exec、pgx.Tx 的包装都满足）。
type ExecFunc func(ctx context.Context, sql string, args ...any) (int64, error)

// Consume 在处理器的业务事务里过门闩：返回 fresh=false 表示本消费者已处理过这条事件（重复投递），处理器应直接
// 按成功返回，什么都不再写。
func Consume(ctx context.Context, exec ExecFunc, table, consumer, eventID string) (fresh bool, err error) {
	n, err := exec(ctx, ConsumedGateSQL(table), consumer, eventID)
	if err != nil {
		return false, fmt.Errorf("eventbus: consumed gate %s/%s: %w", consumer, eventID, err)
	}
	return n == 1, nil
}

// ConsumedGateSQL 消费门闩：在处理器的业务事务里执行，受影响行数为 0 即这条事件已被本消费者处理过
// （重复投递），直接按成功处理。参数：$1 消费者名，$2 事件 ID。
func ConsumedGateSQL(table string) string {
	return fmt.Sprintf(`INSERT INTO %s (consumer, event_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`, table)
}

// ConsumedPruneSQL 清理门闩（与流的保留期同步，缺省 7 天）。参数：$1 保留秒数，$2 每批条数。
func ConsumedPruneSQL(table string) string {
	return fmt.Sprintf(`DELETE FROM %[1]s WHERE ctid IN (SELECT ctid FROM %[1]s WHERE consume_time < now() - make_interval(secs => $1::float8) LIMIT $2)`, table)
}
