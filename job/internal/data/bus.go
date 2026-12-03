package data

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/job/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/events"
	"github.com/lanyulei/reborn/backend/kit/eventbus/natsbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/pgoutbox"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/kitconf"

	"github.com/jackc/pgx/v5"
)

// 事件总线（kit/eventbus）在作业引擎的接入：执行到达终态时在同一事务往 job_event_outbox 写一条
// reborn.job.execution.finished（结果未知延后 unknownGrace 发布；真实终态到来时撤回尚未发布的「结果未知」），
// relay 发到总线；core 的消费者按 ID 领取并通知。未接入总线（bus.url 为空）时不写发件箱，core 照旧轮询。
const (
	outboxTable = "job_event_outbox"
	// unknownGrace 「结果未知」的发布宽限：与 core 轮询路径里 status = 8 等 5 分钟的口径一致，节点在此期间恢复
	// 并结束的，只通知真实结果。
	unknownGrace = 5 * time.Minute
)

// NewBus 按配置连接事件总线；bus.url 为空或未启用 engine 角色返回 nil。
func NewBus(roles conf.Roles, c *kitconf.Bus, logger *slog.Logger) (*natsbus.Bus, func(), error) {
	if !roles.Has(conf.RoleEngine) || c.GetUrl() == "" {
		if roles.Has(conf.RoleEngine) {
			logger.Warn("event bus not configured: execution finish notifications stay on table polling; the outbox is not written")
		}
		return nil, func() {}, nil
	}
	return natsbus.Connect(context.Background(), natsbus.Options{
		URL: c.GetUrl(), Name: events.ProducerJob, User: c.GetUser(), Password: c.GetPassword(), Token: c.GetToken(),
		Replicas: int(c.GetReplicas()), AckWait: c.GetAckWait().AsDuration(), MaxDeliver: int(c.GetMaxDeliver()),
	}, logger)
}

// NewOutbox relay 的发件箱存储（未连接数据库时为 nil）。
func NewOutbox(d *Data) *pgoutbox.Store {
	if d.Pool == nil {
		return nil
	}
	return pgoutbox.Standard(d.Pool, outboxTable)
}

// Publishing 是否往发件箱写事件（接入了总线）。
type Publishing bool

// NewPublishing 报告是否接入了总线。
func NewPublishing(b *natsbus.Bus) Publishing { return b != nil }

// publishFinished 在执行到达终态的事务里写一条结束事件：先撤回该执行尚未发布的旧事件（延后发布的「结果未知」
// 被真实结果取代），再写新的；delay > 0 为延后发布。
func publishFinished(ctx context.Context, tx pgx.Tx, executionID string, status int32, delay time.Duration) error {
	if _, err := tx.Exec(ctx, eventbus.OutboxCancelPendingSQL(outboxTable), events.TopicJobExecutionFinished, executionID); err != nil {
		return err
	}
	id, err := idgen.NewID()
	if err != nil {
		return err
	}
	payload, err := json.Marshal(events.JobExecutionFinished{ExecutionID: executionID, Status: status})
	if err != nil {
		return err
	}
	ev := &eventbus.Event{ID: id, Producer: events.ProducerJob, Topic: events.TopicJobExecutionFinished, Key: executionID, Time: time.Now().UTC(), Payload: payload}
	if delay <= 0 {
		_, err = tx.Exec(ctx, eventbus.OutboxInsertSQL(outboxTable), eventbus.OutboxInsertArgs(ev)...)
		return err
	}
	_, err = tx.Exec(ctx, eventbus.OutboxInsertDelayedSQL(outboxTable), append(eventbus.OutboxInsertArgs(ev), delay.Seconds())...)
	return err
}

// cancelPendingFinished 撤回该执行尚未发布的结束事件（结果未知恢复为执行中时）。
func cancelPendingFinished(ctx context.Context, tx pgx.Tx, executionID string) error {
	_, err := tx.Exec(ctx, eventbus.OutboxCancelPendingSQL(outboxTable), events.TopicJobExecutionFinished, executionID)
	return err
}

// HousekeepOutbox 发件箱的保留期维护（kit/eventbus.HousekeepOutbox）；未连接数据库时无事可做。
func (d *Data) HousekeepOutbox(ctx context.Context, pendingTTL, retention time.Duration, limit int) (expired, pruned int, err error) {
	if d.Pool == nil {
		return 0, 0, nil
	}
	return eventbus.HousekeepOutbox(ctx, func(ctx context.Context, sql string, args ...any) (int64, error) {
		tag, err := d.Pool.Exec(ctx, sql, args...)
		return tag.RowsAffected(), err
	}, outboxTable, pendingTTL, retention, limit)
}
