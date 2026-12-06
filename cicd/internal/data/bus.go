package data

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/cicd/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/events"
	"github.com/lanyulei/reborn/backend/kit/eventbus/natsbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/pgoutbox"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/kitconf"

	"github.com/jackc/pgx/v5"
)

// 事件总线（kit/eventbus）在持续交付引擎的接入：运行到达终态时在同一事务往 cicd_event_outbox 写一条
// reborn.cicd.run.finished，relay 发到总线；core 的消费者按 ID 领取做结束处理。未接入总线时不写发件箱，core 照旧轮询。
const outboxTable = "cicd_event_outbox"

// NewBus 按配置连接事件总线；bus.url 为空或未启用 engine 角色返回 nil。
func NewBus(roles conf.Roles, c *kitconf.Bus, logger *slog.Logger) (*natsbus.Bus, func(), error) {
	if !roles.Has(conf.RoleEngine) || c.GetUrl() == "" {
		if roles.Has(conf.RoleEngine) {
			logger.Warn("event bus not configured: run finish notifications stay on table polling; the outbox is not written")
		}
		return nil, func() {}, nil
	}
	return natsbus.Connect(context.Background(), natsbus.Options{
		URL: c.GetUrl(), Name: events.ProducerCicd, User: c.GetUser(), Password: c.GetPassword(), Token: c.GetToken(),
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

// publishRunFinished 在运行到达终态的事务里写一条结束事件。
func publishRunFinished(ctx context.Context, tx pgx.Tx, runID string, status int32, releaseID string) error {
	id, err := idgen.NewID()
	if err != nil {
		return err
	}
	payload, err := json.Marshal(events.CicdRunFinished{RunID: runID, Status: status, ReleaseID: releaseID})
	if err != nil {
		return err
	}
	ev := &eventbus.Event{ID: id, Producer: events.ProducerCicd, Topic: events.TopicCicdRunFinished, Key: runID, Time: time.Now().UTC(), Payload: payload}
	_, err = tx.Exec(ctx, eventbus.OutboxInsertSQL(outboxTable), eventbus.OutboxInsertArgs(ev)...)
	return err
}

// HousekeepOutbox 发件箱的保留期维护；未连接数据库时无事可做。
func (d *Data) HousekeepOutbox(ctx context.Context, pendingTTL, retention time.Duration, limit int) (expired, pruned int, err error) {
	if d.Pool == nil {
		return 0, 0, nil
	}
	return eventbus.HousekeepOutbox(ctx, func(ctx context.Context, sql string, args ...any) (int64, error) {
		tag, err := d.Pool.Exec(ctx, sql, args...)
		return tag.RowsAffected(), err
	}, outboxTable, pendingTTL, retention, limit)
}
