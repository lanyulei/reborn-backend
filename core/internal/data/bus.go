package data

import (
	"context"
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/natsbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/pgoutbox"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 事件总线（kit/eventbus）在 core 的接入：连接、core 自己的发件箱与消费门闩。
// 两张表：system_event_outbox（业务事务里写一行，relay 发到 NATS）、system_event_consumed（消费门闩）。
const (
	busProducer     = "core"
	coreOutboxTable = "system_event_outbox"
	// cmdbOutboxTable 资源管理数据面的发件箱：对账语句里写入，由 core 代发（数据面不连总线）。
	cmdbOutboxTable   = "cmdb_event_outbox"
	coreConsumedTable = "system_event_consumed"
)

// BusEnabled 本进程是否接入了事件总线（bus.url 非空且连上了）。未接入时依赖总线的链路退回表轮询（过渡期），
// 发布方仍往发件箱写，等总线接入后由 relay 补发。
type BusEnabled bool

// NewBus 按配置连接事件总线；bus.url 为空返回 nil（未接入，不是错误）。连不上即装配失败：接入了总线的部署
// 不应该在总线不可用时悄悄退回轮询——那会让两种投递路径同时存在。
func NewBus(c *kitconf.Bus, logger *slog.Logger) (*natsbus.Bus, func(), error) {
	if c.GetUrl() == "" {
		logger.Warn("event bus not configured: monitor / job links fall back to table polling; incidents will NOT start AI agent tasks and AI runner alerts will not arrive (events stay in system_event_outbox and expire after 7 days)")
		return nil, func() {}, nil
	}
	return natsbus.Connect(context.Background(), natsbus.Options{
		URL: c.GetUrl(), Name: busProducer, User: c.GetUser(), Password: c.GetPassword(), Token: c.GetToken(),
		Replicas: int(c.GetReplicas()), AckWait: c.GetAckWait().AsDuration(), MaxDeliver: int(c.GetMaxDeliver()),
	}, logger)
}

// NewBusEnabled 报告总线是否接入。
func NewBusEnabled(b *natsbus.Bus) BusEnabled { return b != nil }

// NewCoreOutbox core 发件箱的 relay 存储。
func NewCoreOutbox(d *Data) *pgoutbox.Store { return pgoutbox.Standard(d.Pool, coreOutboxTable) }

// CmdbOutbox 资源管理数据面发件箱的 relay 存储（core 代发）。
type CmdbOutbox struct{ store *pgoutbox.Store }

// NewCmdbOutbox new a CmdbOutbox.
func NewCmdbOutbox(d *Data) *CmdbOutbox {
	return &CmdbOutbox{store: pgoutbox.Standard(d.Pool, cmdbOutboxTable)}
}

// RelayStore 返回 relay 用的存储。
func (o *CmdbOutbox) RelayStore() *pgoutbox.Store { return o.store }

// PublishTx 在业务事务里往 core 的发件箱写一条事件（relay 之后发到总线）。Producer 固定为 core。
func (d *Data) PublishTx(ctx context.Context, tx txrun.Tx, ev *eventbus.Event) error {
	ev.Producer = busProducer
	if ev.Version == 0 {
		ev.Version = eventbus.SchemaVersion
	}
	if err := ev.Validate(); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, eventbus.OutboxInsertSQL(coreOutboxTable), eventbus.OutboxInsertArgs(ev)...)
	return err
}

// Consume 消费门闩（实现各域的 EventGate）：在处理器的业务事务里先插一行，插不进去即重复投递。
func (d *Data) Consume(ctx context.Context, tx txrun.Tx, consumer, eventID string) (bool, error) {
	return eventbus.Consume(ctx, tx.Exec, coreConsumedTable, consumer, eventID)
}

// PruneConsumed 清理过期的消费门闩（与流的保留期同步）；返回删除条数。
func (d *Data) PruneConsumed(ctx context.Context, retentionSeconds float64, limit int) (int, error) {
	tag, err := d.Pool.Exec(ctx, eventbus.ConsumedPruneSQL(coreConsumedTable), retentionSeconds, limit)
	if err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}

// HousekeepOutbox 发件箱的保留期维护（kit/eventbus.HousekeepOutbox）：陈旧的待发布行放弃、落定已久的行删除。
// core 自己的发件箱与代发的资源管理发件箱各做一遍，条数相加。
func (d *Data) HousekeepOutbox(ctx context.Context, pendingTTL, retention time.Duration, limit int) (expired, pruned int, err error) {
	exec := func(ctx context.Context, sql string, args ...any) (int64, error) {
		tag, err := d.Pool.Exec(ctx, sql, args...)
		return tag.RowsAffected(), err
	}
	for _, table := range []string{coreOutboxTable, cmdbOutboxTable} {
		e, p, err := eventbus.HousekeepOutbox(ctx, exec, table, pendingTTL, retention, limit)
		expired, pruned = expired+e, pruned+p
		if err != nil {
			return expired, pruned, err
		}
	}
	return expired, pruned, nil
}

// HealthProbe 探活：数据库连通（Ping）与事件总线连接（BusHealth）。server 的 /healthz 用它。
type HealthProbe struct {
	data *Data
	bus  *natsbus.Bus
}

// NewHealthProbe new a HealthProbe（bus 可为 nil）。
func NewHealthProbe(d *Data, bus *natsbus.Bus) *HealthProbe { return &HealthProbe{data: d, bus: bus} }

// Ping 数据库连通。
func (p *HealthProbe) Ping(ctx context.Context) error { return p.data.Ping(ctx) }

// BusHealthy 事件总线连接是否可用；未接入恒为 nil。
func (p *HealthProbe) BusHealthy() error { return p.bus.Healthy() }

// BusConfigured 是否接入了事件总线（/healthz 据此标注「未配置」，与「断了」区分）。
func (p *HealthProbe) BusConfigured() bool { return p.bus != nil }
