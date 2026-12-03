package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	bizagent "github.com/lanyulei/reborn/backend/ai/internal/biz/agent"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/events"
	"github.com/lanyulei/reborn/backend/kit/eventbus/natsbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/pgoutbox"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 事件总线在 AI 服务的接入：两张表 agent_event_outbox（发布：平台自监控事件 ai.runner.alert）、agent_event_consumed
// （消费门闩：core 的 incident.opened / incident.postmortem）。
const (
	outboxTable   = "agent_event_outbox"
	consumedTable = "agent_event_consumed"
)

// NewBus 按配置连接事件总线；bus.url 为空返回 nil（未接入：不消费故障事件、自监控通知只记日志）。连不上即装配失败。
func NewBus(c *kitconf.Bus, logger *slog.Logger) (*natsbus.Bus, func(), error) {
	if c.GetUrl() == "" {
		logger.Warn("event bus not configured: incident-driven agent tasks and runner alerts are disabled")
		return nil, func() {}, nil
	}
	return natsbus.Connect(context.Background(), natsbus.Options{
		URL: c.GetUrl(), Name: aicontract.ServiceAI, User: c.GetUser(), Password: c.GetPassword(), Token: c.GetToken(),
		Replicas: int(c.GetReplicas()), AckWait: c.GetAckWait().AsDuration(), MaxDeliver: int(c.GetMaxDeliver()),
	}, logger)
}

// NewOutbox 发件箱的 relay 存储。
func NewOutbox(d *Data) *pgoutbox.Store { return pgoutbox.Standard(d.Pool, outboxTable) }

// EventStore 发件箱写入与消费门闩（data 层实现 bizagent.EventGate / bizagent.Notifier）。
type EventStore struct {
	data *Data
	bus  *natsbus.Bus
	log  *slog.Logger
}

// NewEventStore new an EventStore.
func NewEventStore(d *Data, bus *natsbus.Bus, logger *slog.Logger) *EventStore {
	return &EventStore{data: d, bus: bus, log: logger}
}

var (
	_ bizagent.EventGate = (*EventStore)(nil)
	_ bizagent.Notifier  = (*EventStore)(nil)
)

// Consume implements bizagent.EventGate：在消费者的业务事务里过门闩。
func (s *EventStore) Consume(ctx context.Context, tx txrun.Tx, consumer, eventID string) (bool, error) {
	return eventbus.Consume(ctx, tx.Exec, consumedTable, consumer, eventID)
}

// PruneConsumed 清理门闩。
func (s *EventStore) PruneConsumed(ctx context.Context, retentionSeconds float64, limit int) (int, error) {
	tag, err := s.data.Pool.Exec(ctx, eventbus.ConsumedPruneSQL(consumedTable), retentionSeconds, limit)
	if err != nil {
		return 0, fmt.Errorf("prune %s: %w", consumedTable, err)
	}
	return int(tag.RowsAffected()), nil
}

// Notify implements bizagent.Notifier：平台自监控事件写进发件箱（relay 发到 reborn.ai.runner.alert，core 的消费者
// 写通知事件）。未接入总线时只记日志——没有别的通道能把它送到管理员手里。
func (s *EventStore) Notify(ctx context.Context, kind, title, text, dedup string) error {
	if s.bus == nil {
		s.log.WarnContext(ctx, "runner alert dropped: event bus not configured", "kind", kind, "title", title)
		return nil
	}
	payload, err := json.Marshal(events.AIRunnerAlert{Kind: kind, Title: title, Text: text, Dedup: dedup})
	if err != nil {
		return err
	}
	id, err := idgen.NewID()
	if err != nil {
		return err
	}
	ev := &eventbus.Event{ID: id, Producer: events.ProducerAI, Topic: events.TopicAIRunnerAlert, Key: kind, Time: time.Now(), Version: eventbus.SchemaVersion, Payload: payload}
	if err := ev.Validate(); err != nil {
		return err
	}
	if _, err := s.data.Pool.Exec(ctx, eventbus.OutboxInsertSQL(outboxTable), eventbus.OutboxInsertArgs(ev)...); err != nil {
		return fmt.Errorf("enqueue runner alert: %w", err)
	}
	return nil
}

// HousekeepOutbox 发件箱保留期维护（kit/eventbus.HousekeepOutbox）。
func (s *EventStore) HousekeepOutbox(ctx context.Context, pendingTTL, retention time.Duration, limit int) (expired, pruned int, err error) {
	return eventbus.HousekeepOutbox(ctx, func(ctx context.Context, sql string, args ...any) (int64, error) {
		tag, err := s.data.Pool.Exec(ctx, sql, args...)
		return tag.RowsAffected(), err
	}, outboxTable, pendingTTL, retention, limit)
}

// Health 探活：数据库与总线。
type Health struct {
	data *Data
	bus  *natsbus.Bus
}

// NewHealth new a Health.
func NewHealth(d *Data, bus *natsbus.Bus) *Health { return &Health{data: d, bus: bus} }

// BusConnected 已接入总线且连接可用。
func (h *Health) BusConnected() bool { return h.bus != nil && h.bus.Healthy() == nil }

// Ping 数据库连通性。
func (h *Health) Ping(ctx context.Context) error { return h.data.Ping(ctx) }

// BusHealthy 总线连接是否可用；未接入返回 ErrBusDisabled（探活里标注，不算不健康）。
func (h *Health) BusHealthy() error {
	if h.bus == nil {
		return ErrBusDisabled
	}
	return h.bus.Healthy()
}

// ErrBusDisabled 未接入总线。
var ErrBusDisabled = errors.New("event bus not configured")
