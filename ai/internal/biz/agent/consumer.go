package biz

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/events"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// EventGate 消费门闩（data 层实现）：在消费者的业务事务里插入 (consumer, event_id)，插不进 = 重复投递。
type EventGate interface {
	Consume(ctx context.Context, tx txrun.Tx, consumer, eventID string) (bool, error)
}

// IncidentConsumerName 故障事件消费者的 durable 名。
const IncidentConsumerName = "ai-incident-task"

// IncidentConsumer 消费 core 的 incident.opened / incident.postmortem：在同一事务里过门闩并入队任务
// （以前 core 的 incident 域在自己的事务里直接插 agent_task，现在跨服务经总线，幂等靠门闩 + 任务表的按故障唯一）。
type IncidentConsumer struct {
	tasks *TaskUsecase
	txm   txrun.Manager
	gate  EventGate
	log   *slog.Logger
}

// NewIncidentConsumer new an IncidentConsumer.
func NewIncidentConsumer(tasks *TaskUsecase, txm txrun.Manager, gate EventGate, logger *slog.Logger) *IncidentConsumer {
	return &IncidentConsumer{tasks: tasks, txm: txm, gate: gate, log: logger}
}

// Handle implements eventbus.Handler。载荷不合法直接丢弃（死信）；演练故障不起任务；数据库错误按退避重投。
func (c *IncidentConsumer) Handle(ctx context.Context, ev *eventbus.Event) error {
	var p events.IncidentOpened
	if err := json.Unmarshal(ev.Payload, &p); err != nil || p.IncidentID == "" {
		return fmt.Errorf("%w: incident event %s has an invalid payload", eventbus.ErrDrop, ev.ID)
	}
	if p.IsDrill {
		return nil
	}
	kind := p.Kind
	if ev.Topic == events.TopicIncidentPostmortem {
		kind = KindPostmortem
	}
	return c.txm.WithinTx(ctx, func(tx txrun.Tx) error {
		fresh, err := c.gate.Consume(ctx, tx, IncidentConsumerName, ev.ID)
		if err != nil || !fresh {
			return err
		}
		return c.tasks.Enqueue(ctx, tx, EnqueueRef{
			IncidentID: p.IncidentID, Number: p.Number, Title: p.Title, Severity: p.Severity, BusinessID: p.BusinessID,
			RuleID: p.RuleID, Reason: p.Reason, Kind: kind, Version: p.Version,
		})
	})
}
