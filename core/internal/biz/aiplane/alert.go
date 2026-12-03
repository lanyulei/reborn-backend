package aiplane

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"

	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/txrun"
	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/events"
)

// 平台自监控事件口径（与拆分前 core 内的 agentNotifier 一致）：biz_id=agent，event_type=agent.ops.<kind>；
// 收件人 = 部署配置 monitor.engine_notify_roles 里各角色的可用成员，没有配置时不指定收件人，交由通知路由。
const (
	alertBizID       = "agent"
	alertEventPrefix = "agent.ops."
	alertSeverity    = 3
	// alertChunk 单个通知事件的显式收件上限（notify 入参约束），超出拆成多个事件。
	alertChunk = 20
	// AlertConsumerName 消费者的 durable 名。
	AlertConsumerName = "core-ai-runner-alert"
)

// AlertConsumer 消费数据面的 reborn.ai.runner.alert（熔断 / 预算耗尽 / 运行器暂停 / 机器账号不可用）：
// 在同一事务里过门闩并写通知事件。
type AlertConsumer struct {
	txm      txrun.Manager
	writer   biznotify.NotificationWriter
	audience Audience
	gate     EventGate
}

// NewAlertConsumer new an AlertConsumer（audience 可为 nil：不指定收件人）。
func NewAlertConsumer(txm txrun.Manager, writer biznotify.NotificationWriter, audience Audience, gate EventGate) *AlertConsumer {
	return &AlertConsumer{txm: txm, writer: writer, audience: audience, gate: gate}
}

// Handle implements eventbus.Handler。
func (c *AlertConsumer) Handle(ctx context.Context, ev *eventbus.Event) error {
	var p events.AIRunnerAlert
	if err := json.Unmarshal(ev.Payload, &p); err != nil || p.Kind == "" || p.Title == "" {
		return fmt.Errorf("%w: runner alert %s has an invalid payload", eventbus.ErrDrop, ev.ID)
	}
	payload, err := json.Marshal(map[string]any{"title": p.Title, "text": p.Text, "kind": p.Kind})
	if err != nil {
		return err
	}
	chunks := [][]string{nil}
	if c.audience != nil {
		users, err := c.audience.UserIDs(ctx)
		if err != nil {
			return err
		}
		if len(users) > 0 {
			chunks = slices.Collect(slices.Chunk(users, alertChunk))
		}
	}
	dedup := p.Dedup
	if dedup == "" {
		dedup = ev.ID
	}
	return c.txm.WithinTx(ctx, func(tx txrun.Tx) error {
		fresh, err := c.gate.Consume(ctx, tx, AlertConsumerName, ev.ID)
		if err != nil || !fresh {
			return err
		}
		for i, chunk := range chunks {
			key := "agent:" + dedup
			if i > 0 {
				key += ":" + strconv.Itoa(i)
			}
			if _, err := c.writer.NotifyEvent(ctx, tx, biznotify.Event{
				BizID: alertBizID, EventType: alertEventPrefix + p.Kind, Severity: alertSeverity, Title: p.Title, Payload: payload,
				GroupKey: "agent:" + p.Kind, DedupKey: key, Recipients: chunk,
			}); err != nil {
				return err
			}
		}
		return nil
	})
}
