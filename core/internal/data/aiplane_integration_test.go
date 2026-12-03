//go:build integration

package data

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	bizaiplane "github.com/lanyulei/reborn/backend/core/internal/biz/aiplane"
	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/txrun"
	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/events"
	"github.com/lanyulei/reborn/backend/kit/idgen"
)

type countingWriter struct{ n atomic.Int32 }

func (w *countingWriter) NotifyEvent(_ context.Context, _ txrun.Tx, ev biznotify.Event) (*biznotify.Event, error) {
	w.n.Add(1)
	return &ev, nil
}

// AI 数据面的自监控事件 → 通知事件：门闩与通知写入同一事务，重复投递只写一次；坏载荷进死信。
func TestIntegration_AIRunnerAlertConsumer(t *testing.T) {
	d := newCatalogIntegrationData(t)
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = d.Pool.Exec(context.Background(), "DELETE FROM system_event_consumed WHERE consumer = $1", bizaiplane.AlertConsumerName)
	})
	writer := &countingWriter{}
	c := bizaiplane.NewAlertConsumer(NewTxManager(d), writer, nil, d)
	payload, _ := json.Marshal(events.AIRunnerAlert{Kind: "agent.breaker", Title: "熔断", Text: "t", Dedup: "p1"})
	id, _ := idgen.NewID()
	ev := &eventbus.Event{ID: id, Producer: events.ProducerAI, Topic: events.TopicAIRunnerAlert, Time: time.Now(), Payload: payload}
	for range 2 {
		if err := c.Handle(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}
	if writer.n.Load() != 1 {
		t.Fatalf("notification written %d times, want 1", writer.n.Load())
	}
	bad, _ := idgen.NewID()
	if err := c.Handle(ctx, &eventbus.Event{ID: bad, Topic: events.TopicAIRunnerAlert, Payload: json.RawMessage(`{"kind":""}`)}); err == nil {
		t.Fatal("an invalid payload must be dropped")
	}
}

// 发件箱保留期维护：陈旧的待发布行放弃、落定已久的行删除。
func TestIntegration_CoreOutboxHousekeeping(t *testing.T) {
	d := newCatalogIntegrationData(t)
	ctx := context.Background()
	stale, _ := idgen.NewID()
	old, _ := idgen.NewID()
	t.Cleanup(func() {
		_, _ = d.Pool.Exec(context.Background(), "DELETE FROM system_event_outbox WHERE id IN ($1, $2)", stale, old)
	})
	if _, err := d.Pool.Exec(ctx, "INSERT INTO system_event_outbox (id, producer, topic, status, event_time) VALUES ($1, 'core', 'incident.opened', 1, now() - interval '8 days')", stale); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Pool.Exec(ctx, "INSERT INTO system_event_outbox (id, producer, topic, status, event_time, publish_time) VALUES ($1, 'core', 'incident.opened', 2, now() - interval '9 days', now() - interval '8 days')", old); err != nil {
		t.Fatal(err)
	}
	expired, pruned, err := d.HousekeepOutbox(ctx, eventbus.OutboxPendingTTL, eventbus.OutboxRetention, 100)
	if err != nil || expired != 1 || pruned != 1 {
		t.Fatalf("housekeep = %d, %d, %v", expired, pruned, err)
	}
	var status int32
	if err := d.Pool.QueryRow(ctx, "SELECT status FROM system_event_outbox WHERE id = $1", stale).Scan(&status); err != nil || status != eventbus.OutboxGivenUp {
		t.Fatalf("stale row = %d, %v", status, err)
	}
}
