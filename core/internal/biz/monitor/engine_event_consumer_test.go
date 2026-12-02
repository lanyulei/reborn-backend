package biz_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/txrun"
	"github.com/lanyulei/reborn/backend/core/internal/testfake"
	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/events"
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
)

type gateFake struct{ seen map[string]bool }

func (g *gateFake) Consume(_ context.Context, _ txrun.Tx, consumer, id string) (bool, error) {
	key := consumer + "/" + id
	if g.seen[key] {
		return false, nil
	}
	g.seen[key] = true
	return true, nil
}

// 总线上的自监控事件：写通知事件并把引擎表上的行（已发布状态）置为已派发；重复投递过门闩不再写；
// 不认识的类型置为已丢弃（不重投）；载荷不合法直接进死信。
func TestEngineEventConsumer_Handle(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	box := testfake.NewMonitorEngineEvents()
	notifications := biznotify.NewNotificationUsecase(e.events, nil)
	uc, err := biz.NewEngineEventUsecase(testfake.NewTxManager(), box, &fakeAudience{}, notifications, quietLog(), &conf.Monitor{SiteUrl: "https://ops.example.com"})
	if err != nil {
		t.Fatal(err)
	}
	c := biz.NewEngineEventConsumer(uc, &gateFake{seen: map[string]bool{}})
	const id = "018f3e1a-0000-7000-8000-00000000ee01"
	detail, _ := json.Marshal(mc.EngineEventPayload{ObjectName: "prom-1", Error: "connection refused"})
	box.SeedRelayed(biz.EngineEvent{ID: id, Type: mc.EventEngineDatasourceDown, ObjectID: "018f3e1a-0000-7000-8000-00000000d001", DedupKey: "k1", Detail: detail})
	payload, _ := json.Marshal(events.MonitorEngineEvent{ID: id, Type: mc.EventEngineDatasourceDown, ObjectID: "018f3e1a-0000-7000-8000-00000000d001", DedupKey: "k1", Detail: detail})
	ev := &eventbus.Event{ID: "ev1", Producer: events.ProducerMonitor, Topic: events.TopicMonitorEngineEvent, Payload: payload}
	ctx := context.Background()
	if err := c.Handle(ctx, ev); err != nil {
		t.Fatal(err)
	}
	written := func() int {
		all, _, _ := e.events.ListEvents(context.Background(), biznotify.EventFilter{}, 1, 100)
		return len(all)
	}
	if n := written(); n != 1 {
		t.Fatalf("notifications = %d, want 1", n)
	}
	if row := box.Row(id); row.Status != mc.OutboxDone {
		t.Fatalf("row status = %d, want done", row.Status)
	}
	if err := c.Handle(ctx, ev); err != nil || written() != 1 {
		t.Fatalf("redelivery: err = %v, notifications = %d", err, written())
	}
	// 不认识的类型：置丢弃，不重投。
	const id2 = "018f3e1a-0000-7000-8000-00000000ee02"
	box.SeedRelayed(biz.EngineEvent{ID: id2, Type: "monitor.engine.unknown", DedupKey: "k2", Detail: detail})
	payload2, _ := json.Marshal(events.MonitorEngineEvent{ID: id2, Type: "monitor.engine.unknown", DedupKey: "k2", Detail: detail})
	if err := c.Handle(ctx, &eventbus.Event{ID: "ev2", Producer: events.ProducerMonitor, Topic: events.TopicMonitorEngineEvent, Payload: payload2}); err != nil {
		t.Fatal(err)
	}
	if row := box.Row(id2); row.Status != mc.OutboxDropped {
		t.Fatalf("unknown type row status = %d, want dropped", row.Status)
	}
	if err := c.Handle(ctx, &eventbus.Event{ID: "ev3", Producer: events.ProducerMonitor, Topic: events.TopicMonitorEngineEvent, Payload: []byte(`{}`)}); !errors.Is(err, eventbus.ErrDrop) {
		t.Fatalf("bad payload must be dropped, got %v", err)
	}
}
