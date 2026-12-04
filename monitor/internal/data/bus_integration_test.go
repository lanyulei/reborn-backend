//go:build integration

package data

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/events"
	"github.com/lanyulei/reborn/backend/kit/eventbus/pgoutbox"
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
)

type fakePublisher struct {
	fail   bool
	events []*eventbus.Event
}

func (p *fakePublisher) Publish(_ context.Context, ev *eventbus.Event) error {
	if p.fail {
		return errors.New("nats down")
	}
	p.events = append(p.events, ev)
	return nil
}

// 自监控事件表作为 relay 的发件箱：引擎角色以待派发行拼出事件发布，成功后置为 4（已发布到总线）；发布失败按退避
// 重试、行仍待派发；已派发 / 已丢弃的行不碰。
func TestIntegration_EngineEventRelay(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	const pending, done = "018f3e1a-0000-7000-8000-00000000ee21", "018f3e1a-0000-7000-8000-00000000ee22"
	e.exec("INSERT INTO monitor_engine_event (id, type, object_id, dedup_key, detail, status) VALUES ($1, $2, $3, 'k-1', '{\"error\":\"down\"}', $4)",
		pending, mc.EventEngineDatasourceDown, "018f3e1a-0000-7000-8000-00000000d101", mc.OutboxPending)
	e.exec("INSERT INTO monitor_engine_event (id, type, object_id, dedup_key, detail, status) VALUES ($1, $2, $3, 'k-2', '{}', $4)",
		done, mc.EventEngineDatasourceUp, "018f3e1a-0000-7000-8000-00000000d101", mc.OutboxDone)
	pub := &fakePublisher{fail: true}
	relay, err := pgoutbox.NewRelay("test-relay", NewEngineEventOutbox(e.d), pub, testLogger(), pgoutbox.RelayOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if n, err := relay(ctx); err != nil || n != 1 {
		t.Fatalf("relay() with the bus down = %d, %v; want the pending row retried", n, err)
	}
	var status, attempts int32
	if err := e.d.Pool.QueryRow(ctx, "SELECT status, attempts FROM monitor_engine_event WHERE id = $1", pending).Scan(&status, &attempts); err != nil {
		t.Fatal(err)
	}
	if status != mc.OutboxPending || attempts != 1 {
		t.Fatalf("after a failed publish: status = %d, attempts = %d", status, attempts)
	}
	e.exec("UPDATE monitor_engine_event SET next_time = now() WHERE id = $1", pending)
	pub.fail = false
	if n, err := relay(ctx); err != nil || n != 1 || len(pub.events) != 1 {
		t.Fatalf("relay() = %d, %v, published %d", n, err, len(pub.events))
	}
	ev := pub.events[0]
	var p events.MonitorEngineEvent
	if err := json.Unmarshal(ev.Payload, &p); err != nil {
		t.Fatal(err)
	}
	if ev.Subject() != "reborn.monitor.engine.event" || ev.ID != pending || p.Type != mc.EventEngineDatasourceDown || p.DedupKey != "k-1" || string(p.Detail) != `{"error":"down"}` {
		t.Fatalf("published event = %+v payload %+v", ev, p)
	}
	if err := e.d.Pool.QueryRow(ctx, "SELECT status FROM monitor_engine_event WHERE id = $1", pending).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != mc.OutboxRelayed {
		t.Fatalf("status after publish = %d, want relayed", status)
	}
	if err := e.d.Pool.QueryRow(ctx, "SELECT status FROM monitor_engine_event WHERE id = $1", done).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != mc.OutboxDone {
		t.Fatal("a dispatched row must not be touched by the relay")
	}
	if n, _ := relay(ctx); n != 0 {
		t.Fatalf("nothing left to relay, got %d", n)
	}
}
