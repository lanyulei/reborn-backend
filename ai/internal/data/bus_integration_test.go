//go:build integration

package data_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"testing"
	"time"

	bizagent "github.com/lanyulei/reborn/backend/ai/internal/biz/agent"
	"github.com/lanyulei/reborn/backend/ai/internal/conf"
	"github.com/lanyulei/reborn/backend/ai/internal/data"
	dataagent "github.com/lanyulei/reborn/backend/ai/internal/data/agent"
	"github.com/lanyulei/reborn/backend/kit/dbx/dbtest"
	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/events"
	"github.com/lanyulei/reborn/backend/kit/eventbus/natsbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/pgoutbox"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/kitconf"

	natsserver "github.com/nats-io/nats-server/v2/server"
)

func startNATS(t *testing.T) string {
	t.Helper()
	srv, err := natsserver.NewServer(&natsserver.Options{Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true})
	if err != nil {
		t.Fatal(err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		t.Fatal("embedded nats-server not ready")
	}
	t.Cleanup(srv.Shutdown)
	return srv.ClientURL()
}

func connect(t *testing.T, url, name string) *natsbus.Bus {
	t.Helper()
	bus, cleanup, err := natsbus.Connect(context.Background(), natsbus.Options{URL: url, Name: name, AckWait: 2 * time.Second, MaxDeliver: 3}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cleanup)
	return bus
}

// 跨服务链路（真实 PG + 内嵌 NATS）：core 的发件箱 relay 发出 incident.opened → ai 的消费者在同一事务里过门闩并入队
// 任务；重复投递不重复入队。反向：ai 的自监控通知进发件箱 → relay 发出 reborn.ai.runner.alert → core 侧订阅收到一次。
func TestIntegration_CrossServiceBus(t *testing.T) {
	dsn := dbtest.DSN(t)
	d, cleanup, err := data.NewData(&conf.Data{Database: &kitconf.Database{Source: dsn}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cleanup)
	ctx := context.Background()
	for _, sql := range []string{
		"TRUNCATE TABLE agent_budget, agent_run, agent_task, agent_profile_history, agent_profile CASCADE",
		"TRUNCATE TABLE agent_event_outbox, agent_event_consumed",
		"DELETE FROM system_event_outbox WHERE producer = 'core' AND topic = 'incident.opened' AND key = 'it-cross'",
	} {
		if _, err := d.Pool.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	url := startNATS(t)
	coreBus := connect(t, url, "core")
	aiBus := connect(t, url, "ai")
	logger := slog.New(slog.DiscardHandler)

	// ai 侧：消费者（真实任务仓储 + 门闩）。
	store := data.NewEventStore(d, aiBus, logger)
	tasks := bizagent.NewTaskUsecase(&bizagent.Deps{Tasks: dataagent.NewTaskRepo(d), Config: bizagent.Config{Enabled: true}})
	consumer := bizagent.NewIncidentConsumer(tasks, data.NewTxManager(d), store, logger)
	sub, err := aiBus.Subscribe(natsbus.Subscription{
		Name:    bizagent.IncidentConsumerName + "-it",
		Filter:  []string{eventbus.Subject(events.ProducerCore, events.TopicIncidentOpened)},
		Handler: consumer.Handle,
	})
	if err != nil {
		t.Fatal(err)
	}
	subCtx, stop := context.WithCancel(ctx)
	go func() { _ = sub.Start(subCtx) }()
	t.Cleanup(func() { stop(); _ = sub.Stop(context.Background()) })

	// core 侧：往发件箱写一条故障事件，relay 一轮。
	incidentID := "018f3e1a-7b1c-7cc1-9d2a-3f5e7a9b0a01"
	payload, _ := json.Marshal(events.IncidentOpened{IncidentID: incidentID, Number: "INC-IT", Title: "cross-service", Severity: 2, Reason: "opened"})
	evID, _ := idgen.NewID()
	ev := &eventbus.Event{ID: evID, Producer: events.ProducerCore, Topic: events.TopicIncidentOpened, Key: "it-cross", Time: time.Now(), Version: eventbus.SchemaVersion, Payload: payload}
	if _, err := d.Pool.Exec(ctx, eventbus.OutboxInsertSQL("system_event_outbox"), eventbus.OutboxInsertArgs(ev)...); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = d.Pool.Exec(context.Background(), "DELETE FROM system_event_outbox WHERE id = $1", evID)
	})
	relay, err := pgoutbox.NewRelay("core-relay-it", pgoutbox.Standard(d.Pool, "system_event_outbox"), coreBus, logger)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := relay(ctx); err != nil || n < 1 {
		t.Fatalf("relay = %d, %v", n, err)
	}
	waitFor(t, func() bool {
		var n int
		_ = d.Pool.QueryRow(ctx, "SELECT count(*) FROM agent_task WHERE incident_id = $1::uuid", incidentID).Scan(&n)
		return n == 1
	}, "agent task enqueued from the incident event")
	// 重复投递：再处理一次同一事件，门闩挡住，任务仍是一条。
	if err := consumer.Handle(ctx, ev); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := d.Pool.QueryRow(ctx, "SELECT count(*) FROM agent_task WHERE incident_id = $1::uuid", incidentID).Scan(&n); err != nil || n != 1 {
		t.Fatalf("tasks after redelivery = %d, %v", n, err)
	}

	// 反向：自监控通知 → 发件箱 → relay → core 侧订阅。
	got := make(chan *eventbus.Event, 4)
	coreSub, err := coreBus.Subscribe(natsbus.Subscription{
		Name: "core-ai-runner-alert-it", Filter: []string{eventbus.Subject(events.ProducerAI, events.TopicAIRunnerAlert)},
		Handler: func(_ context.Context, ev *eventbus.Event) error { got <- ev; return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = coreSub.Start(subCtx) }()
	t.Cleanup(func() { _ = coreSub.Stop(context.Background()) })
	if err := store.Notify(ctx, "agent.budget", "预算耗尽", "text", "budget:it"); err != nil {
		t.Fatal(err)
	}
	aiRelay, err := pgoutbox.NewRelay("ai-relay-it", data.NewOutbox(d), aiBus, logger)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := aiRelay(ctx); err != nil || n != 1 {
		t.Fatalf("ai relay = %d, %v", n, err)
	}
	select {
	case ev := <-got:
		var alert events.AIRunnerAlert
		if ev.Producer != events.ProducerAI || json.Unmarshal(ev.Payload, &alert) != nil || alert.Kind != "agent.budget" {
			t.Fatalf("alert event = %+v", ev)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("runner alert never reached the core-side subscriber")
	}
	var status int32
	if err := d.Pool.QueryRow(ctx, "SELECT status FROM agent_event_outbox LIMIT 1").Scan(&status); err != nil || status != eventbus.OutboxPublished {
		t.Fatalf("outbox row status = %d, %v", status, err)
	}
	// 保留期维护：刚发布的行不删；门闩清理同理。
	if expired, pruned, err := store.HousekeepOutbox(ctx, eventbus.OutboxPendingTTL, eventbus.OutboxRetention, 100); err != nil || expired != 0 || pruned != 0 {
		t.Fatalf("housekeep = %d, %d, %v", expired, pruned, err)
	}
}

func waitFor(t *testing.T, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}
