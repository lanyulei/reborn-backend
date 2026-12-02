package natsbus

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/eventbus"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go/jetstream"
)

func startBus(t *testing.T) *Bus {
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
	bus, cleanup, err := Connect(context.Background(), Options{URL: srv.ClientURL(), Name: "test", AckWait: 2 * time.Second, MaxDeliver: 3}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}
	t.Cleanup(cleanup)
	return bus
}

func event(id, topic string) *eventbus.Event {
	return &eventbus.Event{ID: id, Producer: "core", Topic: topic, Key: "k", Time: time.Now().UTC(), Payload: []byte(`{"n":1}`)}
}

func runSub(t *testing.T, s *Subscriber) {
	t.Helper()
	go func() { _ = s.Start(context.Background()) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = s.Stop(ctx)
	})
}

func waitFor(t *testing.T, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timeout waiting for " + what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// 发布 → 订阅 → ack；重复发布同一 ID 被去重；过滤主题只收自己的。
func TestBus_PublishSubscribeAndDedup(t *testing.T) {
	bus := startBus(t)
	var got atomic.Int32
	sub, err := bus.Subscribe(Subscription{Name: "core-incident", Filter: []string{eventbus.Subject("core", "incident.>")}, Handler: func(_ context.Context, ev *eventbus.Event) error {
		if ev.Topic == "incident.opened" {
			got.Add(1)
		}
		return nil
	}, FetchWait: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	runSub(t, sub)
	ctx := context.Background()
	for range 2 {
		if err := bus.Publish(ctx, event("e1", "incident.opened")); err != nil {
			t.Fatal(err)
		}
	}
	if err := bus.Publish(ctx, event("e2", "ticket.created")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return got.Load() >= 1 }, "delivery")
	time.Sleep(300 * time.Millisecond)
	if got.Load() != 1 {
		t.Fatalf("delivered %d times, want exactly once (duplicate publish deduplicated, other topic filtered)", got.Load())
	}
	if _, err := bus.Subscribe(Subscription{Name: "bad name!", Filter: []string{"reborn.x"}, Handler: sub.spec.Handler}); err == nil {
		t.Fatal("invalid durable names must be rejected")
	}
	if _, err := bus.Subscribe(Subscription{Name: "x", Filter: []string{"other.>"}, Handler: sub.spec.Handler}); err == nil {
		t.Fatal("filters outside the prefix must be rejected")
	}
}

// 处理失败按退避重投，成功后 ack；Drop 与超过投递上限进死信；畸形消息进死信；panic 当失败处理。
func TestBus_RetryDropAndDeadLetter(t *testing.T) {
	bus := startBus(t)
	var attempts atomic.Int32
	var dead atomic.Int32
	sub, err := bus.Subscribe(Subscription{
		Name: "core-test", Filter: []string{eventbus.Subject("core", "t.>")}, MaxDeliver: 3, FetchWait: 200 * time.Millisecond,
		Handler: func(_ context.Context, ev *eventbus.Event) error {
			switch ev.Topic {
			case "t.flaky":
				if attempts.Add(1) < 2 {
					return errors.New("transient")
				}
				return nil
			case "t.drop":
				return eventbus.ErrDrop
			case "t.always":
				return errors.New("never works")
			case "t.panic":
				panic("boom")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	// 死信流的观察者。
	dlqSub, err := bus.dlq.CreateOrUpdateConsumer(context.Background(), jetstream.ConsumerConfig{Durable: "watch", AckPolicy: jetstream.AckExplicitPolicy})
	if err != nil {
		t.Fatal(err)
	}
	reasons := map[string]string{}
	go func() {
		for {
			batch, err := dlqSub.Fetch(10, jetstream.FetchMaxWait(200*time.Millisecond))
			if err != nil {
				return
			}
			for m := range batch.Messages() {
				ev, _ := eventbus.Decode(m.Data())
				if ev != nil {
					reasons[ev.ID] = m.Headers().Get("Reborn-Reason")
				}
				dead.Add(1)
				_ = m.Ack()
			}
		}
	}()
	runSub(t, sub)
	ctx := context.Background()
	for _, e := range []*eventbus.Event{event("flaky", "t.flaky"), event("drop", "t.drop"), event("always", "t.always"), event("panic", "t.panic")} {
		if err := bus.Publish(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	// 畸形消息：直接往流里发一条不是信封的内容。
	if _, err := bus.js.Publish(ctx, eventbus.Subject("core", "t.garbage"), []byte("not json")); err != nil {
		t.Fatal(err)
	}
	// 重投退避从 5 秒起：把 flaky 的第二次投递等出来要 5 秒以上，always / panic 到上限 3 次要 5+10 秒。
	waitFor(t, func() bool { return attempts.Load() >= 2 }, "flaky redelivery")
	deadline := time.Now().Add(40 * time.Second)
	for dead.Load() < 4 && time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
	}
	if dead.Load() != 4 {
		t.Fatalf("dead letters = %d, want drop + always + panic + garbage", dead.Load())
	}
	if !strings.Contains(reasons["always"], "max deliveries") || !strings.Contains(reasons["drop"], "drop event") || !strings.Contains(reasons["panic"], "panicked") {
		t.Fatalf("dead-letter reasons = %v", reasons)
	}
	if err := bus.Healthy(); err != nil {
		t.Fatal(err)
	}
	if n, err := bus.ConsumerPending(ctx, "core-test"); err != nil || n != 0 {
		t.Fatalf("pending = %d, %v", n, err)
	}
}

// 死信可以被读出并重放到原主题；重放后消费者再次收到（新的 Msg-Id 不被去重窗口吞掉）。
func TestBus_DeadLettersAndReplay(t *testing.T) {
	bus := startBus(t)
	var seen atomic.Int32
	pass := atomic.Bool{}
	sub, err := bus.Subscribe(Subscription{
		Name: "core-replay", Filter: []string{eventbus.Subject("core", "r.>")}, MaxDeliver: 1, FetchWait: 200 * time.Millisecond,
		Handler: func(context.Context, *eventbus.Event) error {
			seen.Add(1)
			if pass.Load() {
				return nil
			}
			return eventbus.ErrDrop
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	runSub(t, sub)
	ctx := context.Background()
	if err := bus.Publish(ctx, event("r1", "r.x")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return seen.Load() == 1 }, "first delivery")
	var letters []DeadLetter
	waitFor(t, func() bool {
		letters, _ = bus.DeadLetters(ctx, "core-replay", 10)
		return len(letters) == 1
	}, "dead letter")
	if letters[0].Event == nil || letters[0].Event.ID != "r1" || letters[0].Origin != "reborn.core.r.x" {
		t.Fatalf("dead letter = %+v", letters[0])
	}
	pass.Store(true)
	if err := bus.Replay(ctx, letters[0]); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return seen.Load() == 2 }, "replayed delivery")
}
