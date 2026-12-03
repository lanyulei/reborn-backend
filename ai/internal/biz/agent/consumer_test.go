package biz

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/events"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

type memTx struct{}

func (memTx) Exec(context.Context, string, ...any) (int64, error) { return 1, nil }
func (memTx) QueryRow(context.Context, string, ...any) txrun.Row  { return nil }

type memTxm struct{}

func (memTxm) WithinTx(_ context.Context, fn func(tx txrun.Tx) error) error { return fn(memTx{}) }

type memGate struct{ seen map[string]bool }

func (g *memGate) Consume(_ context.Context, _ txrun.Tx, consumer, id string) (bool, error) {
	if g.seen == nil {
		g.seen = map[string]bool{}
	}
	k := consumer + "|" + id
	if g.seen[k] {
		return false, nil
	}
	g.seen[k] = true
	return true, nil
}

type enqueueRecorder struct {
	stubTasks
	tasks []*Task
}

func (r *enqueueRecorder) EnqueueTx(_ context.Context, _ Tx, t *Task) error {
	r.tasks = append(r.tasks, t)
	return nil
}

func TestIncidentConsumer(t *testing.T) {
	rec := &enqueueRecorder{}
	uc := NewTaskUsecase(&Deps{Tasks: rec, Config: Config{Enabled: true}})
	c := NewIncidentConsumer(uc, memTxm{}, &memGate{}, slog.New(slog.DiscardHandler))
	payload, _ := json.Marshal(events.IncidentOpened{IncidentID: "i1", Number: "INC-1", Title: "db down", Severity: 1, Reason: "opened"})
	ev := &eventbus.Event{ID: "e1", Producer: events.ProducerCore, Topic: events.TopicIncidentOpened, Payload: payload}
	if err := c.Handle(context.Background(), ev); err != nil {
		t.Fatal(err)
	}
	// 重复投递：门闩挡住，不再入队。
	if err := c.Handle(context.Background(), ev); err != nil {
		t.Fatal(err)
	}
	if len(rec.tasks) != 1 || rec.tasks[0].Kind != KindDiagnose || rec.tasks[0].IncidentNumber != "INC-1" || rec.tasks[0].Reason != "opened" {
		t.Fatalf("tasks = %+v", rec.tasks)
	}
	// 复盘主题 → 经验沉淀任务，按版本去重键。
	payload, _ = json.Marshal(events.IncidentOpened{IncidentID: "i1", Number: "INC-1", Reason: "postmortem", Kind: KindPostmortem, Version: 2})
	if err := c.Handle(context.Background(), &eventbus.Event{ID: "e2", Topic: events.TopicIncidentPostmortem, Payload: payload}); err != nil {
		t.Fatal(err)
	}
	if len(rec.tasks) != 2 || rec.tasks[1].Kind != KindPostmortem || rec.tasks[1].PeriodKey != "pm:v2" {
		t.Fatalf("postmortem task = %+v", rec.tasks[1])
	}
	// 演练故障不起任务；坏载荷进死信。
	payload, _ = json.Marshal(events.IncidentOpened{IncidentID: "i2", IsDrill: true})
	if err := c.Handle(context.Background(), &eventbus.Event{ID: "e3", Topic: events.TopicIncidentOpened, Payload: payload}); err != nil || len(rec.tasks) != 2 {
		t.Fatalf("drill = %v, tasks = %d", err, len(rec.tasks))
	}
	if err := c.Handle(context.Background(), &eventbus.Event{ID: "e4", Topic: events.TopicIncidentOpened, Payload: json.RawMessage(`{"incidentId":""}`)}); !errors.Is(err, eventbus.ErrDrop) {
		t.Fatalf("bad payload = %v", err)
	}
}
