package biz

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/events"
	jc "github.com/lanyulei/reborn/backend/kit/jobcontract"
)

type gateFake struct{ seen map[string]bool }

func (g *gateFake) Consume(_ context.Context, _ Tx, consumer, id string) (bool, error) {
	key := consumer + "/" + id
	if g.seen[key] {
		return false, nil
	}
	g.seen[key] = true
	return true, nil
}

type notifyQueueFake struct {
	byID    map[string]*FinishedExecution
	claimed []string
}

func (q *notifyQueueFake) ClaimTx(context.Context, Tx) (*FinishedExecution, error) { return nil, nil }

func (q *notifyQueueFake) ClaimByIDTx(_ context.Context, _ Tx, id string) (*FinishedExecution, error) {
	q.claimed = append(q.claimed, id)
	e := q.byID[id]
	delete(q.byID, id)
	return e, nil
}

type notifierFake struct{ sent []Notice }

func (n *notifierFake) NotifyTx(_ context.Context, _ Tx, notice Notice) error {
	n.sent = append(n.sent, notice)
	return nil
}

type txmFake struct{}

func (txmFake) WithinTx(_ context.Context, fn func(tx Tx) error) error { return fn(nil) }

func finishedEvent(id, execID string, status int32) *eventbus.Event {
	raw, _ := json.Marshal(events.JobExecutionFinished{ExecutionID: execID, Status: status})
	return &eventbus.Event{ID: id, Producer: events.ProducerJob, Topic: events.TopicJobExecutionFinished, Payload: raw}
}

// 作业结束事件：按 ID 领取并通知；重复投递过门闩不再处理；已由轮询通知过（领不到）不再通知；
// 执行人自己取消的不通知；载荷不合法直接进死信。
func TestFinishedConsumer_Handle(t *testing.T) {
	t.Parallel()
	const exec1, exec2 = "018f3e1a-0000-7000-8000-00000000e001", "018f3e1a-0000-7000-8000-00000000e002"
	q := &notifyQueueFake{byID: map[string]*FinishedExecution{
		exec1: {ID: exec1, Name: "deploy", Status: jc.StatusFailed, Trigger: jc.TriggerSchedule, Creator: "u1"},
		exec2: {ID: exec2, Name: "x", Status: jc.StatusCanceled, Trigger: jc.TriggerManual, Creator: "u1"},
	}}
	n := &notifierFake{}
	c := NewFinishedConsumer(NewNotifyUsecase(txmFake{}, q, n, "https://ops.example.com"), &gateFake{seen: map[string]bool{}})
	ctx := context.Background()
	if err := c.Handle(ctx, finishedEvent("ev1", exec1, jc.StatusFailed)); err != nil || len(n.sent) != 1 {
		t.Fatalf("first delivery: err = %v, sent = %d", err, len(n.sent))
	}
	if err := c.Handle(ctx, finishedEvent("ev1", exec1, jc.StatusFailed)); err != nil || len(n.sent) != 1 || len(q.claimed) != 1 {
		t.Fatalf("redelivery must be absorbed by the gate: err = %v, sent = %d, claimed = %v", err, len(n.sent), q.claimed)
	}
	if err := c.Handle(ctx, finishedEvent("ev2", exec1, jc.StatusFailed)); err != nil || len(n.sent) != 1 {
		t.Fatalf("already notified (nothing to claim): err = %v, sent = %d", err, len(n.sent))
	}
	if err := c.Handle(ctx, finishedEvent("ev3", exec2, jc.StatusCanceled)); err != nil || len(n.sent) != 1 {
		t.Fatalf("a manual cancel must not notify: err = %v, sent = %d", err, len(n.sent))
	}
	err := c.Handle(ctx, &eventbus.Event{ID: "ev4", Producer: "job", Topic: "execution.finished", Payload: []byte(`{"executionId":"nope"}`)})
	if !errors.Is(err, eventbus.ErrDrop) {
		t.Fatalf("bad payload must be dropped, got %v", err)
	}
}
