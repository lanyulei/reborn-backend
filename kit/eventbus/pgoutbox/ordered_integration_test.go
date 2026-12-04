//go:build integration

package pgoutbox

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/eventbus"
)

// memLocker 进程内的选主锁桩：held 为真表示别人持有。
type memLocker struct {
	held  bool
	tries int
}

func (l *memLocker) TryLock(context.Context, string) (func(), bool, error) {
	l.tries++
	if l.held {
		return nil, false, nil
	}
	l.held = true
	return func() { l.held = false }, true, nil
}

// failOnPub 对指定 id 的事件发布失败的发布面。
type failOnPub struct {
	failID string
	calls  []string
}

func (p *failOnPub) Publish(_ context.Context, ev *eventbus.Event) error {
	p.calls = append(p.calls, ev.ID)
	if ev.ID == p.failID {
		return errors.New("nats down")
	}
	return nil
}

// 保序 relay：未持锁不领取；持锁后按事件时间顺序发布；第 2 条失败 → 它与第 3 条放回、整条流退避（期间新入箱的也等着）；
// 退避到期后按原顺序补发，新事件排在最后。
func TestIntegration_OrderedRelay(t *testing.T) {
	ctx := context.Background()
	pool, table := newOutboxTable(t)
	ids := []string{"018f3e1a-0000-7000-8000-00000000a001", "018f3e1a-0000-7000-8000-00000000a002", "018f3e1a-0000-7000-8000-00000000a003"}
	base := time.Now().Add(-time.Minute)
	insert := func(id string, at time.Time) {
		ev := &eventbus.Event{ID: id, Producer: "monitor", Topic: "monitor.engine", Key: "ds-1", Time: at}
		if _, err := pool.Exec(ctx, eventbus.OutboxInsertSQL(table), eventbus.OutboxInsertArgs(ev)...); err != nil {
			t.Fatal(err)
		}
	}
	// 倒序插入：领取顺序靠事件时间排序，不靠插入顺序或 RETURNING 的顺序。
	for i := len(ids) - 1; i >= 0; i-- {
		insert(ids[i], base.Add(time.Duration(i)*time.Second))
	}
	pub := &failOnPub{failID: ids[1]}
	locker := &memLocker{held: true}
	relay, err := NewRelay("ordered-relay", Standard(pool, table), pub, slog.New(slog.DiscardHandler),
		RelayOptions{Ordered: true, Locker: locker, LockKey: "kit:test:ordered-relay"})
	if err != nil {
		t.Fatal(err)
	}
	status := func(id string) (int32, int32) {
		var s, a int32
		if err := pool.QueryRow(ctx, "SELECT status, attempts FROM "+table+" WHERE id = $1", id).Scan(&s, &a); err != nil {
			t.Fatal(err)
		}
		return s, a
	}
	// 别人持锁：不领取、不发布。
	if n, err := relay(ctx); err != nil || n != 0 || len(pub.calls) != 0 || locker.tries != 1 {
		t.Fatalf("relay without the lock = %d, %v, calls %v, tries %d", n, err, pub.calls, locker.tries)
	}
	locker.held = false
	// 持锁：第 1 条发布，第 2 条失败停下，第 3 条不发；不算循环出错。
	n, err := relay(ctx)
	if err != nil || n != 1 {
		t.Fatalf("relay() = %d, %v; want 1 published and no error", n, err)
	}
	if len(pub.calls) != 2 || pub.calls[0] != ids[0] || pub.calls[1] != ids[1] {
		t.Fatalf("publish calls = %v, want the first two in event-time order", pub.calls)
	}
	if s, _ := status(ids[0]); s != eventbus.OutboxPublished {
		t.Fatalf("first event status = %d, want published", s)
	}
	for _, id := range ids[1:] {
		if s, a := status(id); s != eventbus.OutboxPending || a != 1 {
			t.Fatalf("%s = %d/%d, want pending, released with the claim counted once", id, s, a)
		}
	}
	// 退避期内：行都可领取，但整条流等着；期间新入箱的事件也不发。
	const newID = "018f3e1a-0000-7000-8000-00000000a004"
	insert(newID, time.Now())
	pub.failID = ""
	if n, err := relay(ctx); err != nil || n != 0 || len(pub.calls) != 2 {
		t.Fatalf("relay() inside the stream backoff = %d, %v, calls %v; want nothing", n, err, pub.calls)
	}
	// 退避到期（第 1 次失败：2s）：按顺序补发第 2、3 条，再发新事件。
	time.Sleep(2100 * time.Millisecond)
	if n, err := relay(ctx); err != nil || n != 3 {
		t.Fatalf("relay() after the backoff = %d, %v; want 3", n, err)
	}
	want := []string{ids[0], ids[1], ids[1], ids[2], newID}
	if len(pub.calls) != len(want) {
		t.Fatalf("publish calls = %v, want %v", pub.calls, want)
	}
	for i := range want {
		if pub.calls[i] != want[i] {
			t.Fatalf("publish calls = %v, want %v", pub.calls, want)
		}
	}
	for _, id := range append(ids, newID) {
		if s, _ := status(id); s != eventbus.OutboxPublished {
			t.Fatalf("%s status = %d, want published", id, s)
		}
	}
}
