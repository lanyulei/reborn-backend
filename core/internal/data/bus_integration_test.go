//go:build integration

package data

import (
	"context"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/core/internal/pkg/txrun"
	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/idgen"
)

// core 的发件箱与消费门闩：PublishTx 在事务里写一行待发布事件（producer 固定为 core）；Consume 第一次放行、重复拒绝；
// PruneConsumed 只清过期的门闩。
func TestIntegration_CoreOutboxAndGate(t *testing.T) {
	d := newCatalogIntegrationData(t)
	ctx := context.Background()
	txm := NewTxManager(d)
	id, _ := idgen.NewID()
	t.Cleanup(func() {
		_, _ = d.Pool.Exec(context.Background(), "DELETE FROM system_event_outbox WHERE id = $1", id)
		_, _ = d.Pool.Exec(context.Background(), "DELETE FROM system_event_consumed WHERE consumer = 'it-test'")
	})
	if err := txm.WithinTx(ctx, func(tx txrun.Tx) error {
		return d.PublishTx(ctx, tx, &eventbus.Event{ID: id, Topic: "incident.opened", Key: "i1", Time: time.Now(), Payload: []byte(`{"incidentId":"i1"}`)})
	}); err != nil {
		t.Fatal(err)
	}
	var producer string
	var status int32
	if err := d.Pool.QueryRow(ctx, "SELECT producer, status FROM system_event_outbox WHERE id = $1", id).Scan(&producer, &status); err != nil {
		t.Fatal(err)
	}
	if producer != "core" || status != eventbus.OutboxPending {
		t.Fatalf("outbox row = %s/%d", producer, status)
	}
	if err := txm.WithinTx(ctx, func(tx txrun.Tx) error {
		return d.PublishTx(ctx, tx, &eventbus.Event{ID: "x", Topic: "Bad Topic"})
	}); err == nil {
		t.Fatal("an invalid envelope must be rejected before it reaches the table")
	}
	gate := func() bool {
		var fresh bool
		if err := txm.WithinTx(ctx, func(tx txrun.Tx) error {
			var err error
			fresh, err = d.Consume(ctx, tx, "it-test", id)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return fresh
	}
	if !gate() || gate() {
		t.Fatal("the gate must admit an event once and refuse the redelivery")
	}
	if n, err := d.PruneConsumed(ctx, (7 * 24 * time.Hour).Seconds(), 100); err != nil || n != 0 {
		t.Fatalf("prune within retention = %d, %v", n, err)
	}
	if _, err := d.Pool.Exec(ctx, "UPDATE system_event_consumed SET consume_time = now() - interval '8 days' WHERE consumer = 'it-test'"); err != nil {
		t.Fatal(err)
	}
	if n, err := d.PruneConsumed(ctx, (7 * 24 * time.Hour).Seconds(), 100); err != nil || n != 1 {
		t.Fatalf("prune past retention = %d, %v", n, err)
	}
}
