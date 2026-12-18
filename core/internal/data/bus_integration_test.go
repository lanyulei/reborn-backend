//go:build integration

package data

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/events"
	"github.com/lanyulei/reborn/backend/kit/eventbus/pgoutbox"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/jackc/pgx/v5"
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

// 资源管理数据面的发件箱（cmdb 的对账语句里写入）由 core 代发：表结构与 core 自己的发件箱一致，core 的 relay 存储能
// 领取、退避、落定；保留期维护对两张表都做。
func TestIntegration_CmdbOutboxRelayedByCore(t *testing.T) {
	d := newCatalogIntegrationData(t)
	ctx := context.Background()
	const trace = "it-cmdb-outbox"
	t.Cleanup(func() { _, _ = d.Pool.Exec(ctx, "DELETE FROM cmdb_event_outbox WHERE trace_id = $1", trace) })
	insert := func(id string, ageSeconds float64) {
		t.Helper()
		if _, err := d.Pool.Exec(ctx, `INSERT INTO cmdb_event_outbox (id, producer, topic, key, trace_id, payload, event_time)
			VALUES ($1, $2, $3, $4, $5, $6::jsonb, now() - make_interval(secs => $7::float8))`, id, events.ProducerCore,
			events.TopicCmdbCISynced, "ci-1", trace, `{"ciId":"ci-1","externalId":"i-1","sourceId":"s-1"}`, ageSeconds); err != nil {
			t.Fatal(err)
		}
	}
	// claim 领取至多 10 行并挑出指定的一行（库里可能有别的用例留下的待发布行，一并落定，免得越积越多）。
	claim := func(id string) *pgoutbox.Row {
		t.Helper()
		rows, err := NewCmdbOutbox(d).RelayStore().Claim(ctx, 10, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		var mine *pgoutbox.Row
		for _, r := range rows {
			if r.Event.ID == id {
				mine = r
				continue
			}
			if err := NewCmdbOutbox(d).RelayStore().Done(ctx, r); err != nil {
				t.Fatal(err)
			}
		}
		return mine
	}
	state := func(id string) (status int32, gone bool) {
		t.Helper()
		err := d.Pool.QueryRow(ctx, `SELECT status FROM cmdb_event_outbox WHERE id = $1`, id).Scan(&status)
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, true
		}
		if err != nil {
			t.Fatal(err)
		}
		return status, false
	}

	id, _ := idgen.NewID()
	insert(id, 0)
	row := claim(id)
	var payload events.CmdbCISynced
	if row == nil || row.Event.Producer != events.ProducerCore || row.Event.Topic != events.TopicCmdbCISynced ||
		row.Event.Key != "ci-1" || json.Unmarshal(row.Event.Payload, &payload) != nil || payload.ExternalID != "i-1" {
		t.Fatalf("claimed row = %+v, payload = %s", row, rowText(row))
	}
	// 领取期间（租约内）不会再被领走。
	if again := claim("none"); again != nil {
		t.Fatal("a leased row must not be claimed twice")
	}
	if err := NewCmdbOutbox(d).RelayStore().Done(ctx, row); err != nil {
		t.Fatal(err)
	}
	if status, gone := state(id); gone || status != eventbus.OutboxPublished {
		t.Fatalf("after Done: status = %d, gone = %v, want published (%d)", status, gone, eventbus.OutboxPublished)
	}

	// 发布失败退避：回到待发布，下次可领取时间推后。
	id2, _ := idgen.NewID()
	insert(id2, 0)
	if row = claim(id2); row == nil {
		t.Fatal("the second row was not claimed")
	}
	if err := NewCmdbOutbox(d).RelayStore().Retry(ctx, row, time.Hour, "bus unavailable"); err != nil {
		t.Fatal(err)
	}
	if status, _ := state(id2); status != eventbus.OutboxPending {
		t.Fatalf("after Retry: status = %d, want pending", status)
	}
	if leak := claim("none"); leak != nil {
		t.Fatal("a row backing off must not be claimed before its next attempt")
	}

	// 保留期维护：入箱太久仍没发出去的放弃，落定已久的删除——core 自己的发件箱与这张一样处理。
	if _, err := d.Pool.Exec(ctx, `UPDATE cmdb_event_outbox SET event_time = now() - interval '8 days' WHERE id = $1`, id2); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Pool.Exec(ctx, `UPDATE cmdb_event_outbox SET publish_time = now() - interval '8 days' WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	if _, _, err := d.HousekeepOutbox(ctx, eventbus.OutboxPendingTTL, eventbus.OutboxRetention, 100); err != nil {
		t.Fatal(err)
	}
	if status, _ := state(id2); status != eventbus.OutboxGivenUp {
		t.Fatalf("a pending row older than the TTL must be given up, status = %d", status)
	}
	if _, gone := state(id); !gone {
		t.Fatal("a settled row past the retention must be pruned")
	}
}

func rowText(r *pgoutbox.Row) string {
	if r == nil {
		return "<nil>"
	}
	return r.Event.ID + " " + r.Event.Producer + " " + r.Event.Topic + " " + r.Event.Key + " " + string(r.Event.Payload)
}
