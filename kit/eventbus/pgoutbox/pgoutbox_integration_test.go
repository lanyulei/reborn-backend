//go:build integration

package pgoutbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/dbx/dbtest"
	"github.com/lanyulei/reborn/backend/kit/eventbus"

	"github.com/jackc/pgx/v5/pgxpool"
)

type fakePub struct {
	fail  bool
	calls []string
}

func (p *fakePub) Publish(_ context.Context, ev *eventbus.Event) error {
	p.calls = append(p.calls, ev.ID)
	if p.fail {
		return errors.New("nats down")
	}
	return nil
}

// newOutboxTable 建一张标准结构的临时发件箱表（用例结束时删除）。
func newOutboxTable(t *testing.T) (*pgxpool.Pool, string) {
	t.Helper()
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dbtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	table := fmt.Sprintf("kit_outbox_test_%d", time.Now().UnixNano()%1_000_000)
	if _, err := pool.Exec(ctx, strings.ReplaceAll(`CREATE TABLE __T__ (
		id uuid PRIMARY KEY, producer varchar(32) NOT NULL, topic varchar(128) NOT NULL, key varchar(128) NOT NULL DEFAULT '',
		trace_id varchar(64) NOT NULL DEFAULT '', payload jsonb NOT NULL DEFAULT '{}', event_time timestamptz NOT NULL DEFAULT now(),
		status smallint NOT NULL DEFAULT 1, attempts integer NOT NULL DEFAULT 0, next_time timestamptz NOT NULL DEFAULT now(),
		last_error varchar(512) NOT NULL DEFAULT '', publish_time timestamptz NULL)`, "__T__", table)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "DROP TABLE IF EXISTS "+table) })
	return pool, table
}

// relay：发布成功置已发布；NATS 不可用时按退避重试、不放弃；信封不合法才放弃。
func TestIntegration_RelayLifecycle(t *testing.T) {
	ctx := context.Background()
	pool, table := newOutboxTable(t)
	insert := func(ev *eventbus.Event) {
		if _, err := pool.Exec(ctx, eventbus.OutboxInsertSQL(table), eventbus.OutboxInsertArgs(ev)...); err != nil {
			t.Fatal(err)
		}
	}
	insert(&eventbus.Event{ID: "018f3e1a-0000-7000-8000-0000000000e1", Producer: "core", Topic: "a.b", Time: time.Now()})
	insert(&eventbus.Event{ID: "018f3e1a-0000-7000-8000-0000000000e2", Producer: "core", Topic: "a.c", Time: time.Now(), Payload: []byte(`{"x":1}`)})
	// 信封不合法（主题带通配）：绕过 Validate 直接写入。
	if _, err := pool.Exec(ctx, "INSERT INTO "+table+" (id, producer, topic) VALUES ($1, 'core', 'bad.>')", "018f3e1a-0000-7000-8000-0000000000e3"); err != nil {
		t.Fatal(err)
	}
	pub := &fakePub{fail: true}
	relay, err := NewRelay("test-relay", Standard(pool, table), pub, slog.New(slog.DiscardHandler), RelayOptions{})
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
	// NATS 不可用：两条合法的按退避重试（仍待发布、次数 1），不合法的放弃。
	if n, err := relay(ctx); err != nil || n != 3 {
		t.Fatalf("relay() = %d, %v", n, err)
	}
	if s, a := status("018f3e1a-0000-7000-8000-0000000000e1"); s != eventbus.OutboxPending || a != 1 {
		t.Fatalf("e1 after a failed publish = %d/%d, want pending with one attempt", s, a)
	}
	if s, _ := status("018f3e1a-0000-7000-8000-0000000000e3"); s != eventbus.OutboxGivenUp {
		t.Fatalf("invalid envelope status = %d, want given up", s)
	}
	// 退避期内领不到。
	if n, _ := relay(ctx); n != 0 {
		t.Fatalf("claimed %d rows inside the backoff", n)
	}
	if _, err := pool.Exec(ctx, "UPDATE "+table+" SET next_time = now() WHERE status = 1"); err != nil {
		t.Fatal(err)
	}
	pub.fail = false
	if n, err := relay(ctx); err != nil || n != 2 {
		t.Fatalf("relay() after recovery = %d, %v", n, err)
	}
	for _, id := range []string{"018f3e1a-0000-7000-8000-0000000000e1", "018f3e1a-0000-7000-8000-0000000000e2"} {
		if s, _ := status(id); s != eventbus.OutboxPublished {
			t.Fatalf("%s status = %d, want published", id, s)
		}
	}
	if len(pub.calls) != 4 {
		t.Fatalf("publish calls = %v", pub.calls)
	}
}

// 保留期维护：陈旧的待发布行被放弃（带说明），落定已久的行被删除，新鲜的行不动。
func TestIntegration_HousekeepOutbox(t *testing.T) {
	pool, table := newOutboxTable(t)
	ctx := context.Background()
	exec := func(ctx context.Context, sql string, args ...any) (int64, error) {
		tag, err := pool.Exec(ctx, sql, args...)
		return tag.RowsAffected(), err
	}
	insert := func(id string, status int32, eventAge, doneAge string) {
		t.Helper()
		if _, err := pool.Exec(ctx, "INSERT INTO "+table+" (id, producer, topic, status, event_time, publish_time) VALUES ($1, 'core', 'a.b', $2, now() - $3::interval, CASE WHEN $4 = '' THEN NULL ELSE now() - $4::interval END)",
			id, status, eventAge, doneAge); err != nil {
			t.Fatal(err)
		}
	}
	insert("018f3e1a-0000-7000-8000-0000000000a1", eventbus.OutboxPending, "8 days", "")
	insert("018f3e1a-0000-7000-8000-0000000000a2", eventbus.OutboxPending, "1 hour", "")
	insert("018f3e1a-0000-7000-8000-0000000000a3", eventbus.OutboxPublished, "9 days", "8 days")
	insert("018f3e1a-0000-7000-8000-0000000000a4", eventbus.OutboxPublished, "2 days", "1 day")
	expired, pruned, err := eventbus.HousekeepOutbox(ctx, exec, table, eventbus.OutboxPendingTTL, eventbus.OutboxRetention, 100)
	if err != nil || expired != 1 || pruned != 1 {
		t.Fatalf("housekeep = %d expired, %d pruned, %v", expired, pruned, err)
	}
	var status int32
	var reason string
	if err := pool.QueryRow(ctx, "SELECT status, last_error FROM "+table+" WHERE id = $1", "018f3e1a-0000-7000-8000-0000000000a1").Scan(&status, &reason); err != nil || status != eventbus.OutboxGivenUp || reason != eventbus.OutboxExpiredReason {
		t.Fatalf("stale pending row = %d %q %v", status, reason, err)
	}
	var n int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM "+table).Scan(&n); err != nil || n != 3 {
		t.Fatalf("rows after housekeeping = %d, %v", n, err)
	}
	// 第二轮：刚放弃的行还在保留期内，什么都不做。
	if expired, pruned, err := eventbus.HousekeepOutbox(ctx, exec, table, eventbus.OutboxPendingTTL, eventbus.OutboxRetention, 100); err != nil || expired != 0 || pruned != 0 {
		t.Fatalf("second housekeep = %d, %d, %v", expired, pruned, err)
	}
}
