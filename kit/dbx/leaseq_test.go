package dbx

import (
	"strings"
	"testing"
)

func TestLeaseQueue_ClaimSQL(t *testing.T) {
	t.Parallel()
	q := LeaseQueue{Table: "incident_action", Pending: 1}
	sql := q.ClaimSQL("t.id::text, t.attempts", "")
	for _, want := range []string{
		"UPDATE incident_action t SET attempts = t.attempts + 1, next_time = now() + make_interval(secs => $2::float8)",
		"WHERE p.status = 1 AND p.next_time <= now() ORDER BY p.next_time, p.id LIMIT $1 FOR UPDATE SKIP LOCKED",
		"RETURNING t.id::text, t.attempts",
	} {
		if !strings.Contains(sql, want) {
			t.Fatalf("claim sql missing %q:\n%s", want, sql)
		}
	}
	// 额外条件接在待处理谓词之后；工单表的列名与 update_time 触发列。
	tk := LeaseQueue{Table: "ticket_action", Pending: 1, ErrorCol: "message", DoneCol: "-", TouchCol: "update_time"}
	sql = tk.ClaimSQL("t.id", "(p.kind = $3) = $4")
	if !strings.Contains(sql, "p.next_time <= now() AND ((p.kind = $3) = $4) ORDER BY") || !strings.Contains(sql, ", update_time = now()\n WHERE") {
		t.Fatalf("claim sql with extra where / touch column:\n%s", sql)
	}
}

func TestLeaseQueue_OrderCol(t *testing.T) {
	t.Parallel()
	q := NewLeaseQueue(LeaseQueue{Table: "x_outbox", Pending: 1, OrderCol: "event_time"})
	if sql := q.ClaimSQL("t.id", ""); !strings.Contains(sql, "ORDER BY p.event_time, p.id LIMIT $1") || !strings.Contains(sql, "p.next_time <= now()") {
		t.Fatalf("ClaimSQL with OrderCol = %s", sql)
	}
}

func TestLeaseQueue_BacklogSQL(t *testing.T) {
	t.Parallel()
	q := LeaseQueue{Table: "incident_action", Pending: 1}
	if got, want := q.BacklogSQL(""), "SELECT count(*), min(p.create_time) FROM incident_action p WHERE p.status = 1"; got != want {
		t.Fatalf("BacklogSQL() = %q, want %q", got, want)
	}
	m := LeaseQueue{Table: "monitor_alert_action", Pending: 1, CreatedCol: "enqueue_time", StatusCol: "state"}
	if got, want := m.BacklogSQL("p.kind <> 3"), "SELECT count(*), min(p.enqueue_time) FROM monitor_alert_action p WHERE p.state = 1 AND (p.kind <> 3)"; got != want {
		t.Fatalf("BacklogSQL(where) = %q, want %q", got, want)
	}
}

func TestLeaseQueue_Columns(t *testing.T) {
	t.Parallel()
	status, attempts, next, lastErr, done := LeaseQueue{Table: "x"}.cols()
	if status != "status" || attempts != "attempts" || next != "next_time" || lastErr != "last_error" || done != "done_time" {
		t.Fatalf("defaults = %s %s %s %s %s", status, attempts, next, lastErr, done)
	}
	if _, _, _, _, done := (LeaseQueue{Table: "x", DoneCol: "-"}).cols(); done != "" {
		t.Fatalf("DoneCol \"-\" must mean no done column, got %q", done)
	}
}

func TestLeaseQueue_Guards(t *testing.T) {
	t.Parallel()
	// 字符串枚举的待处理状态按字面量拼入。
	q := NewLeaseQueue(LeaseQueue{Table: "k8s_change", Pending: "pend'ing"})
	if sql := q.ClaimSQL("t.id", ""); !strings.Contains(sql, "p.status = 'pend''ing'") {
		t.Fatalf("string pending must be quoted:\n%s", sql)
	}
	for name, bad := range map[string]LeaseQueue{
		"table":   {Table: "x; DROP TABLE y", Pending: 1},
		"column":  {Table: "x", Pending: 1, StatusCol: "a b"},
		"done":    {Table: "x", Pending: 1, DoneCol: "d)"},
		"pending": {Table: "x", Pending: 1.5},
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s: expected panic", name)
				}
			}()
			NewLeaseQueue(bad)
		}()
	}
}

func TestLeaseQueue_NamedPending(t *testing.T) {
	t.Parallel()
	type status int32
	q := NewLeaseQueue(LeaseQueue{Table: "x", Pending: status(3)})
	if got, want := q.BacklogSQL(""), "SELECT count(*), min(p.create_time) FROM x p WHERE p.status = 3"; got != want {
		t.Fatalf("named int pending: %q", got)
	}
}
