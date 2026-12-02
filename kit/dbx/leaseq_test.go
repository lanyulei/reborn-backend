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
