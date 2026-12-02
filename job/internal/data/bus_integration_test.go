//go:build integration

package data

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/job/internal/biz"
	"github.com/lanyulei/reborn/backend/kit/eventbus/events"
	"github.com/lanyulei/reborn/backend/kit/jobcontract"
)

type outboxRow struct {
	Status  int32
	Delayed bool // next_time 在未来（延后发布）
	Payload events.JobExecutionFinished
}

func (e *env) outbox(execID string) []outboxRow {
	e.t.Helper()
	rows, err := e.d.Pool.Query(context.Background(),
		`SELECT status, next_time > now() + interval '1 minute', payload::text FROM job_event_outbox WHERE key = $1 ORDER BY event_time`, execID)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	var out []outboxRow
	for rows.Next() {
		var r outboxRow
		var raw string
		if err := rows.Scan(&r.Status, &r.Delayed, &raw); err != nil {
			e.t.Fatal(err)
		}
		if err := json.Unmarshal([]byte(raw), &r.Payload); err != nil {
			e.t.Fatal(err)
		}
		out = append(out, r)
	}
	return out
}

// 接入总线的引擎：执行到达终态时在同一事务写结束事件；租约过期置「结果未知」时写延后 5 分钟的事件；节点在宽限期内
// 恢复上报时撤回它；真实终态到来时撤回旧事件只留新的。未接入总线的引擎什么都不写。
func TestIntegration_ExecutionFinishedOutbox(t *testing.T) {
	e := newEnv(t)
	e.exec(`TRUNCATE TABLE job_event_outbox`)
	runnerID := e.runner("")

	// 未接入总线：Finish 不写发件箱。
	quiet := e.execution(execSpec{})
	e.claim(runnerID, "", quiet)
	if err := e.repo.Finish(ctxb(), quiet, func(biz.ExecState) (*biz.FinishMutation, error) {
		return &biz.FinishMutation{Status: jobcontract.StatusSuccess}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if n := e.count(`SELECT count(*) FROM job_event_outbox`); n != 0 {
		t.Fatalf("a non-publishing engine wrote %d outbox rows", n)
	}

	e.repo = NewExecutionRepo(e.d, true)
	// 正常结束：一条立即发布的事件，载荷带执行 ID 与状态。
	done := e.execution(execSpec{})
	e.claim(runnerID, "", done)
	if err := e.repo.Finish(ctxb(), done, func(biz.ExecState) (*biz.FinishMutation, error) {
		return &biz.FinishMutation{Status: jobcontract.StatusFailed, Error: "boom"}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if rows := e.outbox(done); len(rows) != 1 || rows[0].Delayed || rows[0].Status != 1 || rows[0].Payload.Status != jobcontract.StatusFailed || rows[0].Payload.ExecutionID != done {
		t.Fatalf("outbox after finish = %+v", rows)
	}

	// 租约过期 → 结果未知：延后发布；节点恢复上报：撤回；再次过期后真正结束：只剩一条即时的真实结果。
	lost := e.execution(execSpec{})
	e.claim(runnerID, "", lost)
	e.expire(lost)
	if n, err := e.repo.ExpireLeases(ctxb(), biz.LeaseExpiredReason, 10); err != nil || n != 1 {
		t.Fatalf("ExpireLeases() = %d, %v", n, err)
	}
	if rows := e.outbox(lost); len(rows) != 1 || !rows[0].Delayed || rows[0].Payload.Status != jobcontract.StatusUnknown {
		t.Fatalf("outbox after lease expiry = %+v", rows)
	}
	if revived, _, err := e.report(lost, biz.ReportMutation{Revive: true, Lease: time.Minute}); err != nil || !revived {
		t.Fatalf("report after expiry: revived = %v, err = %v", revived, err)
	}
	if rows := e.outbox(lost); len(rows) != 0 {
		t.Fatalf("a revived execution must withdraw the pending unknown event, got %+v", rows)
	}
	if err := e.repo.Finish(ctxb(), lost, func(biz.ExecState) (*biz.FinishMutation, error) {
		return &biz.FinishMutation{Status: jobcontract.StatusSuccess}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if rows := e.outbox(lost); len(rows) != 1 || rows[0].Delayed || rows[0].Payload.Status != jobcontract.StatusSuccess {
		t.Fatalf("outbox after the real finish = %+v", rows)
	}
}
