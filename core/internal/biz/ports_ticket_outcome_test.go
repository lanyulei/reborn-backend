package biz

import (
	"context"
	"errors"
	"testing"

	bizk8s "github.com/lanyulei/reborn/backend/core/internal/biz/k8s"
	bizticket "github.com/lanyulei/reborn/backend/core/internal/biz/ticket"
	bizworkflow "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// outcomeTicketReader 工单只读仓储的桩：只实现加锁读 LockTx（补查必须走它，普通 Get 调用即 panic），记下收到的事务。
type outcomeTicketReader struct {
	bizticket.TicketReader
	t     *bizticket.Ticket
	err   error
	gotTx *txrun.Tx
}

func (r outcomeTicketReader) LockTx(_ context.Context, tx txrun.Tx, _ string) (*bizticket.Ticket, error) {
	if r.gotTx != nil {
		*r.gotTx = tx
	}
	return r.t, r.err
}

// evidenceLookup 流程实例查找的桩，只提供审批证据的统计；记下每次被问的 (业务类型 / 业务 ID / 排除的人) 与事务。
type evidenceLookup struct {
	bizworkflow.InstanceLookup
	ev    bizworkflow.ApprovalEvidence
	calls []string
	txs   []txrun.Tx
}

func (l *evidenceLookup) ApprovalEvidenceTx(_ context.Context, tx txrun.Tx, businessType, businessID, except string) (bizworkflow.ApprovalEvidence, error) {
	l.calls = append(l.calls, businessType+"/"+businessID+"/"+except)
	l.txs = append(l.txs, tx)
	return l.ev, nil
}

type outcomeTxm struct{}

func (outcomeTxm) WithinTx(_ context.Context, fn func(tx txrun.Tx) error) error { return fn(nil) }

// outcomeTx 可辨识的事务句柄（只用来核对「同一事务」，不执行任何语句）。
type outcomeTx struct {
	txrun.Tx
	name string
}

// 工单端口的「流程结论」补查：进行中 → 未结束；以「已完成」结束的以提单人为排除对象补查一次审批证据，放行与否
// 仍只问 Outcome.Granted；其它终态不查证据。容器平台拿到的是实例终态 + 两个布尔值。工单一律经调用方的事务
// 加锁读（LockTx），审批证据也在同一事务里查——监听器事务提交前读到旧状态就会两头落空。
func TestTicketPortOutcome(t *testing.T) {
	t.Parallel()
	var lockedTx txrun.Tx
	newPort := func(tk *bizticket.Ticket, ev bizworkflow.ApprovalEvidence) (*TicketPort, *evidenceLookup) {
		lookup := &evidenceLookup{ev: ev}
		return &TicketPort{Ticket: outcomeTicketReader{t: tk, gotTx: &lockedTx}, Runtime: bizworkflow.NewRuntimeUsecase(bizworkflow.RuntimeDeps{Lookup: lookup, Txs: outcomeTxm{}})}, lookup
	}
	ctx := context.Background()
	tx := outcomeTx{name: "recheck"}

	port, lookup := newPort(&bizticket.Ticket{ID: "t1", Creator: "alice", Status: bizticket.StatusProcessing}, bizworkflow.ApprovalEvidence{})
	if out, finished, err := port.Outcome(ctx, tx, "t1"); err != nil || finished || out.Status != 0 || len(lookup.calls) != 0 {
		t.Fatalf("Outcome(processing) = %+v, %v, %v (evidence calls %v); want not finished and no evidence lookup", out, finished, err, lookup.calls)
	}
	if lockedTx != tx {
		t.Fatalf("ticket locked in tx %v, want the caller's tx", lockedTx)
	}

	port, lookup = newPort(&bizticket.Ticket{ID: "t1", Creator: "alice", Status: bizticket.StatusCompleted}, bizworkflow.ApprovalEvidence{HumanApprovals: 1})
	st, outcome, finished, err := port.TicketOutcome(ctx, tx, "t1")
	if err != nil || !finished || st != bizk8s.TicketApproved || outcome != (bizk8s.ApprovalOutcome{Reviewed: true, Approved: true}) {
		t.Fatalf("TicketOutcome(completed, approved by a human) = %d, %+v, %v, %v", st, outcome, finished, err)
	}
	if len(lookup.calls) != 1 || lookup.calls[0] != bizticket.BusinessType+"/t1/alice" {
		t.Fatalf("evidence lookup calls = %v, want one for the ticket excluding its creator", lookup.calls)
	}
	if lockedTx != tx || lookup.txs[0] != tx {
		t.Fatalf("ticket locked in tx %v, evidence read in tx %v; want both in the caller's tx", lockedTx, lookup.txs[0])
	}

	port, _ = newPort(&bizticket.Ticket{ID: "t1", Creator: "alice", Status: bizticket.StatusCompleted}, bizworkflow.ApprovalEvidence{SkippedApprovals: 1})
	if st, outcome, finished, err := port.TicketOutcome(ctx, tx, "t1"); err != nil || !finished || st != bizk8s.TicketApproved || outcome != (bizk8s.ApprovalOutcome{}) {
		t.Fatalf("TicketOutcome(completed, approvals skipped) = %d, %+v, %v, %v; want approved status with nothing granted", st, outcome, finished, err)
	}

	port, lookup = newPort(&bizticket.Ticket{ID: "t1", Creator: "alice", Status: bizticket.StatusRejected}, bizworkflow.ApprovalEvidence{HumanApprovals: 1})
	if st, outcome, finished, err := port.TicketOutcome(ctx, tx, "t1"); err != nil || !finished || st != bizk8s.TicketRejected || outcome != (bizk8s.ApprovalOutcome{}) || len(lookup.calls) != 0 {
		t.Fatalf("TicketOutcome(rejected) = %d, %+v, %v, %v (evidence calls %v); want rejected without evidence lookup", st, outcome, finished, err, lookup.calls)
	}

	boom := errors.New("boom")
	port = &TicketPort{Ticket: outcomeTicketReader{err: boom}}
	if _, _, _, err := port.TicketOutcome(ctx, tx, "t1"); !errors.Is(err, boom) {
		t.Fatalf("TicketOutcome(reader error) = %v, want the reader error", err)
	}
}
