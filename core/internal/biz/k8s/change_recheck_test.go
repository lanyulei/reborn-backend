package biz

import (
	"context"
	"errors"
	"testing"

	kc "github.com/lanyulei/reborn/backend/kit/k8scontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// outcomeViewers 挂接后补查工单流程结论的桩：按设定报告「已结束 + 结论」、「还在审批」或报错，并记下被问过几次。
type outcomeViewers struct {
	status   int32
	outcome  ApprovalOutcome
	finished bool
	err      error
	asked    []string
}

func (v *outcomeViewers) CanViewTicket(context.Context, string, string) (bool, error) {
	return false, nil
}

func (v *outcomeViewers) TicketOutcome(_ context.Context, _ txrun.Tx, ticketID string) (int32, ApprovalOutcome, bool, error) {
	v.asked = append(v.asked, ticketID)
	return v.status, v.outcome, v.finished, v.err
}

// 提单与挂接之间流程已经走完（审批人手快、或流程里只有自动环节）：监听器触发时按工单找不到变更单（ticket_id
// 还是空），结果落空。挂接成功后必须再看一眼工单的流程结论，已结束的按与监听器相同的口径补落——否则变更单
// 永远停在待审批（SweepOrphans 只清没有工单的）。补查或补落出错都只记日志：变更单与工单都已落库，调用方必须
// 照常拿到 K8S_CHANGE_SUBMITTED（否则前端以为提交失败、用户重提一张）。
func TestChangeSubmitRechecksTicketAfterAttach(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		viewers    *outcomeViewers
		wantStatus int32
		wantMsg    string
		wantIdent  bool
	}{
		{"流程已通过且有人审批：补落为已批准", &outcomeViewers{status: TicketApproved, outcome: ApprovalOutcome{Reviewed: true, Approved: true}, finished: true}, kc.ChangeApproved, "", true},
		{"流程已通过但无人审批：补落为未通过", &outcomeViewers{status: TicketApproved, finished: true}, kc.ChangeRejected, msgUnreviewed, false},
		{"流程已驳回：补落为未通过", &outcomeViewers{status: TicketRejected, finished: true}, kc.ChangeRejected, "审批被驳回", false},
		{"流程仍在审批：保持待审批，等监听器", &outcomeViewers{finished: false}, kc.ChangePending, "", false},
		{"补查失败：只记日志，变更单照常提交", &outcomeViewers{err: errors.New("boom")}, kc.ChangePending, "", false},
		{"补落失败（结论不是终态，Resolve 报错）：只记日志，变更单照常提交", &outcomeViewers{status: 1, finished: true}, kc.ChangePending, "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newChangeFakes()
			uc, planes, _ := newChangeUC(f)
			uc.viewers = tc.viewers
			id := submit(t, f, planes)
			c := f.changes[id]
			if c.TicketID != "ticket-1" || len(tc.viewers.asked) != 1 || tc.viewers.asked[0] != "ticket-1" {
				t.Fatalf("change = %+v, recheck asked = %v; want the ticket attached and rechecked exactly once", c, tc.viewers.asked)
			}
			if c.Status != tc.wantStatus || c.Message != tc.wantMsg {
				t.Fatalf("change status = %d message = %q, want %d %q", c.Status, c.Message, tc.wantStatus, tc.wantMsg)
			}
			if (f.requester[id] != nil) != tc.wantIdent {
				t.Fatalf("execution identity recorded = %v, want %v", f.requester[id] != nil, tc.wantIdent)
			}
		})
	}
}

// 流程在发起时即结束的工单不再补查（submit 已按零结论落账）；没有装配补查能力（viewers 为 nil）时也不补查。
func TestChangeSubmitSkipsRecheckWhenFinishedOnCreate(t *testing.T) {
	t.Parallel()
	f := newChangeFakes()
	f.ticketStatus = TicketApproved
	uc, planes, _ := newChangeUC(f)
	v := &outcomeViewers{status: TicketApproved, outcome: ApprovalOutcome{Reviewed: true, Approved: true}, finished: true}
	uc.viewers = v
	id := submit(t, f, planes)
	if len(v.asked) != 0 {
		t.Fatalf("recheck asked = %v, want none for a flow that finished on creation", v.asked)
	}
	if c := f.changes[id]; c.Status != kc.ChangeRejected || c.Message != msgUnreviewed {
		t.Fatalf("change = %+v, want rejected as unreviewed (finished on creation)", c)
	}
}

// Resolve 只认四个终态：别的值不是流程结束，不能悄悄落成「未通过」——报错、变更单不动。
func TestChangeResolveRejectsNonTerminalStatus(t *testing.T) {
	t.Parallel()
	f := newChangeFakes()
	_, planes, syncer := newChangeUC(f)
	id := submit(t, f, planes)
	err := syncer.Resolve(context.Background(), nil, "ticket-1", 1, ApprovalOutcome{Reviewed: true, Approved: true})
	if err == nil {
		t.Fatal("Resolve(running status) error = nil, want an error")
	}
	if c := f.changes[id]; c.Status != kc.ChangePending || c.Message != "" {
		t.Fatalf("change = %+v, want still pending", c)
	}
	if err := syncer.Resolve(context.Background(), nil, "ticket-1", TicketTerminated, ApprovalOutcome{}); err != nil {
		t.Fatalf("Resolve(terminated) error = %v", err)
	}
	if c := f.changes[id]; c.Status != kc.ChangeRejected || c.Message != "审批流程被终止" {
		t.Fatalf("change = %+v, want rejected as terminated", c)
	}
}
