package biz

import "testing"

// Granted 是「审批即授权」的唯一判定：只有以「已完成」结束且审批证据满足 Reviewed(strict) 才放行；没有证据不放行。
func TestOutcomeGranted(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name          string
		o             Outcome
		lenient, hard bool
	}{
		{"completed without evidence", Outcome{Status: InstanceCompleted}, false, false},
		{"completed, nothing skipped, nobody approved", Outcome{Status: InstanceCompleted, Approval: &ApprovalEvidence{}}, true, false},
		{"completed, approvals skipped", Outcome{Status: InstanceCompleted, Approval: &ApprovalEvidence{SkippedApprovals: 1}}, false, false},
		{"completed, a human approved", Outcome{Status: InstanceCompleted, Approval: &ApprovalEvidence{HumanApprovals: 1, SkippedApprovals: 1}}, true, true},
		{"rejected despite approvals", Outcome{Status: InstanceRejected, Approval: &ApprovalEvidence{HumanApprovals: 1}}, false, false},
		{"cancelled", Outcome{Status: InstanceCancelled, Approval: &ApprovalEvidence{HumanApprovals: 1}}, false, false},
	} {
		if got := c.o.Granted(false); got != c.lenient {
			t.Errorf("%s: Granted(false) = %v, want %v", c.name, got, c.lenient)
		}
		if got := c.o.Granted(true); got != c.hard {
			t.Errorf("%s: Granted(true) = %v, want %v", c.name, got, c.hard)
		}
	}
	in := &Instance{Status: InstanceCompleted, Approval: &ApprovalEvidence{HumanApprovals: 1}}
	if o := OutcomeOf(in); !o.Completed() || o.Approval != in.Approval {
		t.Fatalf("OutcomeOf() = %+v", o)
	}
}
