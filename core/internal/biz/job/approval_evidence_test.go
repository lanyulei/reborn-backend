package biz

import (
	"context"
	"slices"
	"testing"
)

// approvalWriter 记录审批结果的执行仓储桩。
type approvalWriter struct {
	ExecutionWriter
	got []bool
	why []string
}

func (w *approvalWriter) ResolveApprovalTx(_ context.Context, _ Tx, _ string, approved bool, reason string) (int64, error) {
	w.got, w.why = append(w.got, approved), append(w.why, reason)
	return 1, nil
}

// 「流程走完」不等于有人审批过：流程引擎给出的结论说没有人审批过时按未通过落账；本来就不通过（驳回 / 撤回）
// 时不看结论。判定规则本身在 workflow 域（ApprovalEvidence.Reviewed），这里只验落账口径。
func TestApprovalSyncerResolve(t *testing.T) {
	t.Parallel()
	run := func(approved, reviewed bool, reason string) *approvalWriter {
		w := &approvalWriter{}
		if err := NewApprovalSyncer(w).Resolve(context.Background(), nil, "exec-1", approved, reviewed, reason); err != nil {
			t.Fatal(err)
		}
		return w
	}
	if w := run(true, true, ""); !slices.Equal(w.got, []bool{true}) || w.why[0] != "" {
		t.Fatalf("approved and reviewed: %v %q", w.got, w.why)
	}
	if w := run(true, false, ""); !slices.Equal(w.got, []bool{false}) || w.why[0] != MsgApprovalUnreviewed {
		t.Fatalf("approved but nobody reviewed: %v %q", w.got, w.why)
	}
	if w := run(false, false, "审批被驳回"); !slices.Equal(w.got, []bool{false}) || w.why[0] != "审批被驳回" {
		t.Fatalf("rejected: %v %q", w.got, w.why)
	}
}
