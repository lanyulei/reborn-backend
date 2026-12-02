package biz

import (
	"testing"

	bizk8s "github.com/lanyulei/reborn/backend/core/internal/biz/k8s"
	bizworkflow "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"
)

// 容器平台拿到的是流程引擎的两个结论：普通变更看「有人审批过或没有环节被跳过」，自助申请看「有人同意过」。
// 引擎没给证据（nil）时原样传 nil——变更域据此不批准。
func TestK8sApprovalOutcome(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		ev   bizworkflow.ApprovalEvidence
		want bizk8s.ApprovalOutcome
	}{
		{bizworkflow.ApprovalEvidence{}, bizk8s.ApprovalOutcome{Reviewed: true}},
		{bizworkflow.ApprovalEvidence{SkippedApprovals: 2}, bizk8s.ApprovalOutcome{}},
		{bizworkflow.ApprovalEvidence{SkippedApprovals: 2, HumanApprovals: 1}, bizk8s.ApprovalOutcome{Reviewed: true, Approved: true}},
		{bizworkflow.ApprovalEvidence{HumanApprovals: 1}, bizk8s.ApprovalOutcome{Reviewed: true, Approved: true}},
	} {
		if got := k8sApprovalOutcome(&c.ev); got == nil || *got != c.want {
			t.Errorf("k8sApprovalOutcome(%+v) = %+v, want %+v", c.ev, got, c.want)
		}
	}
	if k8sApprovalOutcome(nil) != nil {
		t.Fatal("no evidence must stay nil")
	}
}
