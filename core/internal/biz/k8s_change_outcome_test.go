package biz

import (
	"testing"

	bizk8s "github.com/lanyulei/reborn/backend/core/internal/biz/k8s"
	bizworkflow "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"
)

// 容器平台拿到的是流程结论的两个布尔值：普通变更看「有人审批过或没有环节被跳过」，自助申请看「有人同意过」。
// 引擎没给证据（nil）、或流程不是以「已完成」结束时两者都为 false——变更域据此不批准。
func TestK8sApprovalOutcome(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		status int32
		ev     *bizworkflow.ApprovalEvidence
		want   bizk8s.ApprovalOutcome
	}{
		{bizworkflow.InstanceCompleted, &bizworkflow.ApprovalEvidence{}, bizk8s.ApprovalOutcome{Reviewed: true}},
		{bizworkflow.InstanceCompleted, &bizworkflow.ApprovalEvidence{SkippedApprovals: 2}, bizk8s.ApprovalOutcome{}},
		{bizworkflow.InstanceCompleted, &bizworkflow.ApprovalEvidence{SkippedApprovals: 2, HumanApprovals: 1}, bizk8s.ApprovalOutcome{Reviewed: true, Approved: true}},
		{bizworkflow.InstanceCompleted, &bizworkflow.ApprovalEvidence{HumanApprovals: 1}, bizk8s.ApprovalOutcome{Reviewed: true, Approved: true}},
		{bizworkflow.InstanceCompleted, nil, bizk8s.ApprovalOutcome{}},
		{bizworkflow.InstanceRejected, &bizworkflow.ApprovalEvidence{HumanApprovals: 1}, bizk8s.ApprovalOutcome{}},
	} {
		if got := k8sApprovalOutcome(bizworkflow.OutcomeOf(&bizworkflow.Instance{Status: c.status, Approval: c.ev})); got != c.want {
			t.Errorf("k8sApprovalOutcome(status %d, %+v) = %+v, want %+v", c.status, c.ev, got, c.want)
		}
	}
}
