package biz

// Outcome 流程实例结束时交给业务域的结论：终态 + 以「已完成」结束时的审批证据。「审批即授权」的判定只有
// 这一处（Granted）：工单的自动动作、作业审批、容器平台的变更单三家监听器都只调它，不再各自读 Approval。
type Outcome struct {
	// Status 实例终态（InstanceCompleted / InstanceRejected / InstanceCancelled / InstanceTerminated）。
	Status int32
	// Approval 以「已完成」结束时引擎在同一事务里统计的审批证据；其它终态、以及仓储不具备统计能力
	// （单元测试的内存桩）时为 nil。
	Approval *ApprovalEvidence
}

// OutcomeOf 取实例的结论（实例须已结束）。
func OutcomeOf(in *Instance) Outcome {
	return Outcome{Status: in.Status, Approval: in.Approval}
}

// Completed 流程以「已完成」结束（不论有没有人审批过）。
func (o Outcome) Completed() bool { return o.Status == InstanceCompleted }

// Granted 报告这次结束能不能当作「已获批准」去放行业务动作：流程必须以「已完成」结束，且审批证据满足
// ApprovalEvidence.Reviewed(strict)。没有证据（nil）一律不算——无法证明有人审批过就不能放行。
//   - strict = false：有发起人以外的人点过同意，或流程里本来就没有审批环节被跳过（作业执行、普通的容器变更）。
//   - strict = true：必须有发起人以外的人点过同意（给人加权限的工单动作、自助申请命名空间 / 集群权限）。
func (o Outcome) Granted(strict bool) bool {
	return o.Completed() && o.Approval != nil && o.Approval.Reviewed(strict)
}
