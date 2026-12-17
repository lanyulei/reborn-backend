package events

import "fmt"

// ---------------------------------------------------------------------------
// provision 域（biz_id=default）：计划作废、运行失败、栈需要人处理。事件自带收件人（申请人 / 运行发起人 + 栈负责人）。
// 没有通知的事：人自己做的撤回 / 拒绝 / 撤销、声明灾难恢复造成的批量作废（管理员有意为之，由系统状态页与一致性
// 检查承接）、只读核对的结果（成功不通知；发现漂移走 provision.stack.drifted）。
// ---------------------------------------------------------------------------

// 事件名。
const (
	// ProvisionPlanVoidedEvent 已批准或待审批的变更计划被系统作废或过期，要重新计划（通知申请人与栈负责人）。
	ProvisionPlanVoidedEvent = "provision.plan.voided"
	// ProvisionRunFailedEvent 运行失败（计划 / 执行 / 核对 / 状态同步任一种；执行类可能已完成一部分）。
	ProvisionRunFailedEvent = "provision.run.failed"
	// ProvisionStackNeedsCheckEvent 栈进入「需要核对」：执行结果未知（节点失联、引擎重启）或恢复纪元变化。
	ProvisionStackNeedsCheckEvent = "provision.stack.needs_check"
	// ProvisionStackDriftedEvent 栈进入「漂移待处理」：云上实际与记录的状态不一致，栈已锁定。
	ProvisionStackDriftedEvent = "provision.stack.drifted"
)

// 待审批的通知：发给有审批权、且够档位改这个栈的人（不含申请人）。
const (
	// ProvisionPlanPendingApprovalEvent 变更计划生成并通过守卫，等待审批。
	ProvisionPlanPendingApprovalEvent = "provision.plan.pending_approval"
	// ProvisionPermitPendingApprovalEvent 销毁许可已申请，等待审批。
	ProvisionPermitPendingApprovalEvent = "provision.permit.pending_approval"
	// ProvisionStateRestorePendingApprovalEvent 申请了把栈恢复到旧的状态版本，等待审批。
	ProvisionStateRestorePendingApprovalEvent = "provision.state_restore.pending_approval"
	// ProvisionDriftPendingApprovalEvent 申请了处理栈上的带外变更（采纳 / 豁免 / 关闭），等待审批。
	ProvisionDriftPendingApprovalEvent = "provision.drift.pending_approval"
)

// ProvisionDriftPendingApproval provision.drift.pending_approval 的载荷。
type ProvisionDriftPendingApproval struct {
	ProvisionStack
	// ResolutionID 处理申请 ID；Kind 处理方式（adopt / waive / close）；KindText 其中文名。
	ResolutionID string `json:"resolution_id"`
	Kind         string `json:"kind"`
	KindText     string `json:"kind_text"`
	// Items 申请处理的漂移项数；Reason 申请理由；URL 栈详情页（带外变更页签）地址。
	Items  int32  `json:"items"`
	Reason string `json:"reason"`
	URL    string `json:"url"`
}

func (ProvisionDriftPendingApproval) EventName() string { return ProvisionDriftPendingApprovalEvent }

// ProvisionStateRestorePendingApproval provision.state_restore.pending_approval 的载荷。
type ProvisionStateRestorePendingApproval struct {
	ProvisionStack
	// RestoreID 申请 ID；Serial 要恢复到的状态版本序号；CurrentSerial 栈当前的状态版本序号。
	RestoreID     string `json:"restore_id"`
	Serial        int64  `json:"serial"`
	CurrentSerial int64  `json:"current_serial"`
	// Reason 申请理由；URL 栈详情页地址。
	Reason string `json:"reason"`
	URL    string `json:"url"`
}

func (ProvisionStateRestorePendingApproval) EventName() string {
	return ProvisionStateRestorePendingApprovalEvent
}

// ProvisionPlanPendingApproval provision.plan.pending_approval 的载荷。
type ProvisionPlanPendingApproval struct {
	ProvisionStack
	// PlanID 计划 ID；Destroy 是否整栈销毁；Elevated 是否需要升级审批（两人批准、至少一人高一级）。
	PlanID   string `json:"plan_id"`
	Destroy  bool   `json:"destroy"`
	Elevated bool   `json:"elevated"`
	// 各类变更的资源数。
	Creates  int32 `json:"creates"`
	Updates  int32 `json:"updates"`
	Replaces int32 `json:"replaces"`
	Deletes  int32 `json:"deletes"`
	// ExpireText 计划的有效期说明（如「约 24 小时」）；URL 计划详情页地址。
	ExpireText string `json:"expire_text"`
	URL        string `json:"url"`
}

func (ProvisionPlanPendingApproval) EventName() string { return ProvisionPlanPendingApprovalEvent }

// ProvisionPermitPendingApproval provision.permit.pending_approval 的载荷。
type ProvisionPermitPendingApproval struct {
	ProvisionStack
	// PermitID 许可 ID；WholeStack 是否整栈；Targets 点名的资源数（整栈为 0）。
	PermitID   string `json:"permit_id"`
	WholeStack bool   `json:"whole_stack"`
	Targets    int32  `json:"targets"`
	// Reason 申请理由；BackupNote 备份说明；Elevated 是否需要两人批准（生产环境）。
	Reason     string `json:"reason"`
	BackupNote string `json:"backup_note"`
	Elevated   bool   `json:"elevated"`
	// URL 许可详情页地址。
	URL string `json:"url"`
}

func (ProvisionPermitPendingApproval) EventName() string { return ProvisionPermitPendingApprovalEvent }

// ProvisionStack 资源栈通知的公共内容体。
type ProvisionStack struct {
	// StackID / StackName 栈标识与名称；Env 环境；Production 是否生产环境。
	StackID    string `json:"stack_id"`
	StackName  string `json:"stack_name"`
	Env        string `json:"env"`
	Production bool   `json:"production"`
	// StackURL 栈详情页地址。
	StackURL string `json:"stack_url"`
}

// ProvisionPlanVoided provision.plan.voided 的载荷。
type ProvisionPlanVoided struct {
	ProvisionStack
	// PlanID 计划 ID；Status 计划的新状态（void / expired）；StatusText 中文说明。
	PlanID     string `json:"plan_id"`
	Status     string `json:"status"`
	StatusText string `json:"status_text"`
	// Reason 作废 / 过期的原因。
	Reason string `json:"reason"`
	// Destroy 是否整栈销毁的计划。
	Destroy bool `json:"destroy"`
	// URL 计划详情页地址。
	URL string `json:"url"`
}

func (ProvisionPlanVoided) EventName() string { return ProvisionPlanVoidedEvent }

// ProvisionRunFailed provision.run.failed 的载荷。
type ProvisionRunFailed struct {
	ProvisionStack
	// RunID 运行 ID；Kind 运行类型（plan / apply / check / sync）；KindText 中文说明。
	RunID    string `json:"run_id"`
	Kind     string `json:"kind"`
	KindText string `json:"kind_text"`
	// Outcome 结果码；Error 失败原因；ErrorCategory 失败原因的归类（可空）。
	Outcome       string `json:"outcome"`
	Error         string `json:"error"`
	ErrorCategory string `json:"error_category"`
	// Applied 执行类运行是否已经动手（已完成一部分，栈为部分完成）。
	Applied bool `json:"applied"`
	// URL 运行详情页地址。
	URL string `json:"url"`
}

func (ProvisionRunFailed) EventName() string { return ProvisionRunFailedEvent }

// 栈状态通知允许的状态。
const (
	provisionStackNeedsCheck = "needs_check"
	provisionStackDrifted    = "drifted"
)

// ProvisionStackStatus provision.stack.needs_check / provision.stack.drifted 的载荷（事件名由 Status 决定）。
type ProvisionStackStatus struct {
	ProvisionStack
	// Status 栈的新状态（needs_check / drifted）；StatusText 中文说明。
	Status     string `json:"status"`
	StatusText string `json:"status_text"`
	// RunID / RunKind 引起这次变化的运行（没有为空）。
	RunID   string `json:"run_id"`
	RunKind string `json:"run_kind"`
	// Reason 说明：结果未知的原因、漂移的来源等。
	Reason string `json:"reason"`
	// FenceWait 围栏等待期说明（needs_check 且有等待期时非空，如「约 20 分钟」；其余为空）。
	FenceWait string `json:"fence_wait"`
	// URL 栈详情页地址（与 StackURL 相同，保留给模板统一用 .Payload.url）。
	URL string `json:"url"`
}

func (p ProvisionStackStatus) EventName() string {
	if p.Status == provisionStackDrifted {
		return ProvisionStackDriftedEvent
	}
	return ProvisionStackNeedsCheckEvent
}

// Validate implements Validator：状态只能是两种之一。
func (p ProvisionStackStatus) Validate() error {
	switch p.Status {
	case provisionStackNeedsCheck, provisionStackDrifted:
		return nil
	}
	return fmt.Errorf("%w: provision stack status %q", ErrPayloadInvalid, p.Status)
}
