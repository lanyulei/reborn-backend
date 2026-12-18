package biz

import "github.com/lanyulei/reborn/backend/kit/auditevent"

// 变更记录的对象类型码（发布后不改）。
const (
	objAccount      = "account"
	objTemplate     = "template"
	objStack        = "stack"
	objRun          = "run"
	objPlan         = "plan"
	objPermit       = "permit"
	objControl      = "control"
	objRunner       = "runner"
	objPendingState = "pending_state"
	objStateRestore = "state_restore"
	// objDriftResolution 漂移处理申请；漂移项本身的出现与消失记在栈上（actDrift*）。
	objDriftResolution = "drift_resolution"
	// objStateOp 状态操作（存量资源导入、移出而不销毁）；objTransfer 栈的拆分 / 合并。
	objStateOp  = "state_op"
	objTransfer = "transfer"
)

// 变更记录的动作码（发布后不改）。
const (
	actCreate          = "create"
	actUpdate          = "update"
	actDelete          = "delete"
	actCreateVersion   = "create_version"
	actSaveRevision    = "save_revision"
	actSetReferences   = "set_references"
	actProtectOff      = "protect_off"
	actStatus          = "status"
	actSubmit          = "submit"
	actCancel          = "cancel"
	actStop            = "stop"
	actGuard           = "guard"
	actApprove         = "approve"
	actReject          = "reject"
	actWithdraw        = "withdraw"
	actVoid            = "void"
	actExpire          = "expire"
	actLaunch          = "launch"
	actRevoke          = "revoke"
	actUse             = "use"
	actPause           = "pause"
	actResume          = "resume"
	actDeclareRecovery = "declare_recovery"
	actResetToken      = "reset_token"
	actDiscard         = "discard"
	actDone            = "done"
	actFail            = "fail"
	actRemoveWaiver    = "remove_waiver"
	actWaiversDropped  = "waivers_dropped"
	actExternalWrite   = "external_write"
	actOrphan          = "orphan"
	actTierDowngrade   = "tier_downgrade"
	actValidate        = "validate"
	actSavePricing     = "save_pricing"
	actExportState     = "export_state"
	actImportState     = "import_state"
	actImportOrphan    = "import_orphan"
	actDetach          = "detach"
	actTransfer        = "transfer"
	actAdvance         = "advance"
)

// controlObjectID 全局控制（单行表）在变更记录里的对象标识。
const controlObjectID = "global"

var auditModule = auditevent.MustModule("provision", "资源编排",
	[]auditevent.Object{
		{Type: objAccount, Name: "云账号"},
		{Type: objTemplate, Name: "资源模板"},
		{Type: objStack, Name: "资源栈"},
		{Type: objRun, Name: "运行"},
		{Type: objPlan, Name: "变更计划"},
		{Type: objPermit, Name: "销毁许可"},
		{Type: objControl, Name: "全局控制"},
		{Type: objRunner, Name: "执行节点"},
		{Type: objPendingState, Name: "未采纳状态"},
		{Type: objStateRestore, Name: "状态版本恢复"},
		{Type: objDriftResolution, Name: "漂移处理申请"},
		{Type: objStateOp, Name: "状态操作"},
		{Type: objTransfer, Name: "栈迁移"},
	},
	[]auditevent.Action{
		{Code: actCreate, Name: "新建"},
		{Code: actUpdate, Name: "编辑"},
		{Code: actDelete, Name: "删除"},
		{Code: actCreateVersion, Name: "登记模板版本"},
		{Code: actSaveRevision, Name: "保存修订"},
		{Code: actSetReferences, Name: "设置跨栈引用"},
		{Code: actProtectOff, Name: "关闭禁止销毁"},
		{Code: actStatus, Name: "栈状态变化"},
		{Code: actSubmit, Name: "提交运行"},
		{Code: actCancel, Name: "撤销运行"},
		{Code: actStop, Name: "紧急停止"},
		{Code: actGuard, Name: "计划守卫判定"},
		{Code: actApprove, Name: "批准"},
		{Code: actReject, Name: "拒绝"},
		{Code: actWithdraw, Name: "撤回"},
		{Code: actVoid, Name: "作废"},
		{Code: actExpire, Name: "过期"},
		{Code: actLaunch, Name: "派发执行"},
		{Code: actRevoke, Name: "撤销"},
		{Code: actUse, Name: "使用销毁许可"},
		{Code: actPause, Name: "暂停执行"},
		{Code: actResume, Name: "恢复执行"},
		{Code: actDeclareRecovery, Name: "声明灾难恢复"},
		{Code: actResetToken, Name: "重置令牌"},
		{Code: actDiscard, Name: "放弃"},
		{Code: actDone, Name: "完成"},
		{Code: actFail, Name: "失败"},
		{Code: actRemoveWaiver, Name: "删除豁免"},
		{Code: actWaiversDropped, Name: "豁免未生效"},
		{Code: actExternalWrite, Name: "发现外部写操作"},
		{Code: actOrphan, Name: "发现孤儿资源"},
		{Code: actTierDowngrade, Name: "自动降档"},
		{Code: actValidate, Name: "模板校验"},
		{Code: actSavePricing, Name: "修改估价规则"},
		{Code: actExportState, Name: "导出状态"},
		{Code: actImportState, Name: "迁入状态"},
		{Code: actImportOrphan, Name: "导入孤儿资源"},
		{Code: actDetach, Name: "迁出平台"},
		{Code: actTransfer, Name: "拆分 / 合并栈"},
		{Code: actAdvance, Name: "迁移推进"},
	})

// AuditModule 资源编排域的变更记录模块（登记于 internal/biz/audit_modules.go）。
func AuditModule() auditevent.Module { return auditModule }
