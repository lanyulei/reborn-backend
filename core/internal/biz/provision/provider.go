package biz

import "github.com/google/wire"

// ProviderSet is 资源编排域 biz providers。Config 由组合根（internal/biz）从 conf.Provision 构造。
var ProviderSet = wire.NewSet(
	wire.Struct(new(Deps), "*"), NewWiredKernel,
	NewAccountUsecase, NewWiredTemplateUsecase, NewStackUsecase, NewRunUsecase, NewPlanUsecase, NewPermitUsecase,
	NewControlUsecase, NewPendingStateUsecase, NewStateRestoreUsecase, NewRunnerUsecase, NewSettleUsecase, NewLaunchUsecase, NewExpireUsecase,
	NewDriftUsecase, NewCheckUsecase, NewAuditUsecase, NewManagedUsecase,
	NewInventoryUsecase, NewOrphanScanUsecase, NewCIChangeConsumer,
	NewPlaneUsecase, NewTransferUsecase, NewStateOpUsecase,
)

// Gates 资源编排域用到的接口权限判定（组合根以 AuthzUsecase.Gate 构造）：三个判定同一类型，wire 按类型分不开，
// 所以收成一个结构体注入。
type Gates struct {
	// Template 用户能否查看模板版本（Deps.TemplateGate，必填）。
	Template PermissionGate
	// Elevated 用户是否有高级审批的接口权限（Deps.ElevatedGate）。
	Elevated PermissionGate
	// Manage 用户是否有模板管理权限（TemplateUsecase.SetManageGate）。
	Manage PermissionGate
}

// NewWiredKernel 装配用的 Kernel 构造：把 Gates 里的两个判定填进 Deps 再校验。
func NewWiredKernel(d Deps, g Gates) (*Kernel, error) {
	d.TemplateGate, d.ElevatedGate = g.Template, g.Elevated
	return NewKernel(d)
}

// NewWiredTemplateUsecase 装配用的 TemplateUsecase 构造：注入模板管理权限的判定（SetManageGate 只在这里调用一次）。
func NewWiredTemplateUsecase(k *Kernel, g Gates) *TemplateUsecase {
	uc := NewTemplateUsecase(k)
	uc.SetManageGate(g.Manage)
	return uc
}
