package biz

import (
	provisionv1 "github.com/lanyulei/reborn/backend/core/api/provision/v1"
	bizprovision "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
)

// ---------------------------------------------------------------------------
// system：资源编排域的接口权限判定（单向依赖 provision → system）。用户的启用角色（bizprovision.UserRoleSource）
// 由 AuthzUsecase 直接满足，在 biz.go 里 wire.Bind，不写适配器。
// ---------------------------------------------------------------------------

var _ bizprovision.UserRoleSource = (*bizsystem.AuthzUsecase)(nil)

// NewProvisionGates 构造资源编排域的三个接口权限判定（AuthzUsecase.Gate，与授权中间件同一口径）：
// 查看模板版本（不属于栈的运行对谁可见）、高级审批（拆分 / 合并涉及生产环境的栈）、编辑模板（模板管理者始终
// 看得到限定了可申请角色的模板）。
func NewProvisionGates(authz *bizsystem.AuthzUsecase) bizprovision.Gates {
	return bizprovision.Gates{
		Template: bizprovision.PermissionGate(authz.Gate(provisionv1.OperationProvisionTemplateServiceGetProvisionTemplateVersion)),
		Elevated: bizprovision.PermissionGate(authz.Gate(provisionv1.OperationProvisionPlanServiceApproveProvisionPlanElevated)),
		Manage:   bizprovision.PermissionGate(authz.Gate(provisionv1.OperationProvisionTemplateServiceUpdateProvisionTemplate)),
	}
}
