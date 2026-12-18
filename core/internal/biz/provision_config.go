package biz

import (
	bizprovision "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
)

// NewProvisionConfig 解析 provision 配置段（计划与许可的有效期、冷静期、运行时限、计划守卫的阈值与清单——
// 有状态资源类型、删除保护属性名、可打标签的资源类型；定时核对的周期与排队上限、孤儿资源的宽限期；是否要求
// 云账号接入审计日志、是否关掉登记兜底）：
// 整段或某一项不配置取缺省值；取值校验见 bizprovision.NewConfig，不合法时装配失败。
func NewProvisionConfig(c *conf.Provision) (bizprovision.Config, error) {
	return bizprovision.NewConfig(bizprovision.Config{
		PlanTTL: c.GetPlanTtl().AsDuration(), PermitTTL: c.GetPermitTtl().AsDuration(), Cooling: c.GetCooling().AsDuration(),
		RunTimeout: c.GetRunTimeout().AsDuration(), BlastCount: c.GetBlastCount(), BlastPercent: c.GetBlastPercent(),
		WarnResources: c.GetWarnResources(), MaxResources: c.GetMaxResources(), ProtectedTypes: c.GetProtectedTypes(),
		DeletionGuardAttrs: c.GetDeletionGuardAttrs(), TaggableTypes: c.GetTaggableTypes(),
		CheckInterval: c.GetCheckInterval().AsDuration(),
		// 显式写 0 = 关闭定时核对；不配置 = 缺省周期。
		CheckOff:       c.GetCheckInterval() != nil && c.GetCheckInterval().AsDuration() == 0,
		CheckMaxQueued: c.GetCheckMaxQueued(), OrphanGrace: c.GetOrphanGrace().AsDuration(),
		RequireAudit: c.GetRequireAudit(), InventoryOff: c.GetInventoryFallbackOff(),
	})
}
