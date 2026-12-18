package biz

import (
	"fmt"
	"strconv"
	"strings"

	bizprovision "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
)

// NewProvisionConfig 解析 provision 配置段（计划与许可的有效期、冷静期、运行时限、计划守卫的阈值与清单——
// 有状态资源类型、删除保护属性名、可打标签的资源类型；定时核对的周期与排队上限、孤儿资源的宽限期；是否要求
// 云账号接入审计日志、是否关掉登记兜底、是否只接受校验通过的模板版本、状态导出的频控；平台级的 provider 来源允许清单、三期功能的总开关）：
// 整段或某一项不配置取缺省值；取值校验见 bizprovision.NewConfig，不合法时装配失败。
func NewProvisionConfig(c *conf.Provision) (bizprovision.Config, error) {
	// phase3_enabled 是字符串开关（见 conf.proto 的说明）：留空 = 关闭；认不出的取值是配置错误，装配失败。
	phase3 := false
	if raw := strings.TrimSpace(c.GetPhase3Enabled()); raw != "" {
		v, err := strconv.ParseBool(raw)
		if err != nil {
			return bizprovision.Config{}, fmt.Errorf("provision.phase3_enabled %q is not true or false", raw)
		}
		phase3 = v
	}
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
		ValidateRequired: c.GetValidateRequired(), ExportRatePerHour: c.GetExportRatePerHour(),
		ProviderSources: c.GetProviderSources(), Phase3Enabled: phase3,
	})
}
