// Package biz 是成本管理（cost）域的业务层：账单账号、账单拉取与归一化、分摊、报表、预算、到期与闲置识别、
// 费用异常检测、定期成本报告。
//
// 数据流：账单账号 → 按（账号, 计费日）一条的拉取任务 → 云厂商账单按（计费日, 资源, 费用类别, 计费方式）
// 归并成明细（整天替换，重拉幂等）→ 资源维表（关联 CMDB 资源、按分摊规则算出归属部门）→ 按天汇总。
// 报表只查汇总表；金额全程用定点数（Amount，微单位），不经浮点。
//
// 本域不依赖别的业务域（notify 除外）：CMDB 资源、部门、接口权限经 repo.go 里的端口取得，由组合根
// internal/biz 的 cost_adapters_*.go 绑定。
package biz

import "github.com/google/wire"

// ProviderSet is cost biz providers.
var ProviderSet = wire.NewSet(
	wire.Struct(new(AccountDeps), "*"), wire.Struct(new(SyncDeps), "*"), wire.Struct(new(AllocDeps), "*"),
	wire.Struct(new(ReportDeps), "*"), wire.Struct(new(BudgetDeps), "*"), wire.Struct(new(AdvisorDeps), "*"),
	wire.Struct(new(PeriodDeps), "*"), wire.Struct(new(AnomalyDeps), "*"), wire.Struct(new(DigestDeps), "*"),
	wire.Struct(new(MaintainDeps), "*"),
	NewIngestor,
	NewMaintainUsecase,
	NewAccountUsecase,
	NewSyncUsecase,
	NewImportUsecase,
	NewAllocUsecase,
	NewPeriodUsecase,
	NewReportUsecase,
	NewBudgetUsecase,
	NewAdvisorUsecase,
	NewAnomalyUsecase,
	NewDigestUsecase,
)
