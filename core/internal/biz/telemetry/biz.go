// Package biz 日志与链路追踪域（telemetry）的业务核心：数据源、数据范围规则、关联规则、脱敏规则、保存的查询、
// 模块设置、采集接入清单（管理面），以及查询网关（鉴权 → 算数据范围 → 限流 → 转发到数据面 → 审计）。
// 定义仓储接口（依赖倒置），零驱动、零传输层 import。
//
// 日志链路数据面（backend/telemetry）是独立进程：两边共享的只有 telemetry_* 表与 kit/telemetrycontract。
// 安全边界：
//   - 数据源凭据（密码 / 令牌 / 请求头值）只写不读——本包只调用 SecretSealer.Seal；解密只在数据面发生。
//     唯一例外是「测试尚未保存的配置」沿用已保存凭据：密文原样读出、随请求内联下发，由数据面解密，core 不解密；
//   - 数据范围由本包算好随信封下发，数据面负责注入与逐行复核；范围为空（无权）在这里直接拒绝，不转发；
//   - 原生查询、导出、查看未脱敏内容各有一项接口权限（Permissions），在查询网关里判定，不信任前端；
//   - 每次查询（成功、失败、拒绝）记一条审计。
//
// 文件按负责范围切分：
//   - 管理面：datasource.go scope_rule.go link.go mask.go saved_query.go setting.go collect.go
//   - 查询网关：gateway.go（通用执行器、设置缓存、每用户并发闸）query_log.go query_trace.go scope_calc.go audit.go
//     status.go coverage.go
//   - 共享：model.go（领域模型）repo.go（仓储接口与端口）errors.go（错误哨兵）
package biz

import (
	"github.com/google/wire"
)

// ProviderSet is 日志链路域 biz providers。跨域窄接口（RoleSource / Directory / Permissions / K8sScopeSource）
// 在组合根 internal/biz 绑定（telemetry_adapters.go）。
var ProviderSet = wire.NewSet(
	// 管理面
	NewChangeLog,
	wire.Struct(new(DatasourceDeps), "*"), NewDatasourceUsecase,
	NewScopeRuleUsecase,
	NewLinkUsecase,
	NewMaskUsecase,
	NewSavedQueryUsecase,
	NewSettingUsecase,
	NewCollectUsecase,
	// 查询网关
	wire.Struct(new(ScopeDeps), "*"), NewScopeCalculator,
	NewSettingCache,
	wire.Struct(new(GatewayDeps), "*"), NewGateway,
	NewLogQueryUsecase,
	NewTraceQueryUsecase,
	NewAuditUsecase,
	NewStatusUsecase,
	NewCoverageUsecase,
)
