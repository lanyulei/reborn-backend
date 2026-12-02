package biz

import "github.com/google/wire"

// ProviderSet is 监控告警域 biz providers。跨域窄接口（RoleSource / RoleDirectory / Directory /
// DeptLeaders / Duty / Schedules / TargetSource / Permissions）在组合根 internal/biz/biz.go 绑定。
var ProviderSet = wire.NewSet(
	NewScopeUsecase, NewGroupUsecase, wire.Struct(new(DatasourceDeps), "*"), NewDatasourceUsecase, wire.Struct(new(MuteDeps), "*"), NewMuteUsecase, wire.Struct(new(SubscriptionDeps), "*"), NewSubscriptionUsecase, NewTargetUsecase,
	// 第二、三期：各功能的 provider 集定义在各自的文件里。第二、三期的协作者是各 Deps 结构体里的可选字段，由 wire 按字段注入。
	AlertP2ProviderSet, escalationProviders, SyncProviderSet, ruleP2Providers, StatsProviders, InhibitProviderSet,
)
