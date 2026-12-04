package biz

import "github.com/google/wire"

// ProviderSet is 故障管理域 biz providers。三组依赖（CoreDeps / IntegrationDeps / ReviewDeps，见 incident.go）由
// wire.Struct 装配：仓储来自 data 层，跨域窄接口来自组合根（internal/biz/incident_adapters.go）；各用例只收自己要的那几组。
var ProviderSet = wire.NewSet(
	wire.Struct(new(CoreDeps), "*"), wire.Struct(new(IntegrationDeps), "*"), wire.Struct(new(ReviewDeps), "*"),
	NewSettingsUsecase, NewIncidentUsecase, NewBusinessUsecase, NewRuleUsecase, NewPlaybookUsecase, NewProposalUsecase,
	NewUpdateUsecase, NewPostmortemUsecase, NewSourceUsecase, NewOpenUsecase, NewWebhookUsecase, NewCorrelatorUsecase,
	NewActionUsecase, NewInspectorUsecase, NewStatsUsecase, NewFileAccess,
)
