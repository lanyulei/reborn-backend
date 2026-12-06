package biz

import "github.com/google/wire"

// ProviderSet is agent 域 biz providers。跨域窄接口（ToolCatalog / Directory / RoleSource / McpDiscoverer）的绑定在 internal/biz/biz.go 组合根完成。
var ProviderSet = wire.NewSet(
	NewSkillUsecase,
	wire.Struct(new(McpDeps), "*"), NewMcpUsecase,
	wire.Bind(new(McpServerNames), new(*McpUsecase)), wire.Bind(new(McpScope), new(*McpUsecase)),
	wire.Struct(new(DefinitionDeps), "*"), NewDefinitionUsecase,
	wire.Struct(new(TriggerDeps), "*"), NewTriggerUsecase,
	wire.Struct(new(RunDeps), "*"), NewRunUsecase,
	wire.Struct(new(RunNotifyDeps), "*"), NewRunNotifier,
	NewFollowupUsecase,
	wire.Struct(new(AnchorPostDeps), "*"), NewAnchorPoster,
	NewMemoryUsecase,
	wire.Struct(new(DistillDeps), "*"), NewDistillUsecase,
	NewInsightUsecase,
)
