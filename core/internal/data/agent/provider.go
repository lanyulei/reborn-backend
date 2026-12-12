// agent 域 data providers：仓储实现（接口在消费侧 biz/agent 定义，此处绑定；data 顶层不聚合各域 ProviderSet，
// 由 cmd/server/wire.go 显式列出）。
package data

import (
	"github.com/google/wire"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/agent"
)

// ProviderSet is agent 域 data providers.
var ProviderSet = wire.NewSet(
	NewSkillRepo, NewMcpRepo, NewDefinitionRepo, NewTriggerRepo, NewRunRepo, NewMemoryRepo, NewCandidateRefs, NewFollowupRepo,
	wire.Bind(new(biz.CandidateRefs), new(*candidateRefs)),
	wire.Bind(new(biz.SkillRepo), new(*skillRepo)),
	wire.Bind(new(biz.McpServerRepo), new(*mcpRepo)),
	wire.Bind(new(biz.DefinitionRepo), new(*definitionRepo)), wire.Bind(new(biz.DefinitionReader), new(*definitionRepo)),
	wire.Bind(new(biz.TriggerRepo), new(*triggerRepo)), wire.Bind(new(biz.TriggerReader), new(*triggerRepo)),
	wire.Bind(new(biz.RunRepo), new(*runRepo)), wire.Bind(new(biz.RunWriter), new(*runRepo)),
	wire.Bind(new(biz.RunNotifyQueue), new(*runRepo)),
	wire.Bind(new(biz.FinishedRunFeed), new(*runRepo)), wire.Bind(new(biz.TriggerEdges), new(*triggerRepo)),
	wire.Bind(new(biz.FollowupRepo), new(*followupRepo)),
	wire.Bind(new(biz.AnchorPostQueue), new(*runRepo)),
	wire.Bind(new(biz.MemoryRepo), new(*memoryRepo)),
)
