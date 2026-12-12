// assistant 域 data providers：仓储实现（接口在 biz/assistant 定义，此处绑定；data 顶层不聚合各域 ProviderSet，
// 由 cmd/server/wire.go 显式列出）。
package data

import (
	"github.com/google/wire"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/assistant"
)

// ProviderSet is assistant 域 data providers.
var ProviderSet = wire.NewSet(
	NewConversationRepo, NewMetricsRepo,
	wire.Bind(new(biz.ConversationRepo), new(*conversationRepo)),
	wire.Bind(new(biz.MetricsRepo), new(*metricsRepo)),
)
