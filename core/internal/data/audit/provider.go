package data

import (
	"github.com/google/wire"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/audit"
)

// ProviderSet is audit 域 data providers（接口在消费侧 biz/audit 定义，此处绑定；由 cmd/server/wire.go 显式列出）。
var ProviderSet = wire.NewSet(
	NewEventRepo,
	wire.Bind(new(biz.EventReader), new(*eventRepo)),
)
