// plugin 域 data providers：仓储实现（接口在消费侧 biz/plugin 定义，此处绑定；data 顶层
// 不聚合各域 ProviderSet，由 cmd/server/wire.go 显式列出）。
package data

import (
	"github.com/google/wire"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/plugin"
)

// ProviderSet is plugin 域 data providers.
var ProviderSet = wire.NewSet(
	NewBundleRepo,
	wire.Bind(new(biz.BundleRepo), new(*bundleRepo)),
)
