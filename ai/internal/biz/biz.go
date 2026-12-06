// Package biz 是 AI 数据面的用例层聚合：assistant（对话、工具回环）、complete（一次性补全）与 runner（自主运行宿主）三个域。
// 跨服务依赖（core 的账号 / 权限 / 工具目录）全部是窄接口，由 data 层实现；本包只做 ProviderSet 聚合。
package biz

import (
	bizassistant "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	bizcomplete "github.com/lanyulei/reborn/backend/ai/internal/biz/complete"
	"github.com/lanyulei/reborn/backend/ai/internal/biz/runner"

	"github.com/google/wire"
)

// ProviderSet is biz providers.
var ProviderSet = wire.NewSet(bizassistant.ProviderSet, bizcomplete.ProviderSet, runner.ProviderSet)
