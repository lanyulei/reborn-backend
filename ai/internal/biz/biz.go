// Package biz 是 AI 数据面的用例层聚合：assistant（对话、工具回环）与 complete（一次性补全）两个域。
// 跨服务依赖（core 的账号 / 权限 / 工具目录）全部是窄接口，由 data 层实现；本包只做 ProviderSet 聚合。
package biz

import (
	bizassistant "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	bizcomplete "github.com/lanyulei/reborn/backend/ai/internal/biz/complete"

	"github.com/google/wire"
)

// ProviderSet is biz providers.
var ProviderSet = wire.NewSet(bizassistant.ProviderSet, bizcomplete.ProviderSet)
