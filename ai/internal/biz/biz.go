// Package biz 是 AI 数据面的用例层聚合：assistant（对话、无人值守裁决、工具回环）与 agent（Profile、任务队列、
// 运行器、预算、统计）两个域，以及一次性补全。跨服务依赖（core 的账号 / 权限 / 故障、事件总线）全部是窄接口，
// 由 data 层实现；本包只做域间适配与 ProviderSet 聚合。
package biz

import (
	bizagent "github.com/lanyulei/reborn/backend/ai/internal/biz/agent"
	bizassistant "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"

	"github.com/google/wire"
)

// ProviderSet is biz providers.
var ProviderSet = wire.NewSet(
	bizassistant.ProviderSet,
	bizagent.ProviderSet,
	NewAgentHeadless, NewAgentConversations, NewAgentTools, NewAgentInvoker,
)
