package data

import (
	"github.com/google/wire"

	biz "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	"github.com/lanyulei/reborn/backend/ai/internal/biz/runner"
)

// ProviderSet is assistant 域 data providers（仓储 + 技能来源 + 模型客户端 + 回环执行器）。
var ProviderSet = wire.NewSet(
	NewConversationRepo, NewMessageRepo, NewToolCallRepo, NewChatModel, NewLoopbackInvoker, NewSkillStore, NewMCPClient, NewRunStore, NewMemoryStore,
	NewTurnRepo, NewEmbedder, NewFollowupStore,
	wire.Bind(new(biz.ConversationRepo), new(*conversationRepo)),
	wire.Bind(new(biz.ConversationPurger), new(*conversationRepo)),
	wire.Bind(new(biz.MessageRepo), new(*messageRepo)),
	wire.Bind(new(biz.ToolCallRepo), new(*toolCallRepo)),
	wire.Bind(new(biz.ChatModel), new(*ChatModelClient)),
	wire.Bind(new(biz.ToolInvoker), new(*LoopbackInvoker)),
	wire.Bind(new(biz.SkillStore), new(*skillStore)),
	wire.Bind(new(biz.MCPTools), new(*MCPClient)),
	wire.Bind(new(runner.Store), new(*runStore)),
	wire.Bind(new(biz.MemoryStore), new(*memoryStore)),
	wire.Bind(new(biz.TurnRecorder), new(*turnRepo)),
	wire.Bind(new(biz.FollowupStore), new(*followupStore)),
)
