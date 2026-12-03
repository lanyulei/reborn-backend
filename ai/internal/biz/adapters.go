package biz

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	bizagent "github.com/lanyulei/reborn/backend/ai/internal/biz/agent"
	bizassistant "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	"github.com/lanyulei/reborn/backend/kit/idgen"
)

// 运维 Agent 域对 assistant 域的窄接口适配：无人值守运行、会话与转录、工具目录、回环执行器。
// 对 core 的依赖（机器账号、故障、权限）由 data/core 的客户端实现；自监控通知由 data 的发件箱实现。

// NewAgentHeadless 无人值守运行入口 = assistant 的 AgentUsecase。
func NewAgentHeadless(uc *bizassistant.AgentUsecase) bizagent.Headless { return uc }

type agentConversations struct {
	convs bizassistant.ConversationRepo
	msgs  bizassistant.MessageRepo
	calls bizassistant.ToolCallRepo
}

// NewAgentConversations 构造会话适配器（kind=agent 的会话建立与转录读取）。
func NewAgentConversations(convs bizassistant.ConversationRepo, msgs bizassistant.MessageRepo, calls bizassistant.ToolCallRepo) bizagent.Conversations {
	return agentConversations{convs: convs, msgs: msgs, calls: calls}
}

// Create implements bizagent.Conversations.
func (a agentConversations) Create(ctx context.Context, userID, title string) (string, error) {
	id, err := idgen.NewID()
	if err != nil {
		return "", err
	}
	now := time.Now()
	if err := a.convs.Create(ctx, &bizassistant.Conversation{ID: id, UserID: userID, Title: title, Kind: bizassistant.ConversationKindAgent, CreateTime: now, UpdateTime: now}); err != nil {
		return "", err
	}
	return id, nil
}

// Transcript implements bizagent.Conversations.
func (a agentConversations) Transcript(ctx context.Context, conversationID string) ([]*bizassistant.Message, []*bizassistant.ToolCall, error) {
	msgs, err := a.msgs.List(ctx, conversationID)
	if err != nil {
		return nil, nil, err
	}
	calls, err := a.calls.ListSince(ctx, conversationID, time.Time{})
	if err != nil {
		return nil, nil, err
	}
	return msgs, calls, nil
}

// Purge implements bizagent.Conversations：物理删除会话及其消息与工具调用记录。
func (a agentConversations) Purge(ctx context.Context, conversationIDs []string) error {
	return a.convs.Purge(ctx, conversationIDs)
}

type agentTools struct {
	src bizassistant.CatalogSource
}

// NewAgentTools 构造工具目录适配器（目录随 core 刷新，每次调用取当前快照）。
func NewAgentTools(src bizassistant.CatalogSource) bizagent.Tools { return agentTools{src: src} }

// Find implements bizagent.Tools.
func (t agentTools) Find(name string) *bizassistant.ToolSpec { return t.src.Catalog().Find(name) }

// All implements bizagent.Tools.
func (t agentTools) All() []bizassistant.ToolSpec { return slices.Clone(t.src.Catalog()) }

// NewAgentInvoker 回环执行器 = assistant 的 ToolInvoker。
func NewAgentInvoker(inv bizassistant.ToolInvoker) bizagent.Invoker { return inv }

// 编译期断言：assistant 的 ToolInvoker 满足 agent 的 Invoker。
var _ bizagent.Invoker = bizassistant.ToolInvoker(nil)

// 让 json 在本文件保持引用（Invoker 签名含 json.RawMessage，断言用）。
var _ json.RawMessage
