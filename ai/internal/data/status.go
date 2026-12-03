package data

import (
	"context"

	bizagent "github.com/lanyulei/reborn/backend/ai/internal/biz/agent"
	bizassistant "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
)

// CatalogVersioner 工具目录缓存的版本（data/core 的客户端实现）。
type CatalogVersioner interface {
	Version() string
}

// Status 能力状态的来源（service.StatusSource）：模型是否配置、智能体是否启用、目录版本、总线是否接入。
type Status struct {
	llm     bizassistant.AgentConfig
	agent   bizagent.Config
	catalog CatalogVersioner
	health  *Health
}

// NewStatus new a Status.
func NewStatus(llm bizassistant.AgentConfig, agent bizagent.Config, catalog CatalogVersioner, health *Health) *Status {
	return &Status{llm: llm, agent: agent, catalog: catalog, health: health}
}

// Status implements service.StatusSource.
func (s *Status) Status(context.Context) aicontract.PlaneStatus {
	return aicontract.PlaneStatus{
		ModelEnabled: s.llm.Enabled, AgentEnabled: s.agent.Enabled && s.llm.Enabled,
		CatalogVersion: s.catalog.Version(), BusConnected: s.health.BusConnected(),
	}
}
