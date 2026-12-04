package data

import (
	"context"

	bizassistant "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
)

// CatalogVersioner 工具目录缓存的版本（data/core 的客户端实现）。
type CatalogVersioner interface {
	Version() string
}

// Status 能力状态的来源（service.StatusSource）：模型是否配置、目录版本。
type Status struct {
	llm     bizassistant.AgentConfig
	catalog CatalogVersioner
}

// NewStatus new a Status.
func NewStatus(llm bizassistant.AgentConfig, catalog CatalogVersioner) *Status {
	return &Status{llm: llm, catalog: catalog}
}

// Status implements service.StatusSource.
func (s *Status) Status(context.Context) aicontract.PlaneStatus {
	return aicontract.PlaneStatus{ModelEnabled: s.llm.Enabled, CatalogVersion: s.catalog.Version()}
}
