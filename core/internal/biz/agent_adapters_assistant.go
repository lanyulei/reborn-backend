package biz

import (
	"context"
	"time"

	bizagent "github.com/lanyulei/reborn/backend/core/internal/biz/agent"
	bizassistant "github.com/lanyulei/reborn/backend/core/internal/biz/assistant"
)

// 智能体域 → 会话运行时（assistant 域）的适配：洞察页的度量聚合。只做类型对接——两边的统计结构字段一一对应，
// 用结构体转换（字段对不上编译不过），不在这里加任何规则。单向依赖 agent → assistant。

type agentMetrics struct {
	repo bizassistant.MetricsRepo
}

// NewAgentMetrics 构造度量适配器。
func NewAgentMetrics(repo bizassistant.MetricsRepo) bizagent.Metrics {
	return agentMetrics{repo: repo}
}

// ToolStats implements bizagent.Metrics.
func (a agentMetrics) ToolStats(ctx context.Context, since time.Time, limit int) ([]bizagent.ToolStat, error) {
	items, err := a.repo.ToolStats(ctx, since, limit)
	if err != nil {
		return nil, err
	}
	out := make([]bizagent.ToolStat, 0, len(items))
	for _, it := range items {
		out = append(out, bizagent.ToolStat(it))
	}
	return out, nil
}

// TurnStats implements bizagent.Metrics.
func (a agentMetrics) TurnStats(ctx context.Context, since time.Time) ([]bizagent.TurnKindStat, []bizagent.ModelStat, error) {
	kinds, models, err := a.repo.TurnStats(ctx, since)
	if err != nil {
		return nil, nil, err
	}
	outKinds := make([]bizagent.TurnKindStat, 0, len(kinds))
	for _, k := range kinds {
		outKinds = append(outKinds, bizagent.TurnKindStat(k))
	}
	outModels := make([]bizagent.ModelStat, 0, len(models))
	for _, m := range models {
		outModels = append(outModels, bizagent.ModelStat(m))
	}
	return outKinds, outModels, nil
}

// FlaggedTurns implements bizagent.Metrics.
func (a agentMetrics) FlaggedTurns(ctx context.Context, since time.Time, limit int) ([]bizagent.FlaggedTurn, error) {
	items, err := a.repo.FlaggedTurns(ctx, since, limit)
	if err != nil {
		return nil, err
	}
	out := make([]bizagent.FlaggedTurn, 0, len(items))
	for _, it := range items {
		out = append(out, bizagent.FlaggedTurn(it))
	}
	return out, nil
}
