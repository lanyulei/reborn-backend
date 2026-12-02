package biz

import (
	"context"
	"slices"
	"strings"

	bizmonitor "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	bizworkflow "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
)

// ---------------------------------------------------------------------------
// 流程
// ---------------------------------------------------------------------------

type monitorWorkflows struct {
	defs    *bizworkflow.DefinitionUsecase
	runtime *bizworkflow.RuntimeUsecase
}

// NewMonitorWorkflows 构造监控域的流程适配器。
func NewMonitorWorkflows(defs *bizworkflow.DefinitionUsecase, runtime *bizworkflow.RuntimeUsecase) bizmonitor.Workflows {
	return monitorWorkflows{defs: defs, runtime: runtime}
}

// startable 启用且已发布的流程定义（名称 / 标识含 keyword 的）。
func (m monitorWorkflows) startable(ctx context.Context, keyword string) ([]*bizworkflow.Definition, error) {
	enabled, published := bizworkflow.DefinitionEnabled, true
	return monitorPages(func(page, pageSize int64) ([]*bizworkflow.Definition, int64, error) {
		return m.defs.List(ctx, bizworkflow.DefinitionFilter{Keyword: keyword, Status: &enabled, Published: &published}, page, pageSize)
	})
}

// Definitions implements bizmonitor.Workflows.
func (m monitorWorkflows) Definitions(ctx context.Context) ([]bizmonitor.WorkflowDef, error) {
	defs, err := m.startable(ctx, "")
	if err != nil {
		return nil, err
	}
	out := make([]bizmonitor.WorkflowDef, 0, len(defs))
	for _, d := range defs {
		out = append(out, bizmonitor.WorkflowDef{Key: d.Key, Name: d.Name})
	}
	slices.SortStableFunc(out, func(a, b bizmonitor.WorkflowDef) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

// Definition implements bizmonitor.Workflows。流程域没有公开的「按标识取定义」：先用 KeyStartable 判定能否
// 发起，再按标识检索取名称（取不到名称时用标识代替）。
func (m monitorWorkflows) Definition(ctx context.Context, key string) (*bizmonitor.WorkflowDef, error) {
	if key == "" {
		return nil, nil
	}
	_, startable, err := m.defs.KeyStartable(ctx, key)
	if err != nil || !startable {
		return nil, err
	}
	defs, err := m.startable(ctx, key)
	if err != nil {
		return nil, err
	}
	def := &bizmonitor.WorkflowDef{Key: key, Name: key}
	for _, d := range defs {
		if d.Key == key {
			def.Name = d.Name
		}
	}
	return def, nil
}

// Start implements bizmonitor.Workflows：业务对象 = 告警事件，幂等键 = 事件 ID（同一发起人重复发起返回
// 首次的实例）。
func (m monitorWorkflows) Start(ctx context.Context, p bizmonitor.WorkflowStart) (string, error) {
	in, err := m.runtime.Start(ctx, bizworkflow.StartParams{
		DefinitionKey: p.DefinitionKey, BusinessType: mc.WorkflowBusinessType, BusinessID: p.AlertID, Title: p.Title,
		Initiator: p.Initiator, Variables: p.Variables, RequestID: p.AlertID,
	})
	if err != nil {
		return "", err
	}
	return in.ID, nil
}
