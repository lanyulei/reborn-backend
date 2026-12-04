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
// 流程：一行转发到 WorkflowPort
// ---------------------------------------------------------------------------

type monitorWorkflows struct {
	port *WorkflowPort
}

// NewMonitorWorkflows 构造监控域的流程适配器。
func NewMonitorWorkflows(port *WorkflowPort) bizmonitor.Workflows {
	return monitorWorkflows{port: port}
}

// Definitions implements bizmonitor.Workflows：按名称排序。
func (m monitorWorkflows) Definitions(ctx context.Context) ([]bizmonitor.WorkflowDef, error) {
	defs, err := m.port.StartableDefinitions(ctx)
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

// Definition implements bizmonitor.Workflows：能发起的才返回。
func (m monitorWorkflows) Definition(ctx context.Context, key string) (*bizmonitor.WorkflowDef, error) {
	d, err := m.port.Definition(ctx, key)
	if err != nil || d == nil || !d.Startable() {
		return nil, err
	}
	return &bizmonitor.WorkflowDef{Key: d.Key, Name: d.Name}, nil
}

// Start implements bizmonitor.Workflows：业务对象 = 告警事件，幂等键 = 事件 ID（同一发起人重复发起返回
// 首次的实例）。
func (m monitorWorkflows) Start(ctx context.Context, p bizmonitor.WorkflowStart) (string, error) {
	return m.port.Start(ctx, bizworkflow.StartParams{
		DefinitionKey: p.DefinitionKey, BusinessType: mc.WorkflowBusinessType, BusinessID: p.AlertID, Title: p.Title,
		Initiator: p.Initiator, Variables: p.Variables, RequestID: p.AlertID,
	})
}
