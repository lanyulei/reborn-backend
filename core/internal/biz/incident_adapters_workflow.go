package biz

import (
	"context"

	bizincident "github.com/lanyulei/reborn/backend/core/internal/biz/incident"
	bizworkflow "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"
)

// ---------------------------------------------------------------------------
// workflow：一行转发到 WorkflowPort
// ---------------------------------------------------------------------------

type incidentWorkflows struct {
	port *WorkflowPort
}

// NewIncidentWorkflows 构造流程适配器。
func NewIncidentWorkflows(port *WorkflowPort) bizincident.Workflows {
	return incidentWorkflows{port: port}
}

func (w incidentWorkflows) Definitions(ctx context.Context) ([]bizincident.Named, error) {
	defs, err := w.port.StartableDefinitions(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]bizincident.Named, 0, len(defs))
	for _, d := range defs {
		out = append(out, bizincident.Named{ID: d.Key, Name: d.Name})
	}
	return out, nil
}

func (w incidentWorkflows) Startable(ctx context.Context, key string) (string, bool, error) {
	d, err := w.port.Definition(ctx, key)
	if err != nil || d == nil || !d.Startable() {
		return "", false, err
	}
	return d.Name, true, nil
}

func (w incidentWorkflows) Start(ctx context.Context, p bizincident.WorkflowStart) (string, error) {
	return w.port.Start(ctx, bizworkflow.StartParams{
		DefinitionKey: p.DefinitionKey, BusinessType: bizincident.BusinessType, BusinessID: p.BusinessID, Title: p.Title,
		Initiator: p.Initiator, Variables: p.Variables, RequestID: p.RequestID,
	})
}

func (w incidentWorkflows) InstanceStatus(ctx context.Context, instanceID string) (int32, error) {
	d, err := w.port.Runtime.Get(ctx, instanceID, "", true)
	if err != nil {
		return 0, err
	}
	return d.State.Instance.Status, nil
}
