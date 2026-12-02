package biz

import (
	"context"

	bizincident "github.com/lanyulei/reborn/backend/core/internal/biz/incident"
	bizworkflow "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"
)

// ---------------------------------------------------------------------------
// workflow
// ---------------------------------------------------------------------------

type incidentWorkflows struct {
	defs    *bizworkflow.DefinitionUsecase
	runtime *bizworkflow.RuntimeUsecase
}

// NewIncidentWorkflows 构造流程适配器。
func NewIncidentWorkflows(defs *bizworkflow.DefinitionUsecase, runtime *bizworkflow.RuntimeUsecase) bizincident.Workflows {
	return incidentWorkflows{defs: defs, runtime: runtime}
}

func (w incidentWorkflows) Definitions(ctx context.Context) ([]bizincident.Named, error) {
	enabled, published := bizworkflow.DefinitionEnabled, true
	defs, err := monitorPages(func(page, pageSize int64) ([]*bizworkflow.Definition, int64, error) {
		return w.defs.List(ctx, bizworkflow.DefinitionFilter{Status: &enabled, Published: &published}, page, pageSize)
	})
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
	if key == "" {
		return "", false, nil
	}
	_, ok, err := w.defs.KeyStartable(ctx, key)
	if err != nil || !ok {
		return "", false, err
	}
	enabled := bizworkflow.DefinitionEnabled
	defs, _, err := w.defs.List(ctx, bizworkflow.DefinitionFilter{Keyword: key, Status: &enabled}, 1, 50)
	if err != nil {
		return "", false, err
	}
	for _, d := range defs {
		if d.Key == key {
			return d.Name, true, nil
		}
	}
	return key, true, nil
}

func (w incidentWorkflows) Start(ctx context.Context, p bizincident.WorkflowStart) (string, error) {
	in, err := w.runtime.Start(ctx, bizworkflow.StartParams{
		DefinitionKey: p.DefinitionKey, BusinessType: bizincident.BusinessType, BusinessID: p.BusinessID, Title: p.Title,
		Initiator: p.Initiator, Variables: p.Variables, RequestID: p.RequestID,
	})
	if err != nil {
		return "", err
	}
	return in.ID, nil
}

func (w incidentWorkflows) InstanceStatus(ctx context.Context, instanceID string) (int32, error) {
	d, err := w.runtime.Get(ctx, instanceID, "", true)
	if err != nil {
		return 0, err
	}
	return d.State.Instance.Status, nil
}
