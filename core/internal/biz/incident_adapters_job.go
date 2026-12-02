package biz

import (
	"context"
	"fmt"

	bizincident "github.com/lanyulei/reborn/backend/core/internal/biz/incident"
	bizjob "github.com/lanyulei/reborn/backend/core/internal/biz/job"
	jc "github.com/lanyulei/reborn/backend/kit/jobcontract"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

// ---------------------------------------------------------------------------
// job
// ---------------------------------------------------------------------------

type incidentJobs struct {
	templates *bizjob.TemplateUsecase
	execs     *bizjob.ExecutionUsecase
}

// NewIncidentJobs 构造作业适配器。
func NewIncidentJobs(templates *bizjob.TemplateUsecase, execs *bizjob.ExecutionUsecase) bizincident.Jobs {
	return incidentJobs{templates: templates, execs: execs}
}

func jobTemplateOf(t *bizjob.Template) *bizincident.JobTemplate {
	out := &bizincident.JobTemplate{ID: t.ID, Name: t.Name, Description: t.Description, Enabled: t.Enabled}
	for _, p := range t.Params {
		out.ParamNames = append(out.ParamNames, p.Code)
	}
	return out
}

func (j incidentJobs) Templates(ctx context.Context, userID string) ([]*bizincident.JobTemplate, error) {
	enabled := true
	items, err := monitorPages(func(page, pageSize int64) ([]*bizjob.Template, int64, error) {
		return j.templates.List(ctx, userID, bizjob.TemplateFilter{Enabled: &enabled}, page, pageSize)
	})
	if err != nil {
		return nil, err
	}
	out := make([]*bizincident.JobTemplate, 0, len(items))
	for _, t := range items {
		out = append(out, jobTemplateOf(t))
	}
	return out, nil
}

func (j incidentJobs) Template(ctx context.Context, userID, id string) (*bizincident.JobTemplate, error) {
	t, err := j.templates.Get(ctx, userID, id)
	if err != nil {
		if e := kerrors.FromError(err); e != nil && (e.Code == 404 || e.Code == 403) {
			return nil, nil
		}
		return nil, err
	}
	return jobTemplateOf(t), nil
}

func jobExecutionOf(e *bizjob.Execution) *bizincident.JobExecution {
	out := &bizincident.JobExecution{ID: e.ID, Status: e.Status}
	switch e.Status {
	case jc.StatusSuccess:
		out.Finished, out.Succeeded, out.Summary = true, true, fmt.Sprintf("执行成功：%d 台主机", e.HostOK)
	case jc.StatusFailed, jc.StatusPartial, jc.StatusTimeout, jc.StatusUnknown, jc.StatusRejected, jc.StatusCanceled:
		out.Finished, out.Summary = true, fmt.Sprintf("执行未成功（状态 %d）：成功 %d / 失败 %d / 不可达 %d", e.Status, e.HostOK, e.HostFailed, e.HostUnreachable)
		if e.Error != "" {
			out.Summary += "：" + e.Error
		}
	}
	return out
}

// Submit implements bizincident.Jobs：以告警自愈的触发类型提交——作业域对非手动提交按执行人此刻的权限判定。
func (j incidentJobs) Submit(ctx context.Context, userID string, in bizincident.JobSubmit) (*bizincident.JobExecution, error) {
	e, err := j.execs.Submit(ctx, userID, bizjob.SubmitInput{
		TemplateID: in.TemplateID, Params: in.Params, CIIDs: in.CIIDs, RequestID: in.RequestID, Trigger: jc.TriggerAlert, TriggerRef: in.RequestID,
	})
	if err != nil {
		return nil, err
	}
	return jobExecutionOf(e), nil
}

func (j incidentJobs) Execution(ctx context.Context, id string) (*bizincident.JobExecution, error) {
	e, err := j.execs.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return jobExecutionOf(e), nil
}
