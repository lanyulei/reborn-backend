package biz

import (
	"context"
	"fmt"

	bizcicd "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	bizjob "github.com/lanyulei/reborn/backend/core/internal/biz/job"
	jc "github.com/lanyulei/reborn/backend/kit/jobcontract"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

// 持续交付 → 作业域：主机部署与 platform/job 以真人（发布人 / 运行触发人）身份提交作业模板（Trigger=CICD），作业域按其此刻
// 的权限与数据范围判定；cicd 只拿到执行 ID 与终态。

type cicdHostJobs struct {
	templates *bizjob.TemplateUsecase
	execs     *bizjob.ExecutionUsecase
}

// NewCicdHostJobs 构造作业适配器。
func NewCicdHostJobs(templates *bizjob.TemplateUsecase, execs *bizjob.ExecutionUsecase) bizcicd.HostJobs {
	return cicdHostJobs{templates: templates, execs: execs}
}

// Template implements bizcicd.HostJobs：不存在或对 owner 不可见返回 (nil, nil)。
func (j cicdHostJobs) Template(ctx context.Context, owner, id string) (*bizcicd.HostJobTemplate, error) {
	t, err := j.templates.Get(ctx, owner, id)
	if err != nil {
		if e := kerrors.FromError(err); e != nil && (e.Code == 404 || e.Code == 403) {
			return nil, nil
		}
		return nil, err
	}
	out := &bizcicd.HostJobTemplate{ID: t.ID, Name: t.Name, Version: t.Version, Enabled: t.Enabled}
	for _, p := range t.Params {
		out.ParamCodes = append(out.ParamCodes, p.Code)
	}
	return out, nil
}

// Submit implements bizcicd.HostJobs.
func (j cicdHostJobs) Submit(ctx context.Context, owner string, in bizcicd.HostJobSubmit) (string, error) {
	params := make(map[string]any, len(in.Params))
	for k, v := range in.Params {
		params[k] = v
	}
	e, err := j.execs.Submit(ctx, owner, bizjob.SubmitInput{
		TemplateID: in.TemplateID, Params: params, CIIDs: in.CIIDs, RequestID: in.RequestID, Trigger: jc.TriggerCICD, TriggerRef: in.RequestID,
	})
	if err != nil {
		return "", err
	}
	return e.ID, nil
}

// Execution implements bizcicd.HostJobs.
func (j cicdHostJobs) Execution(ctx context.Context, id string) (*bizcicd.HostJobExecution, error) {
	e, err := j.execs.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	out := &bizcicd.HostJobExecution{ID: e.ID, Status: e.Status}
	switch e.Status {
	case jc.StatusSuccess:
		out.Finished, out.Succeeded, out.Message = true, true, fmt.Sprintf("执行成功：%d 台主机", e.HostOK)
	case jc.StatusFailed, jc.StatusPartial, jc.StatusRejected, jc.StatusCanceled:
		out.Finished, out.Message = true, fmt.Sprintf("执行未成功（状态 %d）：成功 %d / 失败 %d / 不可达 %d", e.Status, e.HostOK, e.HostFailed, e.HostUnreachable)
	case jc.StatusTimeout, jc.StatusUnknown:
		out.Finished, out.Infra, out.Message = true, true, fmt.Sprintf("执行未成功（状态 %d）：成功 %d / 失败 %d / 不可达 %d", e.Status, e.HostOK, e.HostFailed, e.HostUnreachable)
	}
	if out.Finished && !out.Succeeded && e.Error != "" {
		out.Message += "：" + e.Error
	}
	return out, nil
}
