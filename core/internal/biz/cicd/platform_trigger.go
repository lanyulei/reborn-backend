package biz

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/workq"
)

// 平台作业 P2：platform/trigger（触发另一条流水线，可等其结束）、platform/job（提交 job 域作业并等待）、
// platform/approval（建审批工单，通过成功 / 驳回失败）。身份一律是运行的触发人（手动 = 点击人，自动 = 应用负责人），
// 后台动作显式判权（Permissions / 数据范围）。

const (
	// runExternalRef / ticketExternalRef 等待下游运行 / 审批工单时记在作业上的外部引用前缀。
	runExternalRef    = "run:"
	ticketExternalRef = "ticket:"
	// pollRun / pollTicket 轮询下游运行与审批结论的间隔。
	pollRun    = 5 * time.Second
	pollTicket = 15 * time.Second
	// maxTriggerDepth 上游触发链的最大深度（含本运行）。
	maxTriggerDepth = 5
)

// ---------------------------------------------------------------------------
// platform/trigger
// ---------------------------------------------------------------------------

func (uc *PlatformUsecase) trigger(ctx context.Context, run *Run, j *Job) (workq.Finisher, error) {
	if strings.HasPrefix(j.ExternalRef, runExternalRef) {
		downstream, err := uc.d.Runs.Get(ctx, strings.TrimPrefix(j.ExternalRef, runExternalRef))
		if err != nil {
			if errorsIs(err, ErrRunNotFound) {
				return uc.fail(j, cc.FailureInfra, "下游运行记录不存在（可能已被清理）"), nil
			}
			return nil, err
		}
		if cc.RunActive(downstream.Status) {
			return nil, uc.wait(ctx, j, j.ExternalRef, nil, pollRun)
		}
		outputs := map[string]string{"RUN_ID": downstream.ID, "RUN_STATUS": strconv.Itoa(int(downstream.Status))}
		if downstream.Status == cc.RunSucceeded {
			return uc.done(j, outputs), nil
		}
		return uc.fail(j, cc.FailureUser, fmt.Sprintf("下游运行 %s #%d %s：%s", downstream.PipelineName, downstream.Number, runStatusText[downstream.Status], downstream.Error)), nil
	}
	if uc.d.PipelineUC == nil || uc.d.Pipelines == nil {
		return uc.fail(j, cc.FailureConfig, "platform/trigger 不可用：流水线用例未装配"), nil
	}
	target := strings.TrimSpace(j.Spec.With[cc.TriggerWithPipeline])
	if target == "" {
		return uc.fail(j, cc.FailureConfig, "platform/trigger 缺少参数 pipeline"), nil
	}
	if depth, err := uc.chainDepth(ctx, run); err != nil {
		return nil, err
	} else if depth >= maxTriggerDepth {
		return uc.fail(j, cc.FailurePolicy, fmt.Sprintf("上游触发链已达 %d 层，不再继续触发", maxTriggerDepth)), nil
	}
	p, err := uc.findPipeline(ctx, run.ProjectID, target)
	if err != nil {
		if Rejected(err) {
			return uc.fail(j, cc.FailureConfig, Message(err)), nil
		}
		return nil, err
	}
	inputs := map[string]any{}
	for k, v := range j.Spec.With {
		if strings.HasPrefix(k, cc.TriggerWithInputs) {
			inputs[strings.TrimPrefix(k, cc.TriggerWithInputs)] = v
		}
	}
	downstream, err := uc.runDownstream(ctx, run, p, strings.TrimSpace(j.Spec.With[cc.TriggerWithRef]), inputs)
	if err != nil {
		if Rejected(err) {
			class := cc.FailureConfig
			if errorsIs(err, ErrForbidden) {
				class = cc.FailurePolicy
			}
			return uc.fail(j, class, "触发下游流水线被拒绝："+Message(err)), nil
		}
		return nil, err
	}
	outputs := map[string]string{"RUN_ID": downstream.ID}
	if !parseBool(j.Spec.With[cc.TriggerWithWait]) {
		outputs["RUN_STATUS"] = strconv.Itoa(int(downstream.Status))
		return uc.done(j, outputs), nil
	}
	return nil, uc.wait(ctx, j, runExternalRef+downstream.ID, outputs, pollRun)
}

// chainDepth 沿 upstream_run_id 往上数本运行所在的触发链深度（本运行算 1）。
func (uc *PlatformUsecase) chainDepth(ctx context.Context, run *Run) (int, error) {
	depth := 1
	cur := run
	for cur.UpstreamRunID != "" && depth < maxTriggerDepth {
		up, err := uc.d.Runs.Get(ctx, cur.UpstreamRunID)
		if err != nil {
			if errorsIs(err, ErrRunNotFound) {
				break
			}
			return 0, err
		}
		depth++
		cur = up
	}
	return depth, nil
}

// findPipeline 按 ID 或同项目内的名字找流水线；禁止触发发布流水线与别的项目的流水线。
func (uc *PlatformUsecase) findPipeline(ctx context.Context, projectID, target string) (*Pipeline, error) {
	var p *Pipeline
	if idgen.IsUUID(target) {
		found, err := uc.d.Pipelines.Get(ctx, target)
		if err != nil {
			return nil, err
		}
		p = found
	} else {
		items, _, err := uc.d.Pipelines.List(ctx, PipelineFilter{ProjectID: projectID, Keyword: target}, 1, 50)
		if err != nil {
			return nil, err
		}
		for _, it := range items {
			if it.Name == target {
				p = it
				break
			}
		}
		if p == nil {
			return nil, detail(ErrPipelineNotFound, "pipeline %q not found in this project", target)
		}
	}
	if p.ProjectID != projectID {
		return nil, detail(ErrPipelineInvalid, "pipeline %s belongs to another project", p.Name)
	}
	if p.IsRelease {
		return nil, detail(ErrPipelineInvalid, "release pipelines cannot be triggered; create a release instead")
	}
	return p, nil
}

// runDownstream 以上游运行触发人的身份建下游运行（Trigger=Upstream，记 upstream_run_id）。判权：触发人须持有运行权限
// 且在目标项目有开发档。与 PipelineUsecase.Run 同一套解析（规格、输入、事件、镜像仓库）。
func (uc *PlatformUsecase) runDownstream(ctx context.Context, run *Run, p *Pipeline, ref string, inputs map[string]any) (*Run, error) {
	if uc.d.Perms != nil {
		ok, err := uc.d.Perms.CanRun(ctx, run.Actor)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, detail(ErrForbidden, "the actor has no permission to run pipelines")
		}
	}
	if _, err := uc.d.RunUC.d.Scopes.Require(ctx, run.Actor, p.ProjectID, cc.LevelDevelop); err != nil {
		return nil, err
	}
	if !p.Enabled {
		return nil, ErrPipelineDisabled
	}
	project, err := uc.d.Projects.Get(ctx, p.ProjectID)
	if err != nil {
		return nil, err
	}
	var app *Application
	if p.AppID != "" {
		if app, err = uc.d.Apps.Get(ctx, p.AppID); err != nil {
			return nil, err
		}
	}
	if ref == "" && app != nil {
		ref = app.DefaultBranch
	}
	if ref != "" && !cc.ValidRef(ref) {
		return nil, detail(ErrInputsInvalid, "invalid ref %q", ref)
	}
	spec, err := uc.d.PipelineUC.ResolveSpec(ctx, p, app, ref)
	if err != nil {
		return nil, err
	}
	values, err := ValidateInputs(spec, inputs)
	if err != nil {
		return nil, err
	}
	event := cc.Event{}
	extra := map[string]string{}
	if app != nil {
		if event, err = uc.d.PipelineUC.resolveEvent(ctx, app, ref); err != nil {
			return nil, err
		}
		if extra["IMAGE"], err = uc.d.PipelineUC.imageRepo(ctx, app, project); err != nil {
			return nil, err
		}
	}
	return uc.d.RunUC.Create(ctx, &CreateRunInput{
		Pipeline: p, Project: project, App: app, Spec: spec, Trigger: cc.TriggerUpstream, TriggerRef: run.ID, Actor: run.Actor,
		Event: event, Inputs: values, Extra: extra, UpstreamRunID: run.ID,
	})
}

// parseBool with 参数里的布尔（true / yes / 1）。
func parseBool(s string) bool {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "true", "yes", "1", "on":
		return true
	}
	return false
}

// ---------------------------------------------------------------------------
// platform/job
// ---------------------------------------------------------------------------

func (uc *PlatformUsecase) jobAction(ctx context.Context, run *Run, j *Job) (workq.Finisher, error) {
	if uc.d.HostJobs == nil {
		return uc.fail(j, cc.FailureConfig, "platform/job 不可用：作业域未装配"), nil
	}
	if strings.HasPrefix(j.ExternalRef, jobExternalRef) {
		id := strings.TrimPrefix(j.ExternalRef, jobExternalRef)
		e, err := uc.d.HostJobs.Execution(ctx, id)
		if err != nil {
			return nil, err
		}
		if !e.Finished {
			return nil, uc.wait(ctx, j, j.ExternalRef, nil, pollJob)
		}
		outputs := map[string]string{"EXECUTION_ID": id, "EXECUTION_STATUS": strconv.Itoa(int(e.Status))}
		if e.Succeeded {
			return uc.done(j, outputs), nil
		}
		class := cc.FailureUser
		if e.Infra {
			class = cc.FailureInfra
		}
		return uc.fail(j, class, "作业未成功："+firstNonEmpty(e.Message, "状态 "+strconv.Itoa(int(e.Status)))), nil
	}
	templateID := strings.TrimSpace(j.Spec.With[cc.JobWithTemplate])
	if !idgen.IsUUID(templateID) {
		return uc.fail(j, cc.FailureConfig, "platform/job 缺少参数 template（作业模板 ID）"), nil
	}
	params := map[string]string{}
	for k, v := range j.Spec.With {
		if strings.HasPrefix(k, cc.JobWithParams) {
			params[strings.TrimPrefix(k, cc.JobWithParams)] = v
		}
	}
	var ciIDs []string
	for _, id := range strings.Split(j.Spec.With[cc.JobWithCIIDs], ",") {
		if id = strings.TrimSpace(id); id != "" {
			if !idgen.IsUUID(id) {
				return uc.fail(j, cc.FailureConfig, fmt.Sprintf("platform/job 的 ci_ids 含非法 ID %q", id)), nil
			}
			ciIDs = append(ciIDs, id)
		}
	}
	id, err := uc.d.HostJobs.Submit(ctx, run.Actor, HostJobSubmit{TemplateID: templateID, Params: params, CIIDs: ciIDs, RequestID: requestID("run", run.ID, j.Name)})
	if err != nil {
		if Rejected(err) {
			class := cc.FailureConfig
			if errorsIs(err, ErrForbidden) {
				class = cc.FailurePolicy
			}
			return uc.fail(j, class, "提交作业被拒绝："+Message(err)), nil
		}
		return nil, err
	}
	return nil, uc.wait(ctx, j, jobExternalRef+id, map[string]string{"EXECUTION_ID": id}, pollJob)
}

// ---------------------------------------------------------------------------
// platform/approval
// ---------------------------------------------------------------------------

func (uc *PlatformUsecase) approval(ctx context.Context, run *Run, j *Job) (workq.Finisher, error) {
	if uc.d.Approvals == nil {
		return uc.fail(j, cc.FailureConfig, "platform/approval 不可用：工单域未装配"), nil
	}
	if strings.HasPrefix(j.ExternalRef, ticketExternalRef) {
		ticketID := strings.TrimPrefix(j.ExternalRef, ticketExternalRef)
		finished, granted, err := uc.d.Approvals.Outcome(ctx, ticketID)
		if err != nil {
			if Rejected(err) {
				return uc.fail(j, cc.FailureInfra, "审批工单不可用："+Message(err)), nil
			}
			return nil, err
		}
		if !finished {
			return nil, uc.wait(ctx, j, j.ExternalRef, nil, pollTicket)
		}
		return uc.approvalResult(j, granted), nil
	}
	templateID := strings.TrimSpace(j.Spec.With[cc.ApprovalWithTemplate])
	if !idgen.IsUUID(templateID) {
		return uc.fail(j, cc.FailureConfig, "platform/approval 缺少参数 template（工单模板 ID）"), nil
	}
	title := strings.TrimSpace(j.Spec.With["title"])
	if title == "" {
		title = fmt.Sprintf("流水线审批：%s #%d · %s", run.PipelineName, run.Number, j.Name)
	}
	link := strings.TrimRight(string(uc.d.Site), "/") + RunPath(run.ID)
	detailText := fmt.Sprintf("流水线：%s\n运行：#%d\n作业：%s\n分支：%s\n提交：%s", run.PipelineName, run.Number, j.Name, firstNonEmpty(run.Event.Branch, run.Event.Tag), run.Event.SHA)
	id, _, finished, granted, err := uc.d.Approvals.Create(ctx, ApprovalTicket{
		TemplateID: templateID, Creator: run.Actor, Title: truncateRunes(title, 200), RequestID: requestID("run", run.ID, j.Name),
		Fields: map[string]string{TicketFieldSummary: title, TicketFieldDetail: detailText, TicketFieldLink: link},
	})
	if err != nil {
		if Rejected(err) {
			return uc.fail(j, cc.FailureConfig, "审批工单创建失败："+Message(err)), nil
		}
		return nil, err
	}
	outputs := map[string]string{"TICKET_ID": id}
	if finished {
		return uc.approvalResult(j, granted), nil
	}
	return nil, uc.wait(ctx, j, ticketExternalRef+id, outputs, pollTicket)
}

// approvalResult 审批通过 → 成功；驳回 / 撤回 / 无人审批 → 失败（policy）。
func (uc *PlatformUsecase) approvalResult(j *Job, granted bool) workq.Finisher {
	if granted {
		return uc.done(j, nil)
	}
	return uc.fail(j, cc.FailurePolicy, "审批未通过（被驳回、撤回，或没有发起人以外的人实际审批）")
}
