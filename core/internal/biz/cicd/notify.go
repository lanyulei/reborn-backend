package biz

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"
	"unicode/utf8"

	notifyevents "github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/events"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/workq"
)

// notifyBatch 一轮至多处理的运行数；notifyMaxAttempts 一条运行的收尾最多尝试次数（之后放弃，不再阻塞后面的运行）。
const (
	notifyBatch       = 50
	notifyMaxAttempts = 8
)

// noticeTitleMaxBytes 通知标题的字节上限（通知域按字节限长）。
const noticeTitleMaxBytes = 255

// 状态与来源的中文名。
var (
	runStatusText = map[int32]string{
		cc.RunSucceeded: "成功", cc.RunFailed: "失败", cc.RunCancelled: "已取消", cc.RunUnknown: "结果未知（执行节点失联）",
	}
	failureText = map[string]string{
		cc.FailureUser: "代码问题", cc.FailureConfig: "配置问题", cc.FailurePolicy: "策略拦截", cc.FailureInfra: "平台问题",
	}
	triggerText = map[int32]string{
		cc.TriggerManual: "手动运行", cc.TriggerPush: "推送", cc.TriggerTag: "标签", cc.TriggerMergeRequest: "合并请求",
		cc.TriggerSchedule: "定时", cc.TriggerAPI: "开放接口", cc.TriggerUpstream: "上游流水线", cc.TriggerRelease: "发布",
	}
)

// NotifyDeps 结束处理用例的依赖。
type NotifyDeps struct {
	Txs         TxManager
	Runs        RunRepo
	RunUC       *RunUsecase
	Releases    *ReleaseUsecase
	Apps        ApplicationRepo
	Projects    ProjectRepo
	Notifier    Notifier
	Publisher   Publisher
	Integration *IntegrationUsecase
	Dir         Directory
	Site        SiteURL
	Log         *slog.Logger
}

// NotifyUsecase 运行结束后的处理：登记版本、收尾发布、发通知、回写提交状态、发总线事件。
// 入口有两个：引擎经事件总线通知（FinishedConsumer）、core 自己的轮询循环（Run）；两者以 cicd_run.notify_time 互斥。
type NotifyUsecase struct {
	d NotifyDeps
}

// NewNotifyUsecase new a NotifyUsecase.
func NewNotifyUsecase(d NotifyDeps) *NotifyUsecase {
	if d.Log == nil {
		d.Log = slog.Default()
	}
	return &NotifyUsecase{d: d}
}

// Run 处理已结束、尚未处理的运行（后台循环；多实例安全）。每条一个事务。
func (uc *NotifyUsecase) Run(ctx context.Context) (int, error) {
	return workq.Drain(ctx, uc.d.Txs.WithinTx, workq.DrainOptions{Name: "cicd run finished", Batch: notifyBatch, MaxConsecutiveFailures: 5},
		workq.RowHandler[Run, Tx]{
			Claim: func(ctx context.Context, tx Tx, exclude []string) (*Run, error) {
				return uc.d.Runs.ClaimUnnotifiedTx(ctx, tx, exclude)
			},
			ID:      func(r *Run) string { return r.ID },
			Process: uc.process,
			// 一条运行的收尾持续失败（通知域拒收、版本登记异常）不能堵住后面所有运行：记次数、退避，达到上限放弃。
			Fail: func(ctx context.Context, r *Run, cause error) error {
				return workq.RecordFailure(ctx, uc.d.Log, "cicd run finish handling", []any{"run_id", r.ID}, cause,
					func(ctx context.Context, _ string) (bool, error) {
						return uc.d.Runs.RecordNotifyFailure(ctx, r.ID, notifyMaxAttempts, workq.Backoff(r.NotifyAttempts+1, 30*time.Second, 10*time.Minute))
					})
			},
		})
}

// process 一条已结束运行的全部收尾动作（同一事务）。
func (uc *NotifyUsecase) process(ctx context.Context, tx Tx, run *Run) error {
	jobs, err := uc.d.Runs.JobsTx(ctx, tx, run.ID)
	if err != nil {
		return err
	}
	var app *Application
	if run.AppID != "" {
		if a, err := uc.d.Apps.GetTx(ctx, tx, run.AppID); err == nil {
			app = a
		}
	}
	if run.ReleaseID != "" {
		rel, err := uc.d.Releases.FinalizeTx(ctx, tx, run)
		if err != nil {
			return err
		}
		if rel == nil {
			if rel, err = uc.d.Releases.d.Repo.GetTx(ctx, tx, run.ReleaseID); err != nil {
				return err
			}
		}
		if err := uc.notifyRelease(ctx, tx, rel, app); err != nil {
			return err
		}
	} else {
		if run.Status == cc.RunSucceeded {
			if _, err := uc.d.RunUC.EnsureVersionTx(ctx, tx, run, jobs); err != nil {
				// 版本登记失败（输出不合法）不该让整条处理失败：记日志，继续通知。
				uc.d.Log.WarnContext(ctx, "cicd: register version failed", "run_id", run.ID, "error", err)
			}
		}
		if run.Status == cc.RunFailed || run.Status == cc.RunUnknown {
			if err := uc.notifyRun(ctx, tx, run, app); err != nil {
				return err
			}
		}
		if app != nil {
			uc.commitStatus(ctx, app, run)
			uc.mrComment(ctx, app, run, jobs)
		}
	}
	return uc.d.Publisher.PublishTx(ctx, tx, events.TopicCicdRunFinished, run.ID, events.CicdRunFinished{RunID: run.ID, Status: run.Status, ReleaseID: run.ReleaseID})
}

// notifyRun 运行失败通知：收件人 = 触发人 + 提交人（去重）。被本人取消的不通知。
func (uc *NotifyUsecase) notifyRun(ctx context.Context, tx Tx, run *Run, app *Application) error {
	recipients := dedupe(run.Actor, run.Event.AuthorUserID)
	if len(recipients) == 0 {
		return nil
	}
	appName, projectName := "", ""
	if app != nil {
		appName = app.Name
	}
	if names, err := uc.d.Projects.Names(ctx, []string{run.ProjectID}); err == nil {
		projectName = names[run.ProjectID]
	}
	short := run.Event.SHA
	if len(short) > 7 {
		short = short[:7]
	}
	duration := "—"
	if run.StartTime != nil && run.FinishTime != nil {
		duration = run.FinishTime.Sub(*run.StartTime).Round(time.Second).String()
	}
	severity := int32(2)
	if run.FailureClass == cc.FailureInfra || run.Status == cc.RunUnknown {
		severity = 3
	}
	title := fmt.Sprintf("流水线%s：%s #%d", runStatusText[run.Status], run.PipelineName, run.Number)
	return uc.d.Notifier.NotifyTx(ctx, tx, Notice{
		Severity: severity,
		Title:    truncateBytes(truncateRunes(title, 80), noticeTitleMaxBytes),
		Payload: notifyevents.CicdRunFailed{
			RunID: run.ID, Number: run.Number, PipelineName: run.PipelineName, AppName: appName, ProjectName: projectName,
			Status: run.Status, StatusText: runStatusText[run.Status], FailureClass: run.FailureClass, FailureText: failureText[run.FailureClass],
			Error: run.Error, Branch: firstNonEmpty(run.Event.Branch, run.Event.Tag), Commit: short, TriggerText: triggerText[run.Trigger],
			Duration: duration, URL: strings.TrimRight(string(uc.d.Site), "/") + RunPath(run.ID),
		},
		DedupKey:   fmt.Sprintf("cicd:run:%s:%d", strings.ReplaceAll(run.ID, "-", ""), run.Status),
		Recipients: recipients,
	})
}

// notifyRelease 发布结束通知：收件人 = 发起人。
func (uc *NotifyUsecase) notifyRelease(ctx context.Context, tx Tx, rel *Release, app *Application) error {
	if cc.ReleaseActive(rel.Status) {
		return nil
	}
	uc.d.Releases.Fill(ctx, []*Release{rel})
	severity := int32(1)
	if rel.Status == cc.ReleaseFailed {
		severity = 2
	}
	title := fmt.Sprintf("%s%s：%s → %s（%s）", kindText(rel.Kind), releaseStatusText(rel.Status), rel.AppName, rel.EnvName, rel.VersionName)
	return uc.d.Notifier.NotifyTx(ctx, tx, Notice{
		Severity: severity,
		Title:    truncateBytes(truncateRunes(title, 80), noticeTitleMaxBytes),
		Payload: notifyevents.CicdReleaseFinished{CicdRelease: notifyevents.CicdRelease{
			ReleaseID: rel.ID, AppName: rel.AppName, EnvName: rel.EnvName, VersionName: rel.VersionName, Image: rel.Image, KindText: kindText(rel.Kind),
			Status: rel.Status, StatusText: releaseStatusText(rel.Status), Error: rel.Error, ActorName: rel.ActorName, TicketNumber: rel.TicketNumber,
			URL: strings.TrimRight(string(uc.d.Site), "/") + "/cicd/release/" + rel.ID,
		}},
		DedupKey:   fmt.Sprintf("cicd:release:%s:%d", strings.ReplaceAll(rel.ID, "-", ""), rel.Status),
		Recipients: []string{rel.Actor},
	})
}

// commitStatus 回写最终的提交状态（尽力而为）。
func (uc *NotifyUsecase) commitStatus(ctx context.Context, app *Application, run *Run) {
	if run.Event.SHA == "" || run.Trigger == cc.TriggerSchedule || run.Trigger == cc.TriggerManual && run.Event.Branch == "" {
		return
	}
	_, client, err := uc.d.Integration.Client(ctx, app.ScmSourceID)
	if err != nil {
		return
	}
	state, desc := CommitSuccess, "运行成功"
	switch run.Status {
	case cc.RunFailed:
		state, desc = CommitFailure, "运行失败："+truncateRunes(run.Error, 120)
	case cc.RunCancelled:
		state, desc = CommitError, "运行已取消"
	case cc.RunUnknown:
		state, desc = CommitError, "结果未知（执行节点失联）"
	}
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := client.SetCommitStatus(cctx, app.Repo, run.Event.SHA, CommitStatus{
		State: state, Context: "reborn/" + run.PipelineName, Description: desc, TargetURL: strings.TrimRight(string(uc.d.Site), "/") + RunPath(run.ID),
	}); err != nil {
		uc.d.Log.WarnContext(ctx, "cicd: set commit status failed", "app", app.Name, "run_id", run.ID, "error", err)
	}
}

func dedupe(ids ...string) []string {
	out := make([]string, 0, len(ids))
	seen := map[string]struct{}{}
	for _, id := range ids {
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

// truncateBytes 按字节截断到至多 max 字节，且不切开字符。
func truncateBytes(s string, max int) string {
	if len(s) <= max {
		return s
	}
	for max > 0 && !utf8.RuneStart(s[max]) {
		max--
	}
	return s[:max]
}

// ---------------------------------------------------------------------------
// 事件总线消费者
// ---------------------------------------------------------------------------

// FinishedConsumerName 事件总线上 reborn.cicd.run.finished 的消费者名。
const FinishedConsumerName = "core-cicd-run-finished"

// FinishedConsumer 引擎发出的「运行结束」事件的消费者：按 ID 领取并处理。与轮询循环互斥靠 cicd_run.notify_time。
type FinishedConsumer struct {
	uc   *NotifyUsecase
	gate EventGate
}

// NewFinishedConsumer new a FinishedConsumer.
func NewFinishedConsumer(uc *NotifyUsecase, gate EventGate) *FinishedConsumer {
	return &FinishedConsumer{uc: uc, gate: gate}
}

// Handle implements eventbus.Handler。
func (c *FinishedConsumer) Handle(ctx context.Context, ev *eventbus.Event) error {
	var p events.CicdRunFinished
	if err := json.Unmarshal(ev.Payload, &p); err != nil || !idgen.IsUUID(p.RunID) {
		return fmt.Errorf("%w: cicd run finished payload: %v", eventbus.ErrDrop, err)
	}
	return c.uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
		fresh, err := c.gate.Consume(ctx, tx, FinishedConsumerName, ev.ID)
		if err != nil || !fresh {
			return err
		}
		run, err := c.uc.d.Runs.ClaimByIDTx(ctx, tx, p.RunID)
		if err != nil || run == nil {
			return err
		}
		return c.uc.process(ctx, tx, run)
	})
}
