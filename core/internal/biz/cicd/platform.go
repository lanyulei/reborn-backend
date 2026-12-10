package biz

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path"
	"strconv"
	"strings"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/workq"
	"gopkg.in/yaml.v3"
)

// 平台作业循环的参数。
const (
	platformBatch = 10
	// platformLease 领取后的租约：渲染清单最多读几十个文件、再写集群，单条可能跑几分钟；顺序处理第二条起先续租。
	platformLease       = 5 * time.Minute
	platformMaxAttempts = 5
	// pollRelease / pollChange / pollHealth 等待外部结果的轮询间隔。
	pollRelease = 5 * time.Second
	pollChange  = 10 * time.Second
	pollHealth  = 10 * time.Second
	// maxManifestFiles 清单目录里最多读取的文件数；maxManifestBytes 单个清单文件的字节上限。
	maxManifestFiles = 50
	maxManifestBytes = 1 << 20
)

// PlatformDeps 平台作业用例的依赖。
type PlatformDeps struct {
	Txs         TxManager
	Jobs        PlatformJobRepo
	Runs        RunRepo
	RunUC       *RunUsecase
	Releases    *ReleaseUsecase
	Apps        ApplicationRepo
	Envs        EnvironmentRepo
	Projects    ProjectRepo
	Versions    VersionRepo
	Deployer    Deployer
	Integration *IntegrationUsecase
	Log         *slog.Logger
	Clock       Clock
	// P2：主机部署 / platform/job 经 job 域；批间暂停通知发起人；platform/trigger 以运行触发人身份触发下游并显式判权；
	// platform/approval 建审批工单并轮询结论。都允许为 nil（相应能力返回配置类失败）。
	HostJobs   HostJobs
	Notifier   Notifier
	Site       SiteURL
	Perms      Permissions
	Approvals  Approvals
	Pipelines  PipelineRepo
	PipelineUC *PipelineUsecase
	// Rollouts 渐进式发布的进度快照（P3）。
	Rollouts RolloutRepo
}

// PlatformUsecase 执行平台动作作业（uses: platform/*）：由 core 循环领取、推进、落账；等待外部结果的作业
// 以「等待外部」状态周期轮询，不占执行节点容量。
type PlatformUsecase struct {
	d      PlatformDeps
	runner *workq.Runner[*Job]
}

// NewPlatformUsecase new a PlatformUsecase.
func NewPlatformUsecase(d PlatformDeps) (*PlatformUsecase, error) {
	if d.Clock == nil {
		d.Clock = time.Now
	}
	if d.Log == nil {
		d.Log = slog.Default()
	}
	uc := &PlatformUsecase{d: d}
	runner, err := workq.New[*Job](platformStore{uc: uc}, uc.handle, workq.Policy[*Job]{
		Name: "cicd-platform-job", Batch: platformBatch, Lease: platformLease, Renew: true,
		Attempts:    func(j *Job) int32 { return j.Attempt },
		MaxAttempts: func(*Job) int32 { return platformMaxAttempts },
		// 业务规则拒绝（4xx）与配置类问题不重试；其余（数据库、集群暂时不可达）重试到上限。
		Permanent: func(err error) bool { return workq.IsPermanent(err) || Rejected(err) },
		Backoff:   func(attempts int32) time.Duration { return workq.Backoff(attempts, 5*time.Second, 2*time.Minute) },
		Logger:    d.Log,
		Attrs:     func(j *Job) []any { return []any{"job_id", j.ID, "run_id", j.RunID, "uses", j.Spec.Uses} },
	})
	if err != nil {
		return nil, err
	}
	uc.runner = runner
	return uc, nil
}

// Run 领取并处理一批平台作业（后台循环；多实例安全）。
func (uc *PlatformUsecase) Run(ctx context.Context) (int, error) { return uc.runner.Run(ctx) }

// platformStore kit/workq.Store 的实现：领取由仓储完成，成功 / 失败的落账走 finish（含 DAG 结算）。
type platformStore struct {
	uc *PlatformUsecase
}

func (s platformStore) Claim(ctx context.Context, limit int, lease time.Duration) ([]*Job, error) {
	return s.uc.d.Jobs.Claim(ctx, limit, lease)
}

// Renew implements workq.Renewer.
func (s platformStore) Renew(ctx context.Context, j *Job, lease time.Duration) (bool, error) {
	return s.uc.d.Jobs.Renew(ctx, j.ID, j.Attempt, lease)
}

func (s platformStore) Done(ctx context.Context, j *Job) error {
	return s.uc.finish(ctx, j, cc.JobSucceeded, "", "", nil)
}

func (s platformStore) Drop(ctx context.Context, j *Job, reason string) error {
	// 带上作业内存里的进度输出（部署作业的 targets_applied）：自动回滚据此判断环境是否已被改动。
	return s.uc.finish(ctx, j, cc.JobFailed, cc.FailureConfig, reason, j.Outputs)
}

func (s platformStore) Retry(ctx context.Context, j *Job, backoff time.Duration, reason string) error {
	return s.uc.d.Jobs.Retry(ctx, j.ID, backoff, reason)
}

func (s platformStore) Release(ctx context.Context, j *Job) error {
	return s.uc.d.Jobs.Release(ctx, j.ID)
}

// finish 作业落终态 → DAG 结算 → 运行到终态且属于发布时收尾发布。
func (uc *PlatformUsecase) finish(ctx context.Context, j *Job, status int32, class, msg string, outputs map[string]string) error {
	return uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
		if err := uc.d.Jobs.FinishTx(ctx, tx, j.ID, status, class, truncateRunes(msg, cc.MaxErrorLen), outputs); err != nil {
			return err
		}
		finished, err := cc.Settle(ctx, tx, j.RunID)
		if err != nil || !finished {
			return err
		}
		run, err := uc.d.Runs.GetTx(ctx, tx, j.RunID)
		if err != nil {
			return err
		}
		_, err = uc.d.Releases.FinalizeTx(ctx, tx, run)
		return err
	})
}

// wait 作业转入等待外部：记外部对象与进度，退避后再处理。
func (uc *PlatformUsecase) wait(ctx context.Context, j *Job, externalRef string, outputs map[string]string, backoff time.Duration) error {
	if err := uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
		return uc.d.Jobs.WaitTx(ctx, tx, j.ID, externalRef, outputs, backoff)
	}); err != nil {
		return err
	}
	return workq.ErrSettled
}

// done 返回成功落账的 Finisher。
func (uc *PlatformUsecase) done(j *Job, outputs map[string]string) workq.Finisher {
	return func(ctx context.Context) error { return uc.finish(ctx, j, cc.JobSucceeded, "", "", outputs) }
}

// fail 返回失败落账的 Finisher。
func (uc *PlatformUsecase) fail(j *Job, class, msg string) workq.Finisher {
	return func(ctx context.Context) error { return uc.finish(ctx, j, cc.JobFailed, class, msg, nil) }
}

// handle 处理一条平台作业。
func (uc *PlatformUsecase) handle(ctx context.Context, j *Job) (workq.Finisher, error) {
	run, err := uc.d.Runs.Get(ctx, j.RunID)
	if err != nil {
		return nil, err
	}
	if run.CancelRequested {
		return func(ctx context.Context) error { return uc.finish(ctx, j, cc.JobCancelled, "", "运行已取消", nil) }, nil
	}
	if j.Status == cc.JobQueued {
		started := false
		if err := uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
			var err error
			if started, err = uc.d.Jobs.StartTx(ctx, tx, j.ID); err != nil || !started {
				return err
			}
			return uc.d.Jobs.RunStartedTx(ctx, tx, j.RunID)
		}); err != nil {
			return nil, err
		}
		if !started {
			// 读取运行状态到这里之间作业被取消（或被别的实例处理）：不执行动作，也不落账。
			return nil, workq.ErrSettled
		}
		now := uc.d.Clock()
		j.StartTime = &now
		j.Status = cc.JobRunning
	}
	_, name, _, ok := cc.ParseUses(j.Spec.Uses)
	if !ok {
		return nil, workq.Permanent("invalid platform action %q", j.Spec.Uses)
	}
	// 已经落过外部动作（在等结果）的作业不再拦：只在动作发生之前判。
	if j.ExternalRef == "" {
		why, err := uc.mrBlocked(ctx, run, name)
		if err != nil {
			return nil, err
		}
		if why != "" {
			return uc.fail(j, cc.FailurePolicy, why), nil
		}
		why, err = uc.refBlocked(ctx, run, j, name)
		if err != nil {
			return nil, err
		}
		if why != "" {
			return uc.fail(j, cc.FailurePolicy, why), nil
		}
	}
	switch name {
	case cc.PlatformDeploy:
		return uc.deploy(ctx, run, j)
	case cc.PlatformDeployTarget:
		return uc.deployTarget(ctx, run, j)
	case cc.PlatformObserve:
		return uc.observe(ctx, run, j)
	case cc.PlatformWait:
		return uc.waitAction(ctx, j)
	case cc.PlatformTrigger:
		return uc.trigger(ctx, run, j)
	case cc.PlatformJob:
		return uc.jobAction(ctx, run, j)
	case cc.PlatformApproval:
		return uc.approval(ctx, run, j)
	}
	return nil, workq.Permanent("platform action %q is not supported yet", name)
}

// mrBlocked 合并请求触发的运行里，仓库文件来源的流水线不得执行以应用负责人（或放行人）身份落地的平台动作
// （deploy / trigger / job）：这类运行的流水线定义取自合并请求的头部提交，能推分支的人就能改，而动作的权限判的是
// 负责人。返回非空原因 = 拒绝。平台定义的流水线不受影响（定义由有编辑权限的人在平台上维护）；流水线已删除按拒绝处理。
func (uc *PlatformUsecase) mrBlocked(ctx context.Context, run *Run, action string) (string, error) {
	if run.Event.MR == nil || uc.d.Pipelines == nil {
		return "", nil
	}
	if action != cc.PlatformDeploy && action != cc.PlatformTrigger && action != cc.PlatformJob {
		return "", nil
	}
	// 按运行创建时冻结的定义来源判（系统变量 PIPELINE_SOURCE）：运行建好之后流水线被改成平台来源不会放行。
	// 没有这个变量的是升级前建的运行，退回看流水线当前的来源。
	var source string
	if run.Spec != nil {
		source = run.Spec.Variables[varPipelineSource]
	}
	if source == "" {
		p, err := uc.d.Pipelines.Get(ctx, run.PipelineID)
		if err != nil && !errorsIs(err, ErrPipelineNotFound) {
			return "", err
		}
		if p != nil {
			source = pipelineSourceName(p.Source)
		}
	}
	if source == pipelineSourceName(cc.SourcePlatform) {
		return "", nil
	}
	return fmt.Sprintf("合并请求触发的运行不能执行 platform/%s：流水线定义来自合并请求的提交，未经目标分支评审（合并后由目标分支的运行执行，或改用平台定义的流水线）", action), nil
}

// ---------------------------------------------------------------------------
// platform/deploy：流水线内的自动部署 = 以应用负责人身份创建一次发布并等待其结束
// ---------------------------------------------------------------------------

func (uc *PlatformUsecase) deploy(ctx context.Context, run *Run, j *Job) (workq.Finisher, error) {
	if j.ExternalRef != "" {
		rel, err := uc.d.Releases.GetByID(ctx, j.ExternalRef)
		if err != nil {
			return nil, err
		}
		if cc.ReleaseActive(rel.Status) {
			return nil, uc.wait(ctx, j, rel.ID, nil, pollRelease)
		}
		outputs := map[string]string{"RELEASE_ID": rel.ID, "RELEASE_STATUS": strconv.Itoa(int(rel.Status))}
		if rel.Status == cc.ReleaseSucceeded {
			return uc.done(j, outputs), nil
		}
		class := cc.FailureUser
		if rel.Status == cc.ReleaseRejected {
			class = cc.FailurePolicy
		}
		return uc.fail(j, class, "发布未成功："+firstNonEmpty(rel.Error, releaseStatusText(rel.Status))), nil
	}
	if run.AppID == "" {
		return uc.fail(j, cc.FailureConfig, "platform/deploy 只能用于绑定了应用的流水线"), nil
	}
	envName := strings.TrimSpace(j.Spec.With["environment"])
	if envName == "" {
		return uc.fail(j, cc.FailureConfig, "platform/deploy 缺少参数 environment"), nil
	}
	envs, err := uc.d.Envs.List(ctx, run.ProjectID)
	if err != nil {
		return nil, err
	}
	var env *Environment
	for _, e := range envs {
		if e.Name == envName {
			env = e
			break
		}
	}
	if env == nil {
		return uc.fail(j, cc.FailureConfig, fmt.Sprintf("环境 %q 不存在", envName)), nil
	}
	app, err := uc.d.Apps.Get(ctx, run.AppID)
	if err != nil {
		return nil, err
	}
	var version *Version
	if err := uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
		jobs, err := uc.d.Runs.JobsTx(ctx, tx, run.ID)
		if err != nil {
			return err
		}
		version, err = uc.d.RunUC.EnsureVersionTx(ctx, tx, run, jobs)
		return err
	}); err != nil {
		if Rejected(err) {
			class := cc.FailureConfig
			if errorsIs(err, ErrPolicyBlocked) {
				class = cc.FailurePolicy
			}
			return uc.fail(j, class, Message(err)), nil
		}
		return nil, err
	}
	if version == nil {
		return uc.fail(j, cc.FailureConfig, "本次运行没有产出镜像（前置作业需使用 builtin/build-image 并输出 IMAGE_DIGEST）"), nil
	}
	rel, err := uc.d.Releases.Create(ctx, ReleaseRequest{
		AppID: app.ID, EnvID: env.ID, VersionID: version.ID, Kind: cc.ReleaseDeploy, Trigger: run.Trigger, Actor: app.Owner,
		RequestID: requestID("run", run.ID, j.Name),
	})
	if err != nil {
		if Rejected(err) {
			class := cc.FailureConfig
			if errorsIs(err, ErrForbidden) || errorsIs(err, ErrEnvLocked) || errorsIs(err, ErrApprovalUnavailable) {
				class = cc.FailurePolicy
			}
			return uc.fail(j, class, "自动部署被拒绝："+Message(err)), nil
		}
		return nil, err
	}
	return nil, uc.wait(ctx, j, rel.ID, map[string]string{"RELEASE_ID": rel.ID}, pollRelease)
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

// releaseStatusText 发布状态的中文。
func releaseStatusText(s int32) string {
	switch s {
	case cc.ReleasePendingApproval:
		return "待审批"
	case cc.ReleaseQueued:
		return "排队中"
	case cc.ReleaseRunning:
		return "执行中"
	case cc.ReleaseSucceeded:
		return "成功"
	case cc.ReleaseFailed:
		return "失败"
	case cc.ReleaseRejected:
		return "审批未通过"
	case cc.ReleaseCancelled:
		return "已取消"
	}
	return fmt.Sprintf("状态 %d", s)
}

// ---------------------------------------------------------------------------
// platform/deploy-target：发布流水线内部，把版本部署到环境的各目标（顺序；要审批的目标等变更单执行完再继续）
// ---------------------------------------------------------------------------

func (uc *PlatformUsecase) deployTarget(ctx context.Context, run *Run, j *Job) (workq.Finisher, error) {
	if run.ReleaseID == "" {
		return uc.fail(j, cc.FailureConfig, "platform/deploy-target 只能用于发布流水线"), nil
	}
	rel, err := uc.d.Releases.GetByID(ctx, run.ReleaseID)
	if err != nil {
		return nil, err
	}
	outputs := map[string]string{}
	for k, v := range j.Outputs {
		outputs[k] = v
	}
	j.Outputs = outputs // 之后的进度（targets_applied）在失败落账时一并写回，见 failWith / platformStore.Drop
	idx, _ := strconv.Atoi(outputs["target_index"])
	app, err := uc.d.Apps.Get(ctx, rel.AppID)
	if err != nil {
		return nil, err
	}
	targets := rel.Config.Targets
	size, total := rel.Config.BatchSize, batchTotal(len(rel.Config.Targets), rel.Config.BatchSize)
	// resumedBatch 批间等待被放行：这一批的开头不再暂停。
	resumedBatch := 0
	// 上一个目标还在执行：变更单等它执行完；Helm 写操作（同步窗口内未完成）轮询 Release 状态；主机作业轮询 job 执行。
	switch {
	case strings.HasPrefix(j.ExternalRef, helmExternalRef):
		release := strings.TrimPrefix(j.ExternalRef, helmExternalRef)
		if idx >= len(targets) {
			return uc.fail(j, cc.FailureConfig, "部署目标索引越界"), nil
		}
		t := targets[idx]
		st, err := uc.d.Deployer.HelmStatus(ctx, rel.Actor, t.ClusterID, t.Namespace, release)
		if err != nil {
			return nil, err
		}
		switch {
		case !st.Found:
			return uc.fail(j, cc.FailureInfra, fmt.Sprintf("目标 %d（%s）：Helm Release %s 不存在", idx+1, t.Namespace, release)), nil
		case strings.HasPrefix(st.Status, "pending"):
			return nil, uc.wait(ctx, j, j.ExternalRef, outputs, pollChange)
		case st.Status != "deployed":
			return uc.fail(j, cc.FailureInfra, fmt.Sprintf("目标 %d（%s）：Helm Release %s 状态 %s：%s", idx+1, t.Namespace, release, st.Status, st.Message)), nil
		}
		idx++
	case strings.HasPrefix(j.ExternalRef, jobExternalRef):
		finished, class, msg, err := uc.hostExecutionOutcome(ctx, strings.TrimPrefix(j.ExternalRef, jobExternalRef), idx)
		if err != nil {
			return nil, err
		}
		if !finished {
			return nil, uc.wait(ctx, j, j.ExternalRef, outputs, pollJob)
		}
		if class != "" {
			return uc.fail(j, class, msg), nil
		}
		idx++
	case strings.HasPrefix(j.ExternalRef, cc.BatchExternalRefPrefix):
		// 批间等待被放行（ResumeCicdRelease）：target_index 已是下一批的第一个目标。
		resumedBatch, _ = parseBatchRef(j.ExternalRef)
		delete(outputs, "batch_waiting")
	case j.ExternalRef != "":
		st, err := uc.d.Deployer.Change(ctx, j.ExternalRef)
		if err != nil {
			return nil, err
		}
		if !st.Finished {
			return nil, uc.wait(ctx, j, j.ExternalRef, outputs, pollChange)
		}
		if !st.Succeeded {
			return uc.fail(j, cc.FailureInfra, fmt.Sprintf("目标 %d 的变更单未执行成功：%s", idx+1, st.Message)), nil
		}
		idx++
	}
	outputs["target_index"] = strconv.Itoa(idx)
	for ; idx < len(targets); idx++ {
		t := targets[idx]
		// 新一批开始：批间暂停时转入等待，通知发起人，等人放行。
		if batchStartsAt(idx, size) && rel.Config.BatchPause {
			if next := batchOf(idx, size); next != resumedBatch {
				outputs["target_index"] = strconv.Itoa(idx)
				outputs["batch_waiting"] = strconv.Itoa(next)
				uc.notifyBatchWaiting(ctx, rel, next-1, total)
				return nil, uc.wait(ctx, j, batchRef(next), outputs, batchPauseBackoff)
			}
		}
		// 逐目标前复查取消：取消不会打断正在处理的作业（见 sqlCancelIdleJobs），在这里停下并带着进度落账。
		if cur, err := uc.d.Runs.Get(ctx, run.ID); err != nil {
			return nil, err
		} else if cur.CancelRequested {
			return func(ctx context.Context) error {
				return uc.finish(ctx, j, cc.JobCancelled, "", "运行已取消", outputs)
			}, nil
		}
		// 逐目标前续租：目标多、渲染或集群慢时一条作业会跑过租约，别的实例重新领走后从落库的进度重做，
		// 两边同时写同一批目标。续租未命中即已不归本次领取所有：停下，什么都不落账。
		if held, err := uc.d.Jobs.Renew(ctx, j.ID, j.Attempt, platformLease); err != nil {
			return nil, err
		} else if !held {
			return func(context.Context) error { return workq.ErrFenceLost }, nil
		}
		result, err := uc.applyTarget(ctx, rel, app, idx, t)
		if err != nil {
			if Rejected(err) || errors.Is(err, ErrWorkloadNotFound) {
				return uc.failWith(j, cc.FailureConfig, fmt.Sprintf("目标 %d（%s）：%s", idx+1, firstNonEmpty(t.Namespace, t.JobTemplateID), Message(err)), outputs), nil
			}
			return nil, err
		}
		outputs["target_index"] = strconv.Itoa(idx)
		if result.Note != "" {
			outputs["note"] = result.Note
		}
		if result.ChangeID == "" { // 只开了变更单还不算写过目标（可能被驳回）；它执行成功后 target_index 会前进
			outputs["targets_applied"] = strconv.Itoa(idx + 1)
		}
		if result.ExecutionID != "" {
			outputs["execution_ids"] = strings.TrimPrefix(outputs["execution_ids"]+","+result.ExecutionID, ",")
			return nil, uc.wait(ctx, j, jobExternalRef+result.ExecutionID, outputs, pollJob)
		}
		if result.Pending {
			name := app.Name
			if h := rel.Config.Deploy.Helm; h != nil && strings.TrimSpace(h.ReleaseName) != "" {
				name = strings.TrimSpace(h.ReleaseName)
			}
			return nil, uc.wait(ctx, j, helmExternalRef+name, outputs, pollChange)
		}
		if result.ChangeID != "" {
			outputs["change_ids"] = strings.TrimPrefix(outputs["change_ids"]+","+result.ChangeID, ",")
			if err := uc.d.Txs.WithinTx(ctx, func(tx Tx) error { return uc.d.Releases.d.Repo.AddChangeTx(ctx, tx, rel.ID, result.ChangeID) }); err != nil {
				// 变更单已在集群侧创建，不能因为记账失败重做（会再开一张）；记日志，作业继续等它执行。
				uc.d.Log.WarnContext(ctx, "cicd: record release change failed", "release_id", rel.ID, "change_id", result.ChangeID, "error", err)
			}
			return nil, uc.wait(ctx, j, result.ChangeID, outputs, pollChange)
		}
	}
	outputs["target_index"] = strconv.Itoa(len(targets))
	outputs["targets_done"] = strconv.Itoa(len(targets))
	return uc.done(j, outputs), nil
}

// applyTarget 按部署方式对一个目标执行写操作（以发布人身份）。主机目标走 job 域。
func (uc *PlatformUsecase) applyTarget(ctx context.Context, rel *Release, app *Application, idx int, t DeployTarget) (*DeployResult, error) {
	if t.Kind == cc.TargetKindHost {
		return uc.applyHost(ctx, rel, app, idx, t)
	}
	switch rel.Config.Method {
	case cc.DeploySetImage:
		ref := WorkloadRef{Kind: "Deployment"}
		if rel.Config.Deploy.Workload != nil {
			ref = *rel.Config.Deploy.Workload
		}
		if ref.Name == "" {
			ref.Name = app.Name
		}
		return uc.d.Deployer.SetImage(ctx, rel.Actor, t.ClusterID, t.Namespace, ref, rel.Config.Image)
	case cc.DeployManifest:
		yamlText, err := uc.renderManifests(ctx, rel, app, t)
		if err != nil {
			return nil, err
		}
		return uc.d.Deployer.ApplyManifest(ctx, rel.Actor, t.ClusterID, t.Namespace, yamlText)
	case cc.DeployForm:
		vars, err := uc.releaseVars(ctx, rel, app)
		if err != nil {
			return nil, err
		}
		vars["NAMESPACE"] = t.Namespace
		yamlText, err := renderFormManifests(app.Name, rel.Config.Image, rel.Config.Deploy.Form, vars)
		if err != nil {
			return nil, err
		}
		return uc.d.Deployer.ApplyManifest(ctx, rel.Actor, t.ClusterID, t.Namespace, yamlText)
	case cc.DeployHelm:
		req, err := uc.helmRequest(ctx, rel, app, t)
		if err != nil {
			return nil, err
		}
		// 是否已安装以 Release 本身为准（helm-get），不靠预检应答里的字段推断：装过的走 upgrade，否则 install。
		st, err := uc.d.Deployer.HelmStatus(ctx, rel.Actor, t.ClusterID, t.Namespace, req.ReleaseName)
		if err != nil {
			return nil, err
		}
		return uc.d.Deployer.HelmApply(ctx, rel.Actor, t.ClusterID, t.Namespace, *req, st.Found)
	case cc.DeployGitOps:
		return uc.applyGitOps(ctx, rel, app, idx, t)
	case cc.DeployHost:
		return nil, detail(ErrReleaseInvalid, "target %d is not a host target but the binding uses the host deploy method", idx+1)
	}
	return nil, detail(ErrReleaseInvalid, "unknown deploy method %d", rel.Config.Method)
}

// helmExternalRef Helm 写操作在同步窗口内未完成时记在作业上的外部引用（区别于变更单 ID）。
const helmExternalRef = "helm:"

// helmRequest 由发布配置算出一次 Helm 安装 / 升级的参数：变量展开后的 values 里按 image_key 注入本次镜像。
// Chart 二选一：已登记 Helm 仓库里的 Chart（repo_id + chart），或应用代码仓库里的 Chart 目录（chart_path，
// 按版本对应的提交打包后内联送到数据面）。
func (uc *PlatformUsecase) helmRequest(ctx context.Context, rel *Release, app *Application, t DeployTarget) (*HelmRequest, error) {
	h := rel.Config.Deploy.Helm
	if h == nil {
		return nil, detail(ErrReleaseInvalid, "helm deployment is not configured for this environment")
	}
	if h.ChartPath == "" && (h.RepoID == "" || h.Chart == "") {
		return nil, detail(ErrReleaseInvalid, "helm chart is not configured: set chart_path (directory in the repository) or repo_id + chart")
	}
	env, err := uc.d.Envs.Get(ctx, rel.EnvID)
	if err != nil {
		return nil, err
	}
	project, err := uc.d.Projects.Get(ctx, rel.ProjectID)
	if err != nil {
		return nil, err
	}
	version, err := uc.d.Versions.Get(ctx, rel.VersionID)
	if err != nil {
		return nil, err
	}
	vars := map[string]string{"IMAGE": rel.Config.Image, "VERSION": version.Name, "APP": app.Name, "ENV": env.Name, "PROJECT": project.Code, "NAMESPACE": t.Namespace}
	for k, v := range rel.Config.Variables {
		vars[k] = v
	}
	values, err := helmValues(cc.Expand(h.Values, vars), h.ImageKey, rel.Config.Image)
	if err != nil {
		return nil, detail(ErrReleaseInvalid, "helm values: %s", err.Error())
	}
	name := firstNonEmpty(strings.TrimSpace(h.ReleaseName), app.Name)
	req := &HelmRequest{ReleaseName: name, Values: values}
	if h.ChartPath != "" {
		if req.Archive, req.Source, err = repoChart(ctx, uc.d.Integration, app, version, h.ChartPath); err != nil {
			return nil, err
		}
		return req, nil
	}
	req.RepoID, req.Chart, req.Version = h.RepoID, h.Chart, h.ChartVersion
	return req, nil
}

// helmValues 解析 values YAML（空 = {}），按 imageKey 注入镜像。imageKey 支持两种写法：
//   - 单个路径（如 image）：写入完整引用 repo:tag@digest；
//   - 两个路径以逗号分隔（如 image.repository,image.tag）：拆成仓库路径与标签（含摘要）分别写入。
//
// 路径以点分隔，中间节点不存在时创建；节点不是映射时报错。
func helmValues(raw, imageKey, image string) (string, error) {
	values := map[string]any{}
	if strings.TrimSpace(raw) != "" {
		if err := yaml.Unmarshal([]byte(raw), &values); err != nil {
			return "", err
		}
		if values == nil {
			values = map[string]any{}
		}
	}
	if imageKey = strings.TrimSpace(imageKey); imageKey != "" && image != "" {
		keys := strings.Split(imageKey, ",")
		switch len(keys) {
		case 1:
			if err := setPath(values, strings.TrimSpace(keys[0]), image); err != nil {
				return "", err
			}
		case 2:
			repo, tag := splitImage(image)
			if err := setPath(values, strings.TrimSpace(keys[0]), repo); err != nil {
				return "", err
			}
			if err := setPath(values, strings.TrimSpace(keys[1]), tag); err != nil {
				return "", err
			}
		default:
			return "", fmt.Errorf("image_key must be one path or two comma-separated paths")
		}
	}
	out, err := yaml.Marshal(values)
	if err != nil {
		return "", err
	}
	return string(out), nil
}

// splitImage 把 repo[:tag][@digest] 拆成仓库路径与「标签[@摘要]」。
func splitImage(image string) (repo, tag string) {
	ref, digest, _ := strings.Cut(image, "@")
	slash := strings.LastIndex(ref, "/")
	if i := strings.LastIndex(ref, ":"); i > slash {
		repo, tag = ref[:i], ref[i+1:]
	} else {
		repo = ref
	}
	if digest != "" {
		tag += "@" + digest
	}
	return repo, tag
}

// setPath 在嵌套映射里按点路径赋值。
func setPath(m map[string]any, path, value string) error {
	parts := strings.Split(path, ".")
	cur := m
	for i, p := range parts {
		if p == "" {
			return fmt.Errorf("image_key %q has an empty segment", path)
		}
		if i == len(parts)-1 {
			cur[p] = value
			return nil
		}
		next, ok := cur[p]
		if !ok || next == nil {
			child := map[string]any{}
			cur[p] = child
			cur = child
			continue
		}
		child, ok := next.(map[string]any)
		if !ok {
			return fmt.Errorf("image_key %q: %q is not a mapping in values", path, strings.Join(parts[:i+1], "."))
		}
		cur = child
	}
	return nil
}

// renderManifests 读取仓库里的清单目录（版本对应的提交），展开变量后拼成多文档 YAML。
func (uc *PlatformUsecase) renderManifests(ctx context.Context, rel *Release, app *Application, t DeployTarget) (string, error) {
	version, err := uc.d.Versions.Get(ctx, rel.VersionID)
	if err != nil {
		return "", err
	}
	_, client, err := uc.d.Integration.Client(ctx, app.ScmSourceID)
	if err != nil {
		return "", err
	}
	ref := version.CommitSHA
	if ref == "" {
		ref = app.DefaultBranch
	}
	dir := rel.Config.Deploy.ManifestPath
	if app.Subdir != "" && !strings.HasPrefix(dir, app.Subdir+"/") {
		dir = app.Subdir + "/" + dir
	}
	files, err := client.ListDir(ctx, app.Repo, ref, dir)
	if err != nil {
		return "", detail(ErrReleaseInvalid, "cannot list manifest directory %s: %s", dir, Message(err))
	}
	env, err := uc.d.Envs.Get(ctx, rel.EnvID)
	if err != nil {
		return "", err
	}
	project, err := uc.d.Projects.Get(ctx, rel.ProjectID)
	if err != nil {
		return "", err
	}
	vars := map[string]string{"IMAGE": rel.Config.Image, "VERSION": version.Name, "APP": app.Name, "ENV": env.Name, "PROJECT": project.Code, "NAMESPACE": t.Namespace}
	for k, v := range rel.Config.Variables {
		vars[k] = v
	}
	var docs []string
	n := 0
	for _, f := range files {
		ext := strings.ToLower(path.Ext(f))
		if ext != ".yaml" && ext != ".yml" {
			continue
		}
		if n++; n > maxManifestFiles {
			return "", detail(ErrReleaseInvalid, "manifest directory has more than %d files", maxManifestFiles)
		}
		raw, err := client.GetFile(ctx, app.Repo, ref, dir+"/"+f)
		if err != nil {
			return "", detail(ErrReleaseInvalid, "cannot read %s: %s", f, Message(err))
		}
		if len(raw) > maxManifestBytes {
			return "", detail(ErrReleaseInvalid, "manifest %s exceeds %d bytes", f, maxManifestBytes)
		}
		docs = append(docs, strings.TrimSpace(cc.Expand(string(raw), vars)))
	}
	if len(docs) == 0 {
		return "", detail(ErrReleaseInvalid, "manifest directory %s has no yaml files", dir)
	}
	return strings.Join(docs, "\n---\n") + "\n", nil
}

// ---------------------------------------------------------------------------
// platform/observe：观察工作负载就绪（只对「更新镜像」方式；其它方式直接通过）
// ---------------------------------------------------------------------------

func (uc *PlatformUsecase) observe(ctx context.Context, run *Run, j *Job) (workq.Finisher, error) {
	if run.ReleaseID == "" {
		return uc.fail(j, cc.FailureConfig, "platform/observe 只能用于发布流水线"), nil
	}
	rel, err := uc.d.Releases.GetByID(ctx, run.ReleaseID)
	if err != nil {
		return nil, err
	}
	if rel.Config.Method == cc.DeployGitOps {
		return uc.observeGitOps(ctx, rel, j)
	}
	if rel.Config.Method != cc.DeploySetImage && rel.Config.Method != cc.DeployForm {
		return uc.done(j, map[string]string{"note": "非镜像更新 / 表单清单方式，跳过就绪观察"}), nil
	}
	timeout := cc.DefaultObserveS
	if v, err := strconv.Atoi(strings.TrimSpace(j.Spec.With["timeout"])); err == nil && v > 0 {
		timeout = int32(v) //nolint:gosec // 配置里的秒数
	}
	app, err := uc.d.Apps.Get(ctx, rel.AppID)
	if err != nil {
		return nil, err
	}
	ref := WorkloadRef{Kind: "Deployment"}
	if rel.Config.Deploy.Workload != nil && rel.Config.Method == cc.DeploySetImage {
		ref = *rel.Config.Deploy.Workload
	}
	if ref.Name == "" {
		ref.Name = app.Name
	}
	// 工作负载是 Argo Rollouts 的 Rollout：按灰度 / 蓝绿的进度观察（rollout.go）。
	if rr, ok := rolloutWorkload(rel.Config, app.Name); ok {
		return uc.observeRollout(ctx, rel, j, rr, timeout)
	}
	var pending []string
	for _, t := range rel.Config.Targets {
		if t.Kind == cc.TargetKindHost {
			continue
		}
		h, err := uc.d.Deployer.Health(ctx, rel.Actor, t.ClusterID, t.Namespace, ref)
		if err != nil {
			if errors.Is(err, ErrWorkloadNotFound) || Rejected(err) {
				return uc.fail(j, cc.FailureConfig, fmt.Sprintf("%s：%s", t.Namespace, Message(err))), nil
			}
			return nil, err
		}
		ready := h.Desired >= 0 && h.Ready >= h.Desired && h.Updated >= h.Desired && h.Available >= h.Desired
		if !ready {
			pending = append(pending, fmt.Sprintf("%s：就绪 %d/%d，已更新 %d，%s", t.Namespace, h.Ready, h.Desired, h.Updated, firstNonEmpty(h.Message, "等待中")))
		}
	}
	if len(pending) == 0 {
		return uc.done(j, map[string]string{"observed": strconv.Itoa(len(rel.Config.Targets))}), nil
	}
	start := j.CreateTime
	if j.StartTime != nil {
		start = *j.StartTime
	}
	if uc.d.Clock().Sub(start) > time.Duration(timeout)*time.Second {
		return uc.fail(j, cc.FailureUser, fmt.Sprintf("工作负载未在 %d 秒内就绪：%s", timeout, strings.Join(pending, "；"))), nil
	}
	return nil, uc.wait(ctx, j, "", map[string]string{"pending": truncateRunes(strings.Join(pending, "；"), 1024)}, pollHealth)
}

// ---------------------------------------------------------------------------
// platform/wait：等待若干秒
// ---------------------------------------------------------------------------

func (uc *PlatformUsecase) waitAction(ctx context.Context, j *Job) (workq.Finisher, error) {
	secs, err := strconv.Atoi(strings.TrimSpace(j.Spec.With["seconds"]))
	if err != nil || secs <= 0 || secs > 86400 {
		return uc.fail(j, cc.FailureConfig, "platform/wait 的 seconds 须为 1-86400"), nil
	}
	start := j.CreateTime
	if j.StartTime != nil {
		start = *j.StartTime
	}
	remaining := time.Duration(secs)*time.Second - uc.d.Clock().Sub(start)
	if remaining <= 0 {
		return uc.done(j, nil), nil
	}
	return nil, uc.wait(ctx, j, "", nil, remaining)
}
