package biz

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	notifyevents "github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/workq"
)

// ---------------------------------------------------------------------------
// 发布后自动回滚（P3）。两种触发：
//   - 失败：发布 / 应用配置落为失败，且部署作业已经写过至少一个目标（没碰过目标的失败、人工驳回 / 取消都不回滚）；
//   - 告警：发布成功后的观察窗内，该应用有新触发、仍在告警中的严重 / 致命告警（环境 auto_rollback = 2）。
// 触发后以原发布人的身份走既有的回滚路径（ReleaseUsecase.Create，Kind = 回滚）：档位、策略、审批、环境锁照常生效，
// 被拒绝就记下原因并通知，不重试。每次发布至多处理一次（cicd_release.auto_rollback_note 非空 = 已处理）。
// 入口：FinalizeTx 的钩子（成功 → 记观察窗；失败 → 事务提交后尽快尝试）+ 选主的后台循环兜底（进程崩溃、钩子丢失）。
// ---------------------------------------------------------------------------

const (
	// autoRollbackLookbackS 后台循环回看多久之内失败的发布（秒）：更早的不再自动回滚（人已经介入）。
	autoRollbackLookbackS = 600
	// autoRollbackBatch 一轮至多处理的失败发布数。
	autoRollbackBatch = 50
	// autoRollbackWatchBatch / autoRollbackWatchRound 告警观察窗：每批读多少条、一轮至多查多少条（多出的下一轮接着查）。
	autoRollbackWatchBatch = 100
	autoRollbackWatchRound = 500
	// autoRollbackNudgeDelay 钩子在事务内被调用，回滚要等事务提交后才能发起：延后这么久再试，没赶上由循环兜底。
	autoRollbackNudgeDelay = 2 * time.Second
	// autoRollbackAttemptTimeout 钩子触发的一次尝试的时限。
	autoRollbackAttemptTimeout = time.Minute
	// autoRollbackNoteMax 处理说明的长度上限（列宽 512）。
	autoRollbackNoteMax = 500
)

// 自动回滚的触发原因。
const (
	autoRollbackByFailure = "failure"
	autoRollbackByAlert   = "alert"
)

// AutoRollbackRepo 自动回滚的读写（cicd_release 的 watch_until / auto_rollback_* 列）。
type AutoRollbackRepo interface {
	// SetWatchTx 发布成功时记告警观察窗：watch_until = now() + windowS 秒。
	SetWatchTx(ctx context.Context, tx Tx, releaseID string, windowS int32) error
	// ExpireWatches 清掉已到期的观察窗，返回条数。
	ExpireWatches(ctx context.Context) (int, error)
	// Watching 仍在观察窗内的发布，按 ID 升序、从 afterID 之后取 limit 条（键集分页；afterID 为空 = 从头）。
	Watching(ctx context.Context, afterID string, limit int) ([]*Release, error)
	// ByRequest 按幂等键（发起人 + request_id）找发布；没有返回 (nil, nil)。
	ByRequest(ctx context.Context, actor, requestID string) (*Release, error)
	// FailedCandidates 最近 lookbackS 秒内失败、所在环境开启了自动回滚、尚未处理过的发布 / 应用配置（不含发布单内的）。
	FailedCandidates(ctx context.Context, lookbackS, limit int) ([]*Release, error)
	// MarkTx 记处理结果（幂等：只有第一次生效，返回是否由本次写入）：note 必填；rollbackID 非空时把两次发布互相关联。
	// 同时清掉观察窗。
	MarkTx(ctx context.Context, tx Tx, releaseID, rollbackID, note string) (fresh bool, err error)
}

// normalizeAutoRollback 环境的自动回滚设置：方式 0-2；观察窗 0 取缺省，否则 60..上限。
func normalizeAutoRollback(in *EnvironmentInput) error {
	if in.AutoRollback < cc.AutoRollbackOff || in.AutoRollback > cc.AutoRollbackAlert {
		return detail(ErrEnvInvalid, "auto_rollback must be 0, 1 or 2")
	}
	if in.AutoRollbackWindowS == 0 {
		in.AutoRollbackWindowS = cc.DefaultAutoRollbackWindowS
	}
	if in.AutoRollbackWindowS < 60 || in.AutoRollbackWindowS > cc.MaxAutoRollbackWindowS {
		return detail(ErrEnvInvalid, "auto_rollback_window_s must be 60-%d", cc.MaxAutoRollbackWindowS)
	}
	return nil
}

// ---------------------------------------------------------------------------
// 判定（纯函数）
// ---------------------------------------------------------------------------

// autoRollbackAction 判定结论。
type autoRollbackAction int

const (
	// autoRollbackIgnore 不属于自动回滚的范围：什么都不做、不留记录。
	autoRollbackIgnore autoRollbackAction = iota
	// autoRollbackSkip 本该回滚但条件不允许：记下原因，不再尝试。
	autoRollbackSkip
	// autoRollbackDo 发起回滚。
	autoRollbackDo
)

// autoRollbackFacts 判定用到的全部事实。
type autoRollbackFacts struct {
	// By 触发原因（autoRollbackBy*）。
	By string
	// 发布自身。
	Kind      int32
	Status    int32
	InTrain   bool
	IsAutoRB  bool // 本身就是一次自动回滚
	Processed bool // 已处理过（有说明或已被回滚）
	// Applied 部署作业已经写过至少一个目标（只对失败触发有意义）。
	Applied bool
	// HumanAborted 灰度是被人中止的：各目标已回到稳定版本，没有东西可回滚。
	HumanAborted bool
	// 环境与平台。
	Mode        int32
	FeatureOn   bool
	EnvLocked   bool
	Maintenance bool
	// HasTarget 之前有成功的发布可以回滚到；Superseded 这次发布之后环境里已经有更新的成功发布。
	HasTarget  bool
	Superseded bool
}

// decideAutoRollback 给定事实得出结论与（跳过时的）原因。
func decideAutoRollback(f autoRollbackFacts) (autoRollbackAction, string) {
	// 范围之外：回滚不再回滚、发布单自己管回滚、已处理过、功能或环境未开启、状态与触发原因对不上。
	switch {
	case f.Kind != cc.ReleaseDeploy && f.Kind != cc.ReleaseConfig, f.IsAutoRB, f.InTrain, f.Processed, !f.FeatureOn:
		return autoRollbackIgnore, ""
	case f.By == autoRollbackByFailure && (f.Mode < cc.AutoRollbackFailure || f.Status != cc.ReleaseFailed):
		return autoRollbackIgnore, ""
	case f.By == autoRollbackByAlert && (f.Mode < cc.AutoRollbackAlert || f.Status != cc.ReleaseSucceeded):
		return autoRollbackIgnore, ""
	case f.By != autoRollbackByFailure && f.By != autoRollbackByAlert:
		return autoRollbackIgnore, ""
	}
	switch {
	case f.By == autoRollbackByFailure && f.HumanAborted:
		return autoRollbackSkip, "灰度已由人工中止，稳定版本仍在服务"
	case f.By == autoRollbackByFailure && !f.Applied:
		return autoRollbackSkip, "发布在写入任何部署目标之前就失败了，环境未被改动"
	case f.Superseded:
		return autoRollbackSkip, "这次发布之后环境里已有更新的成功发布"
	case !f.HasTarget:
		return autoRollbackSkip, "此前没有成功的发布可以回滚到"
	case f.Maintenance:
		return autoRollbackSkip, "平台处于维护模式"
	case f.EnvLocked:
		return autoRollbackSkip, "环境已锁定"
	}
	return autoRollbackDo, ""
}

// deployApplied 由发布运行的作业判断部署是否已经写过目标：部署作业成功；或它的进度输出表明已写过 / 正在写某个目标
// （targets_applied / targets_done / target_index > 0、已提交主机作业、停在等 Helm 或主机作业的结果上）。
// 只开了变更单而没有别的进展不算：变更单可能被驳回，环境没有被改动。
func deployApplied(jobs []*Job) bool {
	for _, j := range jobs {
		if _, name, _, ok := cc.ParseUses(j.Spec.Uses); !ok || name != cc.PlatformDeployTarget {
			continue
		}
		if j.Status == cc.JobSucceeded {
			return true
		}
		for _, k := range []string{"targets_applied", "targets_done", "target_index"} {
			if n, _ := strconv.Atoi(j.Outputs[k]); n > 0 {
				return true
			}
		}
		if j.Outputs["execution_ids"] != "" || strings.HasPrefix(j.ExternalRef, helmExternalRef) || strings.HasPrefix(j.ExternalRef, jobExternalRef) {
			return true
		}
	}
	return false
}

// failWith 同 fail，但把作业的进度输出一并落账（部署作业中途失败时保住 targets_applied）。
func (uc *PlatformUsecase) failWith(j *Job, class, msg string, outputs map[string]string) workq.Finisher {
	return func(ctx context.Context) error { return uc.finish(ctx, j, cc.JobFailed, class, msg, outputs) }
}

// rollbackTarget 从成功发布的历史（新在前）里找回滚目标：rel 之前最近一次成功的发布。rel 之后还有成功的发布时
// superseded 为真（环境已经往前走了，不该再回滚 rel）。
func rollbackTarget(history []*Release, rel *Release) (target *Release, superseded bool) {
	for _, h := range history {
		if h.ID == rel.ID {
			continue
		}
		if rel.FinishTime != nil && h.FinishTime != nil && h.FinishTime.After(*rel.FinishTime) {
			return nil, true
		}
		return h, false
	}
	return nil, false
}

// alertRefOf 发布在监控侧的归属线索。clusterNames 集群 ID → 名称（查不到的留空：此时带集群名标签的告警对不上，
// 宁可漏触发也不误回滚）。
func alertRefOf(rel *Release, clusterNames map[string]string) AlertAppRef {
	ref := AlertAppRef{App: rel.AppName, Env: rel.EnvName}
	for _, t := range rel.Config.Targets {
		if t.Kind == cc.TargetKindHost || t.Namespace == "" {
			continue
		}
		ref.Targets = append(ref.Targets, AlertTargetRef{ClusterID: t.ClusterID, ClusterName: clusterNames[t.ClusterID], Namespace: t.Namespace})
	}
	names := []string{rel.AppName}
	if w := rel.Config.Deploy.Workload; w != nil {
		names = append(names, w.Name)
	}
	if h := rel.Config.Deploy.Helm; h != nil {
		names = append(names, strings.TrimSpace(h.ReleaseName))
	}
	for _, n := range names {
		if n != "" && !containsStr(ref.Workloads, n) {
			ref.Workloads = append(ref.Workloads, n)
		}
	}
	return ref
}

// ---------------------------------------------------------------------------
// 用例
// ---------------------------------------------------------------------------

// AutoRollbackDeps 自动回滚用例的依赖。
type AutoRollbackDeps struct {
	Txs         TxManager
	Repo        AutoRollbackRepo
	Releases    *ReleaseUsecase
	ReleaseRepo ReleaseRepo
	Rollouts    RolloutRepo
	Runs        RunRepo
	Apps        ApplicationRepo
	Envs        EnvironmentRepo
	Settings    SettingRepo
	// Alerts 告警查询（monitor 域）；nil = 告警触发不可用（只记一次日志）。
	Alerts   AlertProbe
	Notifier Notifier
	Site     SiteURL
	Log      *slog.Logger
}

// AutoRollbackUsecase 发布后自动回滚。
type AutoRollbackUsecase struct {
	d       AutoRollbackDeps
	noProbe sync.Once
	// inflight 本进程内正在处理的发布：钩子与后台循环不同时处理同一条（跨进程靠幂等键与 MarkTx 的先写者生效）。
	inflight sync.Map
	// watchCursor 告警观察窗扫描的游标（上一轮查到的最后一条发布 ID；只有选主后的循环单线程读写）。
	watchCursor string
}

// NewAutoRollbackUsecase new an AutoRollbackUsecase，并把自己登记为发布收尾的钩子（ReleaseUsecase 不能反过来依赖本用例：
// 本用例要调 ReleaseUsecase.Create，写成构造依赖会成环）。
func NewAutoRollbackUsecase(d AutoRollbackDeps) *AutoRollbackUsecase {
	if d.Log == nil {
		d.Log = slog.Default()
	}
	uc := &AutoRollbackUsecase{d: d}
	d.Releases.auto = uc
	return uc
}

// afterFinalizeTx 发布刚在事务 tx 内落为终态：成功且环境要求观察告警 → 同事务记观察窗；失败 → 事务提交后尽快尝试回滚。
// 未装配自动回滚（测试）时什么都不做。读环境 / 设置失败只记日志：不能因为自动回滚的前置读取让发布收尾失败，
// 失败的发布仍会被后台循环捡到。
func (uc *ReleaseUsecase) afterFinalizeTx(ctx context.Context, tx Tx, rel *Release) error {
	if rel.Status == cc.ReleaseCancelled {
		// 经运行取消（RunUsecase.Cancel → 结算 → 这里）的发布没有走 ReleaseUsecase.Cancel：进行到一半的灰度在此中止。
		uc.abortRolloutAfterCancel(rel)
		return nil
	}
	a := uc.auto
	if a == nil || (rel.Kind != cc.ReleaseDeploy && rel.Kind != cc.ReleaseConfig) || rel.TrainID != "" || rel.AutoRollbackOf != "" {
		return nil
	}
	if rel.Status != cc.ReleaseSucceeded && rel.Status != cc.ReleaseFailed {
		return nil
	}
	env, err := uc.d.Envs.Get(ctx, rel.EnvID)
	if err != nil {
		a.d.Log.WarnContext(ctx, "cicd: auto rollback hook could not read the environment", "release_id", rel.ID, "error", err)
		return nil
	}
	switch {
	case rel.Status == cc.ReleaseFailed && env.AutoRollback >= cc.AutoRollbackFailure:
		a.nudge(rel.ID)
	case rel.Status == cc.ReleaseSucceeded && env.AutoRollback >= cc.AutoRollbackAlert:
		if s, err := a.d.Settings.Get(ctx); err != nil || !s.FeatureEnabled(cc.FeatureAutoRollback) {
			return nil
		}
		return a.d.Repo.SetWatchTx(ctx, tx, rel.ID, env.AutoRollbackWindowS)
	}
	return nil
}

// nudge 稍后（等收尾事务提交）对一次失败的发布尝试自动回滚。尽力而为：没赶上提交、进程退出都由后台循环兜底。
func (uc *AutoRollbackUsecase) nudge(releaseID string) {
	time.AfterFunc(autoRollbackNudgeDelay, func() {
		ctx, cancel := context.WithTimeout(context.Background(), autoRollbackAttemptTimeout)
		defer cancel()
		rel, err := uc.d.ReleaseRepo.Get(ctx, releaseID)
		if err == nil {
			_, err = uc.handle(ctx, rel, autoRollbackByFailure, "")
		}
		if err != nil {
			uc.d.Log.WarnContext(ctx, "cicd: auto rollback attempt failed, the background loop will retry", "release_id", releaseID, "error", err)
		}
	})
}

// Run 后台循环的一轮（选主后单实例执行）：清到期的观察窗 → 处理最近失败的发布 → 查观察窗内的告警。返回本轮处理的发布数。
// 单条失败只记日志，下一轮再试（失败触发有回看时限，告警触发有观察窗，都不会无限重试）。
func (uc *AutoRollbackUsecase) Run(ctx context.Context) (int, error) {
	if _, err := uc.d.Repo.ExpireWatches(ctx); err != nil {
		return 0, err
	}
	settings, err := uc.d.Settings.Get(ctx)
	if err != nil {
		return 0, err
	}
	if !settings.FeatureEnabled(cc.FeatureAutoRollback) {
		return 0, nil
	}
	n := 0
	failed, err := uc.d.Repo.FailedCandidates(ctx, autoRollbackLookbackS, autoRollbackBatch)
	if err != nil {
		return 0, err
	}
	for _, rel := range failed {
		n += uc.try(ctx, rel, autoRollbackByFailure, "")
	}
	if uc.d.Alerts == nil {
		uc.noProbe.Do(func() {
			uc.d.Log.WarnContext(ctx, "cicd: alert probe is not available, alert-triggered auto rollback is disabled")
		})
		return n, nil
	}
	// 键集分页走完整个观察集合：一轮至多 autoRollbackWatchRound 条，没走完的下一轮从游标接着走，走到头回到开头——
	// 观察中的发布再多，每一条也都轮得到（不会被排在前面的长观察窗饿死）。
	for seen := 0; seen < autoRollbackWatchRound; {
		batch, err := uc.d.Repo.Watching(ctx, uc.watchCursor, autoRollbackWatchBatch)
		if err != nil {
			return n, err
		}
		seen += len(batch)
		n += uc.probeWatching(ctx, batch)
		if len(batch) < autoRollbackWatchBatch {
			uc.watchCursor = ""
			break
		}
		uc.watchCursor = batch[len(batch)-1].ID
	}
	return n, nil
}

// probeWatching 对一批观察窗内的发布查告警，有新触发的就发起自动回滚；返回留下处理记录的条数。
func (uc *AutoRollbackUsecase) probeWatching(ctx context.Context, watching []*Release) int {
	if len(watching) == 0 {
		return 0
	}
	uc.d.Releases.Fill(ctx, watching)
	var clusterIDs []string
	for _, rel := range watching {
		for _, t := range rel.Config.Targets {
			if t.ClusterID != "" && !containsStr(clusterIDs, t.ClusterID) {
				clusterIDs = append(clusterIDs, t.ClusterID)
			}
		}
	}
	var clusterNames map[string]string
	if len(clusterIDs) > 0 {
		names, err := uc.d.Releases.d.Deployer.ClusterNames(ctx, clusterIDs)
		if err != nil {
			uc.d.Log.WarnContext(ctx, "cicd: resolve cluster names for auto rollback failed, matching alerts by cluster id only", "error", err)
		}
		clusterNames = names
	}
	n := 0
	for _, rel := range watching {
		if rel.FinishTime == nil {
			continue
		}
		count, top, err := uc.d.Alerts.FiringSince(ctx, alertRefOf(rel, clusterNames), *rel.FinishTime)
		if err != nil {
			uc.d.Log.WarnContext(ctx, "cicd: probe alerts for auto rollback failed", "release_id", rel.ID, "error", err)
			continue
		}
		if count == 0 {
			continue
		}
		reason := fmt.Sprintf("发布后新触发告警「%s」", top)
		if count > 1 {
			reason = fmt.Sprintf("发布后新触发告警「%s」等 %d 条", top, count)
		}
		n += uc.try(ctx, rel, autoRollbackByAlert, reason)
	}
	return n
}

// try 循环里处理一条：返回 1 = 已处理并留了记录（不会再被选中）；失败或不在范围内返回 0（循环按是否有进展决定要不要立刻再跑一轮）。
func (uc *AutoRollbackUsecase) try(ctx context.Context, rel *Release, by, reason string) int {
	settled, err := uc.handle(ctx, rel, by, reason)
	if err != nil {
		uc.d.Log.WarnContext(ctx, "cicd: auto rollback failed", "release_id", rel.ID, "error", err)
	}
	if settled {
		return 1
	}
	return 0
}

// handle 对一次发布判定并执行自动回滚。幂等：回滚发布以原发布 ID 为幂等键，处理结果只记一次、只通知一次；
// 可以被钩子与后台循环并发调用。settled = 已留下处理记录；返回 error 表示暂时性失败（调用方稍后重试）。
func (uc *AutoRollbackUsecase) handle(ctx context.Context, rel *Release, by, reason string) (settled bool, err error) {
	if _, busy := uc.inflight.LoadOrStore(rel.ID, struct{}{}); busy {
		return false, nil
	}
	defer uc.inflight.Delete(rel.ID)
	env, err := uc.d.Envs.Get(ctx, rel.EnvID)
	if err != nil {
		return false, err
	}
	settings, err := uc.d.Settings.Get(ctx)
	if err != nil {
		return false, err
	}
	facts := autoRollbackFacts{
		By: by, Kind: rel.Kind, Status: rel.Status, InTrain: rel.TrainID != "", IsAutoRB: rel.AutoRollbackOf != "",
		Processed: rel.AutoRollbackNote != "" || rel.RolledBackBy != "",
		Mode:      env.AutoRollback, FeatureOn: settings.FeatureEnabled(cc.FeatureAutoRollback), EnvLocked: env.Locked(), Maintenance: settings.Maintenance,
	}
	if by == autoRollbackByFailure && rel.RunID != "" {
		jobs, err := uc.d.Runs.Jobs(ctx, rel.RunID)
		if err != nil {
			return false, err
		}
		facts.Applied = deployApplied(jobs)
		snap, err := uc.d.Rollouts.Rollout(ctx, rel.ID)
		if err != nil {
			return false, err
		}
		facts.HumanAborted = snap != nil && snap.LastAction != nil && snap.LastAction.Action == cc.RolloutActionAbort
	}
	history, err := uc.d.ReleaseRepo.History(ctx, rel.AppID, rel.EnvID, 5)
	if err != nil {
		return false, err
	}
	target, superseded := rollbackTarget(history, rel)
	facts.HasTarget, facts.Superseded = target != nil, superseded

	action, why := decideAutoRollback(facts)
	switch action {
	case autoRollbackIgnore:
		return false, nil
	case autoRollbackSkip:
		return true, uc.settle(ctx, rel, nil, "未自动回滚："+why, reason, false)
	}
	if by == autoRollbackByFailure {
		reason = "发布失败：" + firstNonEmpty(rel.Error, "发布运行失败")
	}
	// 以原发布人的身份、沿用原触发来源走人工回滚的同一条路径：档位、接口权限、策略（含回滚是否免审批）、环境锁照常判定。
	// 并发的另一次处理（别的实例的钩子 / 后台循环）可能已经用同一个幂等键建好了回滚：此时再建会撞上「已有进行中的
	// 发布」而被拒绝——那不是拒绝，是回滚已经发起。所以发起前、被拒绝后各按幂等键找一次，找到就当作本次建的来关联。
	rid := requestID("autorb", rel.ID, "")
	rb, err := uc.existingRollback(ctx, rel.Actor, rid)
	if err != nil {
		return false, err
	}
	if rb == nil {
		rb, err = uc.d.Releases.Create(ctx, ReleaseRequest{
			AppID: rel.AppID, EnvID: rel.EnvID, Kind: cc.ReleaseRollback, ReleaseID: target.ID, Trigger: rel.Trigger, Actor: rel.Actor, RequestID: rid,
		})
	}
	if err != nil && Rejected(err) {
		won, e := uc.existingRollback(ctx, rel.Actor, rid)
		if e != nil {
			return false, e
		}
		if won != nil {
			rb, err = won, nil
		}
	}
	if err != nil {
		if !Rejected(err) {
			return false, err
		}
		// 被业务规则拒绝（发布人已无权限、策略拦截、环境被锁、已有进行中的发布、审批不可用）：不重试，记原因并通知。
		return true, uc.settle(ctx, rel, nil, "自动回滚被拒绝："+Message(err), reason, true)
	}
	note := fmt.Sprintf("已自动回滚到版本 %s", rb.VersionName)
	if rb.Status == cc.ReleasePendingApproval {
		note += "（待审批）"
	}
	return true, uc.settle(ctx, rel, rb, note, reason, true)
}

// existingRollback 按幂等键找已经建好的回滚发布（补上显示名）；没有返回 nil。
func (uc *AutoRollbackUsecase) existingRollback(ctx context.Context, actor, requestID string) (*Release, error) {
	rb, err := uc.d.Repo.ByRequest(ctx, actor, requestID)
	if err != nil || rb == nil {
		return nil, err
	}
	uc.d.Releases.Fill(ctx, []*Release{rb})
	return rb, nil
}

// settle 记处理结果并（需要时）通知原发布人与应用负责人；只有第一次记录时才通知。
func (uc *AutoRollbackUsecase) settle(ctx context.Context, rel, rollback *Release, note, reason string, notify bool) error {
	note = truncateRunes(note, autoRollbackNoteMax)
	rollbackID := ""
	if rollback != nil {
		rollbackID = rollback.ID
	}
	var app *Application
	if notify && uc.d.Notifier != nil {
		uc.d.Releases.Fill(ctx, []*Release{rel})
		if a, err := uc.d.Apps.Get(ctx, rel.AppID); err == nil {
			app = a
		}
	}
	return uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
		fresh, err := uc.d.Repo.MarkTx(ctx, tx, rel.ID, rollbackID, note)
		if err != nil || !fresh || !notify || uc.d.Notifier == nil {
			return err
		}
		site := strings.TrimRight(string(uc.d.Site), "/")
		payload := notifyevents.CicdAutoRollback{
			ReleaseID: rel.ID, AppName: rel.AppName, EnvName: rel.EnvName, VersionName: rel.VersionName, ActorName: rel.ActorName,
			Reason: truncateRunes(reason, 300), Started: rollback != nil, Result: note, URL: site + "/cicd/release/" + rel.ID,
		}
		title := fmt.Sprintf("自动回滚被拒绝：%s → %s（%s）", rel.AppName, rel.EnvName, rel.VersionName)
		owner := ""
		if app != nil {
			owner = app.Owner
		}
		if rollback != nil {
			payload.RollbackReleaseID, payload.RollbackVersionName = rollback.ID, rollback.VersionName
			payload.RollbackStatusText, payload.RollbackURL = releaseStatusText(rollback.Status), site+"/cicd/release/"+rollback.ID
			title = fmt.Sprintf("已自动回滚：%s → %s（%s → %s）", rel.AppName, rel.EnvName, rel.VersionName, rollback.VersionName)
		}
		return uc.d.Notifier.NotifyTx(ctx, tx, Notice{
			Severity: 2, Title: truncateBytes(truncateRunes(title, 80), noticeTitleMaxBytes), Payload: payload,
			DedupKey: "cicd:autorb:" + strings.ReplaceAll(rel.ID, "-", ""), Recipients: dedupe(rel.Actor, owner),
		})
	})
}
