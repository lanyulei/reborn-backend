package biz

import (
	"context"
	"fmt"
	"slices"

	"github.com/lanyulei/reborn/backend/kit/auditevent"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
	"github.com/lanyulei/reborn/backend/kit/workq"
)

const (
	// loopBatch 落账 / 派发 / 过期每轮至多处理的行数：处理满一批循环立即续跑，积压不会卡在前 N 条。
	loopBatch = 50
	// loopMaxFailures 一轮里连续失败这么多行即收手（系统性故障）。
	loopMaxFailures = 5
)

// SettleUsecase 运行落账：把引擎标为结束的运行反映到栈状态与计划上（队列 = 已结束且 settle_time 为空的运行）。
//
// 多实例：领取时对运行所属的栈行加排它锁并跳过被锁的栈，同一个运行同一时刻只有一个实例在落账；settle_time 的
// 条件更新保证第二次落账是空操作。失败的行本轮不再碰、下一轮重试，不挡住后面的行。
type SettleUsecase struct {
	k *Kernel
}

// NewSettleUsecase new a SettleUsecase.
func NewSettleUsecase(k *Kernel) *SettleUsecase { return &SettleUsecase{k: k} }

// settleJob 一次落账：运行与同一事务里读到的全局控制。
type settleJob struct {
	run *Run
	ctl *Control
	// syncs 本轮落账后要请求同步的资源管理采集源（执行成功的栈所用云账号关联的）；事务提交之后才发出。
	syncs *[]string
}

// drain 用 kit/workq.Drain 逐行事务处理一个队列的通用装配：claim 在事务里领取一行（已对其栈行加锁），process
// 在同一事务里处理。失败的行记日志、本轮排除、下一轮重试。
func drain[T any](ctx context.Context, k *Kernel, name string,
	claim func(ctx context.Context, tx txrun.Tx, exclude []string) (*T, error),
	id func(*T) string,
	process func(ctx context.Context, tx txrun.Tx, row *T) error,
) (int, error) {
	return workq.Drain(ctx, k.Txs.WithinTx,
		workq.DrainOptions{Name: name, Batch: loopBatch, MaxConsecutiveFailures: loopMaxFailures},
		workq.RowHandler[T, txrun.Tx]{
			Claim: claim,
			ID:    id,
			Process: func(ctx context.Context, tx txrun.Tx, row *T) error {
				return process(txrun.NewContext(ctx, tx), tx, row)
			},
			Fail: func(ctx context.Context, row *T, cause error) error {
				if IsStackLocked(cause) {
					// 要锁的另一个栈此刻被别的事务占着（拆分 / 合并的推进）：不是故障，整行回滚、下一轮重试。
					k.Log.InfoContext(ctx, name+": another stack is locked, will retry next round", "id", id(row))
					return nil
				}
				k.Log.ErrorContext(ctx, name+": row failed, will retry next round", "id", id(row), "error", cause)
				return nil
			},
		})
}

// Run 落账一批已结束的运行，返回落账的条数。
func (uc *SettleUsecase) Run(ctx context.Context) (int, error) {
	var syncs []string
	n, err := uc.drainRuns(ctx, &syncs)
	uc.requestSyncs(ctx, syncs)
	return n, err
}

// requestSyncs 执行成功之后请求对应的资源管理采集源同步一次，让新建的资源尽快出现在资源管理里。在落账事务提交
// 之后做（不在持有栈行锁时去写别的域的表）；失败只记日志——采集源本来也会按周期同步。
func (uc *SettleUsecase) requestSyncs(ctx context.Context, sources []string) {
	if uc.k.Inventory == nil {
		return
	}
	slices.Sort(sources)
	for _, id := range slices.Compact(sources) {
		if err := uc.k.Inventory.RequestSync(ctx, id); err != nil {
			uc.k.Log.WarnContext(ctx, "provision-settle: request resource collection sync failed", "source", id, "error", err)
		}
	}
}

func (uc *SettleUsecase) drainRuns(ctx context.Context, syncs *[]string) (int, error) {
	return drain(ctx, uc.k, "provision-settle",
		func(ctx context.Context, tx txrun.Tx, exclude []string) (*settleJob, error) {
			// 加锁顺序：控制行（共享）→ 栈行（ClaimUnsettled 里）。
			ctl, err := uc.k.Controls.Share(ctx, tx)
			if err != nil {
				return nil, err
			}
			run, err := uc.k.Runs.ClaimUnsettled(ctx, tx, exclude)
			if err != nil || run == nil {
				return nil, err
			}
			return &settleJob{run: run, ctl: ctl, syncs: syncs}, nil
		},
		func(j *settleJob) string { return j.run.ID },
		uc.settleOne)
}

// settleOne 在一个事务里落账一次运行：按落账表（settle）改栈状态与计划，整理状态版本，写 settle_time 并让出
// 栈的「在途运行」位（仅当它正是本次运行）。
func (uc *SettleUsecase) settleOne(ctx context.Context, tx txrun.Tx, j *settleJob) error {
	run, ctl := j.run, j.ctl
	marked, err := uc.k.Runs.MarkSettled(ctx, tx, run.ID)
	if err != nil || !marked {
		// 已经落过账：空操作。
		return err
	}
	if !pc.RunNeedsStack(run.Kind) {
		return uc.settleValidation(ctx, tx, run)
	}
	s, err := uc.k.Stacks.Lock(ctx, tx, run.StackID)
	if kerrIs(err, ErrNotFound) {
		// 栈已删除（有在途运行的栈删不掉，正常不会发生）：只记落账。
		uc.k.Log.WarnContext(ctx, "provision-settle: stack of a finished run no longer exists", "run", run.ID, "stack", run.StackID)
		return nil
	}
	if err != nil {
		return err
	}
	facts := settleFacts{
		Kind: run.Kind, Status: run.Status, Outcome: run.Outcome, Applied: run.Applied, RunEpoch: run.RecoveryEpoch,
		StackStatus: s.Status, StateSerial: s.StateSerial, Epoch: ctl.RecoveryEpoch,
		StateAtRisk: run.Result != nil && run.Result.StateAtRisk,
	}
	var applied *Plan
	if run.Kind == pc.RunApply {
		if applied, err = uc.k.Plans.Get(ctx, run.PlanID); err != nil {
			return fmt.Errorf("load plan of apply run %s: %w", run.ID, err)
		}
		facts.PlanDestroy = applied.Destroy
	}
	res := settle(facts)

	var (
		patch   StackPatch
		created *Plan
	)
	if s.ActiveRunID == run.ID {
		patch.ActiveRun = ptr("")
	}
	if res.StackStatus != "" {
		patch.Status = &res.StackStatus
	}
	patch.CheckedNow = res.Checked
	if res.AdoptEpoch && s.RecoveryEpoch != ctl.RecoveryEpoch {
		patch.RecoveryEpoch = &ctl.RecoveryEpoch
	}
	switch {
	case res.SetUnknownRun:
		patch.UnknownRun = &run.ID
	case res.ClearUnknownRun && s.UnknownRunID != "":
		patch.UnknownRun = ptr("")
	}

	switch res.Plan {
	case planCreate:
		plan, err := uc.createPlan(ctx, tx, ctl, s, run)
		if err != nil {
			return err
		}
		created = plan
		if plan.Status == pc.PlanPending {
			patch.ActivePlan = &plan.ID
			if run.Trigger != pc.TriggerTransfer {
				// 通知有审批权的人（不含申请人）：与建计划同一事务。迁移引出的计划由迁移流程自己裁决
				// （只动状态的自动批准，否则迁移失败、计划作废），不找人审批。
				to, err := uc.k.reviewers(ctx, s, planApprovePerms, plan.Creator)
				if err != nil {
					return err
				}
				if err := uc.k.notify(ctx, tx, planPendingNotice(uc.k.Site, s, plan, to)); err != nil {
					return err
				}
			}
		}
	case planNoChanges:
		if created, err = uc.insertPlan(ctx, tx, s, run, &pc.ChangeSet{Resources: []pc.ResourceChange{}}, pc.PlanNoChanges, GuardResult{}, "", ""); err != nil {
			return err
		}
	}

	if applied != nil {
		ok, err := uc.k.Plans.Transition(ctx, tx, applied.ID, []string{pc.PlanApplying}, PlanPatch{Status: res.ApplyPlanStatus, VoidReason: res.VoidReason})
		if err != nil {
			return err
		}
		if !ok {
			uc.k.Log.WarnContext(ctx, "provision-settle: plan of an apply run was not in applying", "run", run.ID, "plan", applied.ID, "status", applied.Status)
		}
		if res.ClearActivePlan && s.ActivePlanID == applied.ID {
			patch.ActivePlan = ptr("")
		}
		if res.AdoptRevision {
			patch.CurrentRevision = &applied.RevisionID
		}
	}
	if run.Kind == pc.RunApply && run.Applied && uc.k.Inventory != nil {
		// 这次执行改动过云上的资源（无论最后是否成功）：记下要同步的采集源。
		acct, err := uc.k.Accounts.Get(ctx, s.AccountID)
		if err != nil && !kerrIs(err, ErrNotFound) {
			return err
		}
		if acct != nil && acct.CmdbSourceID != "" && j.syncs != nil {
			*j.syncs = append(*j.syncs, acct.CmdbSourceID)
		}
	}
	if uc.k.inventoryFallback() && ((run.Kind == pc.RunApply && run.Applied) || (run.Kind == pc.RunSync && run.Status == pc.RunSucceeded)) {
		// 状态里的资源清单可能变了：没有关联云采集源的云账号，稍后由登记兜底循环把清单写进资源管理。
		if err := uc.k.Inventories.MarkDirty(ctx, tx, s.AccountID); err != nil {
			return err
		}
	}
	if res.FinalizeStates {
		if err := uc.k.States.FinalizeRun(ctx, tx, s.ID, run.ID, s.StateSerial); err != nil {
			return err
		}
	}
	// 通知与落账同一事务：计划作废、运行失败、栈需要核对 / 出现漂移（设计 7.3、7.4）。
	if err := uc.k.notifyAll(ctx, tx, settleNotices(uc.k.Site, s, run, res, applied)); err != nil {
		return err
	}
	// 漂移项与处理申请随这次运行的结果更新；之后再看栈上是否还有必须由人处理的确认项——有就不放回「已同步」。
	adopted, err := uc.k.settleDrift(ctx, tx, s, settleDriftInput{
		Run: run, Created: created, Applied: applied, ApplyPlanStatus: res.ApplyPlanStatus, VoidReason: res.VoidReason,
	})
	if err != nil {
		return err
	}
	if adopted != "" {
		// 采纳写回了变量：新修订就是状态此刻对应的声明。
		patch.CurrentRevision = &adopted
	}
	held, err := uc.k.holdDrifted(ctx, s, res.StackStatus)
	if err != nil {
		return err
	}
	patch.Status = nil
	if held != "" {
		patch.Status = &held
	}
	patch.DetachedNow = res.Detached
	if err := uc.k.patchStack(ctx, tx, s, patch, map[string]any{
		"run_id": run.ID, "kind": run.Kind, "run_status": run.Status, "outcome": run.Outcome, "source": "system",
	}); err != nil {
		return err
	}
	// 栈的状态已写回、内存里的 s 已同步（在途运行位与当前计划位已让出）：之后的收尾都在这之后做。
	if res.Detached {
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objStack, ObjectID: s.ID, ObjectName: s.Name, Action: actDetach,
			Summary: "迁出平台：状态已清空，资源留在云上由平台之外接管",
			Detail:  map[string]any{"run_id": run.ID, "resources": run.ResourceCount()},
		})
	}
	if s.TransferID != "" {
		// 拆分 / 合并进行中：随这次运行的落账推进（导入 / 移出的计划自动批准、确认、收尾或失败）。
		return uc.k.advanceTransfer(ctx, tx, ctl, s, run, res, created, applied)
	}
	if applied != nil && res.ApplyPlanStatus == pc.PlanApplied && len(applied.StateOps) > 0 {
		// 导入 / 移出执行成功：紧接着自动做一次确认计划（迁移引出的由迁移流程自己推进，上面已返回）。声明必须与
		// 状态一致——确认计划照常生成计划走审批，有变更时审批人看到的就是「导入之后声明与实际不一致」的那些资源。
		// 发起人继承被执行的那份计划的申请人：「申请人不能批准自己的计划」对确认计划同样成立。
		return uc.submitFollowUp(ctx, tx, ctl, s, applied.RevisionID, pc.TriggerConfirm, applied.Creator)
	}
	return nil
}

// submitFollowUp 落账之后在同一事务里接着提交一次计划类运行（栈的在途运行位刚让出）。creator 是这次运行算在谁
// 名下（空 = 系统发起）。提交不了（业务上的拒绝：栈有未采纳状态、云账号此刻执行不了生产栈、栈被置为漂移……）
// 不算落账失败：落账必须能提交，否则这条运行永远落不了账、栈一直占着在途运行位。原因记日志与变更记录，
// 由人之后手动发起计划。只有故障才返回错误（整个落账回滚、下一轮重试）。
func (uc *SettleUsecase) submitFollowUp(ctx context.Context, tx txrun.Tx, ctl *Control, s *Stack, revisionID, trigger, creator string) error {
	runID, err := idgen.NewID()
	if err != nil {
		return err
	}
	_, err = uc.k.submitRun(ctx, tx, ctl, s, runSpec{ID: runID, Kind: pc.RunPlan, RevisionID: revisionID, Trigger: trigger, Creator: creator})
	if !isBusinessError(err) {
		return err
	}
	reason := kerrReason(err)
	uc.k.Log.WarnContext(ctx, "provision-settle: follow-up plan run was not submitted", "stack", s.ID, "trigger", trigger, "reason", reason)
	return uc.k.record(ctx, tx, auditevent.Entry{
		ObjectType: objStack, ObjectID: s.ID, ObjectName: s.Name, Action: actSubmit,
		Summary: "后续的确认计划没有提交，请手动发起一次计划",
		Detail:  map[string]any{"kind": pc.RunPlan, "trigger": trigger, "revision_id": revisionID, "error": reason, "source": "system"},
	})
}

// settleValidation 模板校验运行落账：把结果写回模板版本（通过 / 不通过与诊断）并留痕。不属于栈：不碰栈、计划与状态。
// 版本已被删除，或这条运行已被后发起的校验取代（版本上记的是别的运行）时结果丢弃，只记落账。
func (uc *SettleUsecase) settleValidation(ctx context.Context, tx txrun.Tx, run *Run) error {
	status, report := ValidatePassed, run.Diagnostics()
	if run.Status != pc.RunSucceeded {
		// 失败（配置有错、执行器起不来）、被撤销、节点失联：都算不通过，没有诊断时补一条说明。
		status = ValidateFailed
		if len(report) == 0 {
			text := run.Error
			if text == "" {
				text = "the validation run ended as " + run.Status
			}
			report = []pc.Diagnostic{{Severity: "error", Summary: "校验没有完成", Detail: workq.Truncate(text, pc.MaxErrorLen)}}
		}
	}
	if err := uc.k.Versions.FinishValidation(ctx, tx, run.TemplateVersionID, run.ID, status, report); err != nil {
		if kerrIs(err, ErrNotFound) {
			return nil
		}
		return err
	}
	v, err := uc.k.Versions.Get(ctx, run.TemplateVersionID)
	if err != nil {
		return err
	}
	errs, warns := 0, 0
	for _, d := range report {
		if d.Severity == "error" {
			errs++
		} else {
			warns++
		}
	}
	return uc.k.record(ctx, tx, auditevent.Entry{
		ObjectType: objTemplate, ObjectID: v.TemplateID, ObjectName: v.Label, Action: actValidate,
		Summary: "模板版本 " + v.Label + " 校验" + map[string]string{ValidatePassed: "通过", ValidateFailed: "不通过"}[status],
		Detail: map[string]any{
			"version_id": v.ID, "label": v.Label, "run_id": run.ID, "status": status, "errors": errs, "warnings": warns, "source": "system",
		},
	})
}

// createPlan 计划类运行成功且生成了变更集：过计划守卫后建计划。被拦截的计划不占「当前计划」位；守卫用到销毁
// 许可时在同一事务里把许可条件更新为已使用（只有仍是已批准才成功，否则计划按拦截处理）。
func (uc *SettleUsecase) createPlan(ctx context.Context, tx txrun.Tx, ctl *Control, s *Stack, run *Run) (*Plan, error) {
	cs := run.ChangeSet
	if cs == nil {
		cs = &pc.ChangeSet{Resources: []pc.ResourceChange{}}
	}
	if err := cs.Normalize(); err != nil {
		return uc.insertPlan(ctx, tx, s, run, &pc.ChangeSet{Resources: []pc.ResourceChange{}}, pc.PlanVoid, GuardResult{}, "", "运行上报的变更集不合法")
	}
	digest, err := cs.Digest()
	if err != nil {
		return nil, err
	}
	switch {
	case run.ChangeSetDigest != "" && run.ChangeSetDigest != digest:
		// 审批人看到的必须就是要执行的：摘要对不上的变更集不拿去审批。
		return uc.insertPlan(ctx, tx, s, run, cs, pc.PlanVoid, GuardResult{}, "", "变更集与运行上报的摘要不一致")
	case cs.Empty():
		return uc.insertPlan(ctx, tx, s, run, cs, pc.PlanNoChanges, GuardResult{}, "", "")
	case run.RecoveryEpoch != ctl.RecoveryEpoch:
		return uc.insertPlan(ctx, tx, s, run, cs, pc.PlanVoid, GuardResult{}, "", "计划生成期间声明过灾难恢复")
	}
	rev, err := uc.k.Revisions.Get(ctx, run.RevisionID)
	if err != nil {
		return nil, err
	}
	version, err := uc.k.Versions.Get(ctx, rev.TemplateVersionID)
	if err != nil {
		return nil, err
	}
	permit, err := uc.k.Permits.Candidate(ctx, s.ID, ctl.RecoveryEpoch)
	if err != nil {
		return nil, err
	}
	in := GuardInput{
		Stack:   GuardStack{ID: s.ID, Production: s.Production, DestroyProtect: s.DestroyProtect, ResourceCount: s.ResourceCount},
		Changes: cs, Destroy: run.Destroy, Upgrade: rev.Upgrade,
		Protected: uc.k.Config.protectedSet(version.ProtectedTypes), Taggable: uc.k.Config.taggableSet(),
		Limits: uc.k.Config.limits(),
	}
	if permit != nil {
		in.Permit = &GuardPermit{WholeStack: permit.WholeStack, Targets: permit.Targets}
	}
	g := Guard(in)
	planID, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	permitID := ""
	if g.PermitUsed {
		used, err := uc.k.Permits.Transition(ctx, tx, permit.ID, []string{pc.PermitApproved}, pc.PermitUsed, planID)
		if err != nil {
			return nil, err
		}
		if used {
			permitID = permit.ID
			if err := uc.k.record(ctx, tx, auditevent.Entry{
				ObjectType: objPermit, ObjectID: permit.ID, ObjectName: s.Name, Scope: s.ID, Action: actUse,
				Summary: "销毁许可被计划使用", Detail: map[string]any{"plan_id": planID, "source": "system"},
			}); err != nil {
				return nil, err
			}
		} else {
			g.Blocked, g.PermitUsed = true, false
			g.Findings = append(g.Findings, pc.GuardFinding{Level: pc.GuardBlock, Rule: pc.RuleProtectedDestroy, Detail: "销毁许可已不可用（被撤销、过期或已被使用）"})
		}
	}
	status := pc.PlanPending
	if g.Blocked {
		status = pc.PlanBlocked
	}
	return uc.insertPlanWithID(ctx, tx, planID, s, run, cs, digest, status, g, permitID, "")
}

func (uc *SettleUsecase) insertPlan(ctx context.Context, tx txrun.Tx, s *Stack, run *Run, cs *pc.ChangeSet,
	status string, g GuardResult, permitID, voidReason string,
) (*Plan, error) {
	planID, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	digest, err := cs.Digest()
	if err != nil {
		return nil, err
	}
	return uc.insertPlanWithID(ctx, tx, planID, s, run, cs, digest, status, g, permitID, voidReason)
}

// attachStateOps 计划生成时把栈上待处理的状态操作接进计划：变更集里有它对应的 import / forget 动作的，标为已进计划并
// 作为快照随计划保存（执行时按下发）；没对应的（执行器认为没有东西可导入 / 移出，或计划里它是别的动作）标为失败。
// 只对「待审批」与「没有变更」的计划调用（insertPlanWithID）：被拦截、作废的计划不会被执行，操作留在待处理，
// 下一次计划再带上。计划之后被拒绝、撤回、作废、过期、执行失败时，计划仓储把已进计划的放回待处理
// （data/provision/plan.go 的 syncStateOps）；执行成功置为已完成。返回随计划保存的快照。
func (uc *SettleUsecase) attachStateOps(ctx context.Context, tx txrun.Tx, planID string, s *Stack, run *Run, cs *pc.ChangeSet) ([]pc.StateOp, error) {
	if run.Kind != pc.RunPlan {
		return nil, nil
	}
	pending, err := uc.k.StateOps.List(ctx, s.ID, StateOpFilter{PendingOnly: true, Limit: pc.MaxStateOps})
	if err != nil || len(pending) == 0 {
		return nil, err
	}
	actions := make(map[string]string, len(cs.Resources))
	for i := range cs.Resources {
		if r := &cs.Resources[i]; r.Action == pc.ActionImport || r.Action == pc.ActionForget {
			actions[r.Address] = r.Action
		}
	}
	var (
		snapshot []pc.StateOp
		planned  []string
		missing  []string
	)
	for _, op := range pending {
		if actions[op.Address] == op.Kind {
			snapshot = append(snapshot, pc.StateOp{Kind: op.Kind, Address: op.Address, ExternalID: op.ExternalID})
			planned = append(planned, op.ID)
		} else {
			missing = append(missing, op.ID)
		}
	}
	if _, err := uc.k.StateOps.MarkPlanned(ctx, tx, planned, planID); err != nil {
		return nil, err
	}
	if _, err := uc.k.StateOps.MarkFailed(ctx, tx, missing,
		"这次计划里没有它对应的导入 / 移出动作：资源可能已在状态里（或已不在）、模板里的声明对不上"); err != nil {
		return nil, err
	}
	return snapshot, nil
}

// planTakesStateOps 以这个状态建成的计划要不要接走栈上待处理的状态操作：待审批的计划会被执行，接走并标为
// 「已进计划」；没有变更的计划说明执行器认为没有东西可导入 / 移出，把它们标为失败并写明原因。被拦截、作废的
// 计划不会被执行，也说明不了操作本身有没有问题：不动，留在待处理——否则它们会永远卡在「已进计划」。
func planTakesStateOps(planStatus string) bool {
	return planStatus == pc.PlanPending || planStatus == pc.PlanNoChanges
}

func (uc *SettleUsecase) insertPlanWithID(ctx context.Context, tx txrun.Tx, planID string, s *Stack, run *Run,
	cs *pc.ChangeSet, digest, status string, g GuardResult, permitID, voidReason string,
) (*Plan, error) {
	p := &Plan{
		ID: planID, StackID: s.ID, RevisionID: run.RevisionID, RunID: run.ID, Status: status, Destroy: run.Destroy,
		BaseSerial: run.BaseSerial, ChangeSet: cs, ChangeSetDigest: digest, Counts: cs.Counts(), Guard: g.Findings,
		Elevated: g.Elevated, PermitID: permitID, VoidReason: voidReason, RecoveryEpoch: run.RecoveryEpoch,
		Creator: run.Creator, TTL: uc.k.Config.PlanTTL,
	}
	if run.Revert && !run.Drift.Empty() {
		// 回滚计划：记下它要覆盖的带外改动与摘要。执行前核对读到的差异必须与摘要一致（执行节点比对）——
		// 审批人批准的是「覆盖这些改动」，不是之后又冒出来的别的改动。
		if err := run.Drift.Normalize(); err != nil {
			return nil, fmt.Errorf("drift of run %s: %w", run.ID, err)
		}
		p.Revert, p.Drift = true, run.Drift
		digest, err := run.Drift.Digest()
		if err != nil {
			return nil, err
		}
		p.DriftDigest = digest
		if status == pc.PlanPending {
			p.Guard = append(p.Guard, pc.GuardFinding{
				Level: pc.GuardWarn, Rule: pc.RuleRevertDrift,
				Detail: fmt.Sprintf("这是一份回滚计划：执行后 %d 个资源上的带外改动会被声明覆盖，请在「带外改动」里逐条确认", len(run.Drift.Resources)),
			})
		}
	}
	if planTakesStateOps(status) {
		// 状态操作清单：栈上待处理的导入 / 移出随这份计划带上（出现在变更集里的），没出现的标为失败并写明原因。
		ops, err := uc.attachStateOps(ctx, tx, planID, s, run, cs)
		if err != nil {
			return nil, err
		}
		p.StateOps = ops
	}
	if err := uc.k.Plans.Insert(ctx, tx, p); err != nil {
		return nil, err
	}
	return p, uc.k.record(ctx, tx, auditevent.Entry{
		ObjectType: objPlan, ObjectID: planID, ObjectName: s.Name, Scope: s.ID, Action: actGuard,
		Summary: "生成计划：" + status,
		Detail: map[string]any{
			"revert": p.Revert,
			"run_id": run.ID, "status": status, "destroy": run.Destroy, "counts": p.Counts, "elevated": g.Elevated,
			"findings": len(g.Findings), "permit_id": permitID, "void_reason": voidReason, "source": "system",
		},
	})
}
