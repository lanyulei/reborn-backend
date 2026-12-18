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
			// 通知有审批权的人（不含申请人）：与建计划同一事务。
			to, err := uc.k.reviewers(ctx, s, planApprovePerms, plan.Creator)
			if err != nil {
				return err
			}
			if err := uc.k.notify(ctx, tx, planPendingNotice(uc.k.Site, s, plan, to)); err != nil {
				return err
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
	return uc.k.patchStack(ctx, tx, s, patch, map[string]any{
		"run_id": run.ID, "kind": run.Kind, "run_status": run.Status, "outcome": run.Outcome, "source": "system",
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
