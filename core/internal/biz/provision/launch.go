package biz

import (
	"context"
	"slices"

	"github.com/lanyulei/reborn/backend/kit/auditevent"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
	"github.com/lanyulei/reborn/backend/kit/workq"
)

// LaunchUsecase 派发执行：把「已由人批准、冷静期已过」的计划在执行前复核一遍，通过则建执行类运行。
// 这是全域唯一建执行类运行的地方，输入只能是状态为已批准的计划——而计划只能由人提交的计划类运行生成、由人批准。
//
// 多实例：领取时对计划所属的栈行加排它锁并跳过被锁的栈；计划的条件迁移（approved → applying）与栈「在途运行」位
// 的条件占用保证一个计划至多派发一次。全局或云账号暂停、栈有在途运行、围栏等待期内的计划不被领取（留着下一轮），
// 所以领到的每一行都会被派发或作废，积压超过一批时循环立即续跑。
type LaunchUsecase struct {
	k *Kernel
}

// NewLaunchUsecase new a LaunchUsecase.
func NewLaunchUsecase(k *Kernel) *LaunchUsecase { return &LaunchUsecase{k: k} }

// launchJob 一次派发：计划与同一事务里读到的全局控制。
type launchJob struct {
	plan *Plan
	ctl  *Control
}

// Run 派发一批已批准的计划，返回处理（派发或作废）的条数。
func (uc *LaunchUsecase) Run(ctx context.Context) (int, error) {
	// seen 本轮看过的计划：复核结论是「再等等」的不在本轮重复领取。
	var seen []string
	return drain(ctx, uc.k, "provision-launch",
		func(ctx context.Context, tx txrun.Tx, exclude []string) (*launchJob, error) {
			ctl, err := uc.k.Controls.Share(ctx, tx)
			if err != nil {
				return nil, err
			}
			plan, err := uc.k.Plans.ClaimReady(ctx, tx, slices.Concat(exclude, seen))
			if err != nil || plan == nil {
				return nil, err
			}
			seen = append(seen, plan.ID)
			return &launchJob{plan: plan, ctl: ctl}, nil
		},
		func(j *launchJob) string { return j.plan.ID },
		uc.launchOne)
}

// launchOne 在一个事务里复核并派发一个计划（栈行已由领取语句加锁）。
func (uc *LaunchUsecase) launchOne(ctx context.Context, tx txrun.Tx, j *launchJob) error {
	p, ctl := j.plan, j.ctl
	s, err := uc.k.Stacks.Lock(ctx, tx, p.StackID)
	if err != nil {
		return err
	}
	acct, err := uc.k.Accounts.Get(ctx, s.AccountID)
	if err != nil {
		return err
	}
	stale, err := uc.staleReferences(ctx, p.RevisionID)
	if err != nil {
		return err
	}
	facts := launchFacts{
		Plan: p, Stack: s, Epoch: ctl.RecoveryEpoch, GlobalPaused: ctl.Paused,
		AccountPaused: acct.Paused, AllowProduction: acct.AllowProduction, WriteFenceable: acct.WriteFenceable, StaleRefs: stale,
	}
	d := decideLaunch(facts)
	if d.Action == launchGo && p.Destroy {
		// 整栈销毁：提交之后可能有别的栈新引用了它。
		n, err := uc.k.References.Dependents(ctx, s.ID, false)
		if err != nil {
			return err
		}
		if n > 0 {
			d = launchDecision{Action: launchVoid, Reason: "栈在计划之后被其它栈引用，不能销毁"}
		}
	}
	var version *TemplateVersion
	if d.Action == launchGo {
		rev, err := uc.k.Revisions.Get(ctx, p.RevisionID)
		if err != nil {
			return err
		}
		if version, err = uc.k.Versions.Get(ctx, rev.TemplateVersionID); err != nil {
			return err
		}
		// 计划批准之后平台的 provider 来源清单可能收紧了：清单之外的不再执行。
		if err := uc.k.checkProviderSources(version.Providers); err != nil {
			d = launchDecision{Action: launchVoid, Reason: workq.Truncate("模板用到的 provider 已不在平台允许的来源清单内："+kerrReason(err), maxVoidReason)}
		}
	}
	switch d.Action {
	case launchWait:
		return nil
	case launchVoid:
		patch := PlanPatch{Status: pc.PlanVoid, VoidReason: d.Reason}
		if d.Finding != nil {
			patch.Guard = append(slices.Clone(p.Guard), *d.Finding)
		}
		if err := uc.k.closePlan(ctx, tx, s, p, []string{pc.PlanApproved}, patch, actVoid, map[string]any{"source": "system"}); err != nil {
			return err
		}
		// 已批准的计划被系统作废：通知申请人与栈负责人重新计划（设计 7.3 第 4 步）。
		return uc.k.notify(ctx, tx, planVoidedNotice(uc.k.Site, s, p, pc.PlanVoid, d.Reason))
	}
	runID, err := idgen.NewID()
	if err != nil {
		return err
	}
	claimed, err := uc.k.Stacks.ClaimRun(ctx, tx, s.ID, runID)
	if err != nil || !claimed {
		return err
	}
	run := &Run{
		ID: runID, StackID: s.ID, AccountID: s.AccountID, RevisionID: p.RevisionID, PlanID: p.ID, Kind: pc.RunApply,
		Destroy: p.Destroy, BaseSerial: p.BaseSerial, RecoveryEpoch: p.RecoveryEpoch,
		TimeoutS: uc.k.runTimeoutS(version), Creator: p.Creator,
		// 带导入 / 移出清单的执行要契约 3 的节点；其余沿用契约 2（列上有 CHECK (contract BETWEEN 2 AND 3)）。
		Contract: pc.RunContract(pc.RunApply, len(p.StateOps) > 0),
	}
	if err := uc.k.Runs.Insert(ctx, tx, run); err != nil {
		return err
	}
	ok, err := uc.k.Plans.Transition(ctx, tx, p.ID, []string{pc.PlanApproved}, PlanPatch{Status: pc.PlanApplying, ApplyRunID: runID})
	if err != nil {
		return err
	}
	if !ok {
		// 栈行锁内不会发生；发生了就回滚这次建单。
		return detail(ErrPlanState, "plan %s is no longer approved", p.ID)
	}
	return uc.k.record(ctx, tx, auditevent.Entry{
		ObjectType: objPlan, ObjectID: p.ID, ObjectName: s.Name, Scope: s.ID, Action: actLaunch,
		Summary: "派发执行", Detail: map[string]any{"run_id": runID, "base_serial": p.BaseSerial, "destroy": p.Destroy, "source": "system"},
	})
}

// staleReferences 修订里固化的跨栈引用中，下层栈当前的状态序号或输出值已与快照不一致的变量名。
// 下层栈已删除或已销毁同样算不一致。
func (uc *LaunchUsecase) staleReferences(ctx context.Context, revisionID string) ([]string, error) {
	rev, err := uc.k.Revisions.Get(ctx, revisionID)
	if err != nil {
		return nil, err
	}
	var stale []string
	for _, snap := range rev.Refs {
		src, err := uc.k.Stacks.Get(ctx, snap.SourceStackID)
		if kerrIs(err, ErrNotFound) || (err == nil && src.Status == pc.StackDestroyed) {
			stale = append(stale, snap.Variable)
			continue
		}
		if err != nil {
			return nil, err
		}
		serial, outputs, err := uc.k.States.Outputs(ctx, snap.SourceStackID)
		if err != nil {
			return nil, err
		}
		if staleReference(snap, serial, outputs) {
			stale = append(stale, snap.Variable)
		}
	}
	return stale, nil
}

// ExpireUsecase 过期：超过有效期的待审批 / 已批准计划置为已过期并让出「当前计划」位；超过截止时间的待审批 /
// 已批准销毁许可置为已过期。领取与落账、派发同一口径（栈行锁、跳过被锁的栈），领到的每一行都会被处理。
type ExpireUsecase struct {
	k *Kernel
}

// NewExpireUsecase new an ExpireUsecase.
func NewExpireUsecase(k *Kernel) *ExpireUsecase { return &ExpireUsecase{k: k} }

// Run 处理一批过期的计划与销毁许可，返回处理的条数。
func (uc *ExpireUsecase) Run(ctx context.Context) (int, error) {
	plans, err := drain(ctx, uc.k, "provision-expire-plan", uc.k.Plans.ClaimExpired,
		func(p *Plan) string { return p.ID },
		func(ctx context.Context, tx txrun.Tx, p *Plan) error {
			s, err := uc.k.Stacks.Lock(ctx, tx, p.StackID)
			if err != nil {
				return err
			}
			const reason = "超过有效期"
			if err := uc.k.closePlan(ctx, tx, s, p, []string{pc.PlanPending, pc.PlanApproved},
				PlanPatch{Status: pc.PlanExpired, VoidReason: reason}, actExpire, map[string]any{"source": "system"}); err != nil {
				return err
			}
			return uc.k.notify(ctx, tx, planVoidedNotice(uc.k.Site, s, p, pc.PlanExpired, reason))
		})
	if err != nil {
		return plans, err
	}
	permits, err := drain(ctx, uc.k, "provision-expire-permit", uc.k.Permits.ClaimExpired,
		func(p *Permit) string { return p.ID },
		func(ctx context.Context, tx txrun.Tx, p *Permit) error {
			ok, err := uc.k.Permits.Transition(ctx, tx, p.ID, []string{pc.PermitPending, pc.PermitApproved}, pc.PermitExpired, "")
			if err != nil || !ok {
				return err
			}
			return uc.k.record(ctx, tx, auditevent.Entry{
				ObjectType: objPermit, ObjectID: p.ID, ObjectName: p.StackName, Scope: p.StackID, Action: actExpire,
				Detail: map[string]any{"from": p.Status, "source": "system"},
			})
		})
	return plans + permits, err
}
