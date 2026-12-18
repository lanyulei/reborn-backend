package biz

import (
	"fmt"
	"time"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// 本文件是状态机的纯判定：提交运行前的检查、运行落账表、审批是否达到门槛、派发执行前的复核。
// 都不做 IO；用例在「控制行共享锁 + 栈行排它锁」的事务里读出事实、调用这里、再按结论写库。

// ---------------------------------------------------------------------------
// 提交运行
// ---------------------------------------------------------------------------

// submitFacts 提交运行时读到的事实（栈行已加锁）。
type submitFacts struct {
	Kind    string
	Destroy bool
	// Revert 回滚带外变更的计划：栈处于漂移待处理时提交。
	Revert bool
	Stack  *Stack
	// Epoch 当前的恢复纪元。
	Epoch int32
	// RevisionStackID 所用修订所属的栈；VersionTemplateID 修订的模板版本所属的模板（仅计划类需要）。
	RevisionStackID, VersionTemplateID string
	// Dependents 引用了本栈的、未删除且未销毁的栈数（仅整栈销毁需要）。
	Dependents int
	// Transfer 拆分 / 合并引出的运行。
	Transfer bool
}

// checkSubmit 判定一次运行能否提交。执行类运行不在这里：它只由 Launcher 从已批准的计划引出。
func checkSubmit(f submitFacts) error {
	s := f.Stack
	switch {
	case f.Kind != pc.RunPlan && f.Kind != pc.RunCheck && f.Kind != pc.RunSync && f.Kind != pc.RunDetach:
		return detail(ErrInvalid, "run kind %q cannot be submitted", f.Kind)
	case !f.Transfer && s.TransferID != "":
		// 拆分 / 合并进行中：两个栈只接受迁移自己引出的运行（迁出平台除外——它本来就是要把栈结束掉）。
		return detail(ErrStackBusy, "the stack takes part in a stack transfer; wait for it to finish or fail")
	case f.Destroy && f.Kind != pc.RunPlan:
		return detail(ErrInvalid, "only plan runs can be whole-stack destroy")
	case f.Revert && (f.Kind != pc.RunPlan || f.Destroy):
		return detail(ErrInvalid, "only an ordinary plan run can revert drift")
	case s.Status == pc.StackDestroyed:
		return detail(ErrStackState, "the stack has been destroyed")
	case s.ActiveRunID != "":
		return detail(ErrStackBusy, "the stack already has a run in progress")
	case f.RevisionStackID != s.ID:
		return detail(ErrInvalid, "the revision does not belong to this stack")
	}
	switch f.Kind {
	case pc.RunDetach:
		switch {
		case s.ActivePlanID != "":
			return detail(ErrStackBusy, "the stack has an open plan; withdraw it or wait for it to finish before detaching")
		case s.TransferID != "" && !f.Transfer:
			return detail(ErrStackBusy, "the stack takes part in a stack transfer")
		}
	case pc.RunPlan:
		switch {
		case f.Revert && s.Status != pc.StackDrifted:
			return detail(ErrStackState, "the stack is %s; reverting is only available while it is drifted", s.Status)
		case !f.Revert && !pc.StackAllowsPlan(s.Status):
			return detail(ErrStackState, "the stack is %s; only a read-only check is allowed until it is resolved", s.Status)
		case s.ActivePlanID != "":
			return detail(ErrStackBusy, "the stack already has an open plan; withdraw it or wait for it to finish")
		case s.RecoveryEpoch != f.Epoch:
			return detail(ErrStackState, "a recovery was declared; run a read-only check on this stack before planning")
		case f.VersionTemplateID != s.TemplateID:
			return detail(ErrInvalid, "the revision's template version does not belong to the stack's template")
		case f.Destroy && f.Dependents > 0:
			return InUse("the stack is still referenced by %d other stack(s) and cannot be destroyed", f.Dependents)
		}
	case pc.RunSync:
		switch {
		case s.Status != pc.StackDrifted:
			return detail(ErrStackState, "state sync is only available while the stack is drifted")
		case s.FenceWait > 0:
			return detail(ErrFenced, "a lost run may still be writing to the cloud; wait %d more second(s)", fenceSeconds(s.FenceWait))
		}
	}
	return nil
}

// checkProductionAccount 生产环境的栈要用得了的云账号：写凭据是可围栏的临时凭据，或账号显式允许用于生产环境。
// 派发执行前还会再核一遍（decideLaunch）；这里在建栈与提交计划时就拦下，不让人走完计划与审批才发现执行不了。
func checkProductionAccount(production bool, a *Account) error {
	if production && !a.AllowProduction && !a.WriteFenceable {
		return detail(ErrInvalid, "cloud account %q cannot be used for a production stack: enable temporary write credentials on it, or allow it for production", a.Name)
	}
	return nil
}

// fenceSeconds 围栏等待期剩余的秒数（向上取整，至少 1）。
func fenceSeconds(d time.Duration) int64 {
	return int64((d + time.Second - 1) / time.Second)
}

// ---------------------------------------------------------------------------
// 运行落账
// ---------------------------------------------------------------------------

// planAction 计划类运行落账时要不要建计划。
type planAction int

const (
	planNone      planAction = iota
	planCreate               // 生成了变更集：过守卫后建为 pending / blocked
	planNoChanges            // 没有变更：留一条 no_changes 的记录
)

// settleFacts 落账时读到的事实（栈行已加锁）。
type settleFacts struct {
	// 运行。
	Kind, Status, Outcome string
	Applied               bool
	RunEpoch              int32
	// StateAtRisk 节点不能确认引擎里的状态版本就是执行器最后写出的状态（pc.RunResult.StateAtRisk）。
	StateAtRisk bool
	// 栈。
	StackStatus string
	StateSerial int64
	// PlanDestroy 执行类运行所执行的计划是否整栈销毁。
	PlanDestroy bool
	// Epoch 当前的恢复纪元。
	Epoch int32
}

// settleResult 落账的结论。零值 = 栈与计划都不动（只写 settle_time、让出在途运行位）。
type settleResult struct {
	// StackStatus 栈的新状态；空 = 不变。
	StackStatus string
	// Plan 计划类运行：要不要建计划。
	Plan planAction
	// ApplyPlanStatus 执行类运行：所执行的计划的新状态；VoidReason 作废原因。
	ApplyPlanStatus, VoidReason string
	// ClearActivePlan 让出「当前计划」位；AdoptRevision 把计划的修订记为当前修订。
	ClearActivePlan, AdoptRevision bool
	// SetUnknownRun 把本次运行记为「结果未知的执行」；ClearUnknownRun 清掉这个标记。
	SetUnknownRun, ClearUnknownRun bool
	// Checked 记下核对完成时间；AdoptEpoch 把栈的恢复纪元对齐到当前纪元。
	Checked, AdoptEpoch bool
	// Detached 迁出平台成功：记下迁出时间。
	Detached bool
	// FinalizeStates 整理本次运行写入的状态版本（执行类与状态同步，无论结果）。
	FinalizeStates bool
}

// settle 运行落账表（纯函数）。可依赖的引擎口径：status 为 succeeded 当且仅当 outcome ∈ {ok, no_changes}，或
// 运行是计划 / 核对且 outcome = drifted；unknown = 节点失联（outcome 为空）；canceled = 排队期间被撤销。
func settle(f settleFacts) settleResult {
	var r settleResult
	switch f.Kind {
	case pc.RunPlan:
		if f.Status != pc.RunSucceeded {
			break
		}
		switch f.Outcome {
		case pc.OutcomeOK:
			r.Plan = planCreate
		case pc.OutcomeNoChanges:
			r.Plan = planNoChanges
			if f.StackStatus == pc.StackPartial {
				r.StackStatus = pc.StackSynced
			}
		case pc.OutcomeDrifted:
			r.StackStatus = pc.StackDrifted
		}
	case pc.RunCheck:
		if f.Status != pc.RunSucceeded {
			break
		}
		switch f.Outcome {
		case pc.OutcomeOK, pc.OutcomeNoChanges:
			r.Checked = true
			r.AdoptEpoch = f.RunEpoch == f.Epoch
			if f.StackStatus == pc.StackNeedsCheck || f.StackStatus == pc.StackDrifted {
				r.StackStatus = pc.StackSynced
				if f.StateSerial == 0 {
					r.StackStatus = pc.StackEmpty
				}
			}
		case pc.OutcomeDrifted:
			r.Checked = true
			if f.StackStatus != pc.StackDestroyed {
				r.StackStatus = pc.StackDrifted
			}
		}
	case pc.RunSync:
		r.FinalizeStates = true
		switch f.Status {
		case pc.RunSucceeded:
			// 状态已等于实际；声明可能与之不同，需要重新计划。
			r.StackStatus = pc.StackPartial
		case pc.RunUnknown:
			r.StackStatus = pc.StackNeedsCheck
		}
	case pc.RunDetach:
		// 迁出平台：状态已清空，栈就此结束（按已销毁的终态规则处理，另记迁出时间）。没有成功时状态可能只清了
		// 一部分（tofu state rm 是逐批写的）：先核对；核对之后可以重新发起迁出，把剩下的移完。
		r.FinalizeStates = true
		switch f.Status {
		case pc.RunSucceeded:
			r.StackStatus, r.Detached, r.ClearUnknownRun = pc.StackDestroyed, true, true
		case pc.RunFailed:
			r.StackStatus = pc.StackNeedsCheck
		case pc.RunUnknown:
			r.StackStatus, r.SetUnknownRun = pc.StackNeedsCheck, true
		}
	case pc.RunApply:
		r.FinalizeStates = true
		r.ClearActivePlan = true
		switch f.Status {
		case pc.RunSucceeded:
			r.ApplyPlanStatus = pc.PlanApplied
			r.StackStatus = pc.StackSynced
			if f.PlanDestroy {
				r.StackStatus = pc.StackDestroyed
			}
			r.AdoptRevision = true
			r.ClearUnknownRun = true
		case pc.RunFailed:
			if f.Applied {
				r.ApplyPlanStatus = pc.PlanFailed
				r.StackStatus = pc.StackPartial
				break
			}
			r.ApplyPlanStatus = pc.PlanVoid
			r.VoidReason = voidReason(f.Outcome)
			if f.Outcome == pc.OutcomeDrifted {
				r.StackStatus = pc.StackDrifted
			}
		case pc.RunUnknown:
			r.ApplyPlanStatus = pc.PlanFailed
			r.StackStatus = pc.StackNeedsCheck
			r.SetUnknownRun = true
		case pc.RunCanceled:
			r.ApplyPlanStatus = pc.PlanVoid
			r.VoidReason = "执行在排队期间被撤销"
		}
	}
	// 会写状态的运行（执行、状态同步、迁出——回滚与采纳也是这几类运行）失败，且节点不能确认引擎里的状态版本
	// 就是执行器最后的状态：平台记得的状态不可信，栈先核对，不当普通失败放行（部分完成的栈可以直接再计划）。
	// 执行的计划记为失败（已消耗），不作废——作废的意思是「没有动手」，这里恰恰说不准。
	if f.StateAtRisk && f.Status == pc.RunFailed && pc.RunWritesState(f.Kind) {
		r.StackStatus = pc.StackNeedsCheck
		if f.Kind == pc.RunApply {
			r.ApplyPlanStatus, r.VoidReason = pc.PlanFailed, ""
		}
	}
	// 运行建单之后声明过恢复：无论结果如何，有状态的栈都要先核对。
	final := r.StackStatus
	if final == "" {
		final = f.StackStatus
	}
	if f.RunEpoch != f.Epoch && f.StateSerial > 0 && final != pc.StackDestroyed {
		r.StackStatus = pc.StackNeedsCheck
	}
	if r.StackStatus == f.StackStatus {
		r.StackStatus = ""
	}
	return r
}

// voidReason 执行类运行在动手之前失败时，计划作废的原因。
func voidReason(outcome string) string {
	switch outcome {
	case pc.OutcomeDrifted:
		return "执行前核对发现实际与状态不一致"
	case pc.OutcomeStale:
		return "计划文件、变更集或状态在计划之后变过"
	case pc.OutcomeRejected:
		return "执行前静态检查不通过"
	case pc.OutcomeInterrupted:
		return "执行在动手之前被停止"
	case pc.OutcomeError:
		return "执行未能启动"
	}
	return "执行在动手之前失败"
}

// ---------------------------------------------------------------------------
// 审批
// ---------------------------------------------------------------------------

// approvalReached 审批是否达到门槛：普通对象一人批准；需要升级审批的对象要两个不同的人批准，且至少一人以更高一级的
// 权限批准。votes 是该对象的全部表态（一人至多一条，由唯一键保证）；有任何拒绝即不通过。
func approvalReached(elevated bool, votes []Approval) bool {
	approvers, high := 0, 0
	for _, v := range votes {
		if !v.Approved {
			return false
		}
		approvers++
		if v.Elevated {
			high++
		}
	}
	if elevated {
		return approvers >= 2 && high >= 1
	}
	return approvers >= 1
}

// checkPlanReview 能否对计划表态。
func checkPlanReview(p *Plan, epoch int32, userID string) error {
	switch {
	case p.Status != pc.PlanPending:
		return detail(ErrPlanState, "the plan is %s, not pending", p.Status)
	case p.Expired:
		return detail(ErrPlanState, "the plan has expired")
	case p.RecoveryEpoch != epoch:
		return detail(ErrPlanState, "a recovery was declared after this plan was made")
	case p.Creator == userID:
		return detail(ErrApprovalForbidden, "you cannot review your own plan")
	}
	return nil
}

// checkPermitReview 能否对销毁许可表态。protectOffUser 是最近一次关闭本栈「禁止销毁」开关的人。
func checkPermitReview(p *Permit, epoch int32, userID, protectOffUser string, approve bool) error {
	switch {
	case p.Status != pc.PermitPending:
		return detail(ErrPermitState, "the destroy permit is %s, not pending", p.Status)
	case p.Expired:
		return detail(ErrPermitState, "the destroy permit has expired")
	case p.RecoveryEpoch != epoch:
		return detail(ErrPermitState, "a recovery was declared after this permit was requested")
	case p.Creator == userID:
		return detail(ErrApprovalForbidden, "you cannot review your own destroy permit")
	case approve && protectOffUser != "" && protectOffUser == userID:
		return detail(ErrApprovalForbidden, "you turned off destroy protection on this stack and cannot approve its destroy permit")
	}
	return nil
}

// ---------------------------------------------------------------------------
// 派发执行
// ---------------------------------------------------------------------------

// launchAction 派发前复核的结论。
type launchAction int

const (
	launchGo   launchAction = iota // 建执行类运行
	launchWait                     // 暂时不能派发：计划保持已批准，下一轮再看
	launchVoid                     // 计划作废
)

// launchFacts 派发前读到的事实（栈行已加锁）。
type launchFacts struct {
	Plan  *Plan
	Stack *Stack
	// Epoch 当前的恢复纪元；GlobalPaused 全局暂停。
	Epoch        int32
	GlobalPaused bool
	// 云账号。
	AccountPaused, AllowProduction, WriteFenceable bool
	// StaleRefs 修订里固化的跨栈引用中，与下层栈当前值已不一致的变量名。
	StaleRefs []string
}

// launchDecision 派发前的复核结论。
type launchDecision struct {
	Action launchAction
	// Reason 作废原因；Finding 作废时追加到计划守卫发现里的一条（可空）。
	Reason  string
	Finding *pc.GuardFinding
}

// decideLaunch 已批准的计划在派发执行前的复核（纯函数）。暂停、在途运行、围栏等待期只是「再等等」，不作废计划。
func decideLaunch(f launchFacts) launchDecision {
	p, s := f.Plan, f.Stack
	void := func(reason string) launchDecision { return launchDecision{Action: launchVoid, Reason: reason} }
	switch {
	case p.Status != pc.PlanApproved || p.Expired:
		// 不是已批准（被并发撤回）或已过期（交给过期循环）。
		return launchDecision{Action: launchWait}
	case p.RecoveryEpoch != f.Epoch:
		return void("计划生成之后声明过灾难恢复")
	case f.GlobalPaused || f.AccountPaused:
		return launchDecision{Action: launchWait}
	case s.ActiveRunID != "" || s.FenceWait > 0:
		return launchDecision{Action: launchWait}
	case !pc.StackAllowsPlan(s.Status) && (!p.Revert || s.Status != pc.StackDrifted):
		// 回滚计划就是在「漂移待处理」下执行的；其余状态（需要核对、已销毁）一样不行。
		return void("栈的状态（" + s.Status + "）已不允许执行变更")
	case s.StateSerial != p.BaseSerial:
		return void("状态在计划之后变过")
	case s.DestroyProtect && (p.Destroy || p.Counts.Destroys() > 0):
		// 守卫只在生成计划时判定一次：之后才打开「禁止销毁」的，派发前在这里拦下。
		return void("栈在计划之后打开了「禁止销毁」，本计划含销毁或替换")
	case len(f.StaleRefs) > 0:
		d := void("引用的下层栈输出在计划之后变过")
		d.Finding = &pc.GuardFinding{
			Level: pc.GuardBlock, Rule: pc.RuleStaleReference,
			Detail: fmt.Sprintf("变量 %v 引用的下层栈输出已变化，请保存新的修订后重新计划", f.StaleRefs),
		}
		return d
	case s.Production && !f.AllowProduction && !f.WriteFenceable:
		return void("云账号的写凭据不是可围栏的临时凭据，且未允许用于生产环境的栈")
	}
	return launchDecision{Action: launchGo}
}
