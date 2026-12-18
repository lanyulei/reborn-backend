package biz

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/auditevent"
	"github.com/lanyulei/reborn/backend/kit/paging"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// PlanUsecase 计划的查看与审批。批准只把计划置为「已批准」；执行由 LaunchUsecase 在执行前复核后派发。
// 带身份的入口都过数据范围：看不到的栈按不存在返回，改（表态、撤回他人的）要够档位。
type PlanUsecase struct {
	k *Kernel
}

// NewPlanUsecase new a PlanUsecase.
func NewPlanUsecase(k *Kernel) *PlanUsecase { return &PlanUsecase{k: k} }

// List 分页查询计划（只列用户可见的栈的；不含变更集）。
func (uc *PlanUsecase) List(ctx context.Context, userID string, f PlanFilter) ([]*Plan, int64, error) {
	f.Page, f.PageSize = paging.Normalize(f.Page, f.PageSize)
	sc, err := uc.k.scopeOf(ctx, userID)
	if err != nil {
		return nil, 0, err
	}
	f.Visibility = sc.visibility()
	return uc.k.Plans.List(ctx, f)
}

// Get 查看计划（含变更集、审批意见，以及本计划的输出变更影响到的上层栈）。
func (uc *PlanUsecase) Get(ctx context.Context, userID, id string) (*Plan, error) {
	sc, err := uc.k.scopeOf(ctx, userID)
	if err != nil {
		return nil, err
	}
	p, err := uc.k.Plans.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := requireRead(sc, &Stack{ProjectID: p.ProjectID}); err != nil {
		return nil, err
	}
	if p.Approvals, err = uc.k.Approvals.List(ctx, TargetPlan, id); err != nil {
		return nil, err
	}
	p.Dependents = uc.dependents(ctx, sc, p)
	return p, nil
}

// dependents 计划会改变或删除的输出被哪些上层栈引用（设计 4.1）：执行之后它们要重新保存配置、重新计划。
// 只列用户看得见的上层栈；输出没有变化、计划已结束时为空。
func (uc *PlanUsecase) dependents(ctx context.Context, sc Scope, p *Plan) []ReferenceTo {
	if p.ChangeSet == nil || len(p.ChangeSet.Outputs) == 0 || p.Status == pc.PlanNoChanges {
		return nil
	}
	outputs := make([]string, 0, len(p.ChangeSet.Outputs))
	for _, o := range p.ChangeSet.Outputs {
		outputs = append(outputs, o.Name)
	}
	by, err := uc.k.References.ReferencedBy(ctx, p.StackID, outputs)
	if err != nil {
		// 只是提示用的附带信息：取不到不影响看计划。
		return nil
	}
	return slices.DeleteFunc(by, func(to ReferenceTo) bool { return !sc.reads(to.ProjectID) })
}

// inPlanTx 带身份的计划状态机事务：解析数据范围后以计划所属的栈开事务，并在事务里重新读出计划
// （栈行已加锁，计划不会再被别的事务改动）。write 为真时要求档位够改。
func (uc *PlanUsecase) inPlanTx(ctx context.Context, userID, id string, write bool,
	fn func(ctx context.Context, tx txrun.Tx, ctl *Control, s *Stack, p *Plan) error,
) error {
	head, err := uc.k.Plans.Get(ctx, id)
	if err != nil {
		return err
	}
	return uc.k.inStackTxAs(ctx, userID, head.StackID, write, func(ctx context.Context, tx txrun.Tx, ctl *Control, s *Stack) error {
		p, err := uc.k.Plans.Get(ctx, id)
		if err != nil {
			return err
		}
		return fn(ctx, tx, ctl, s, p)
	})
}

// Approve 批准计划。elevated 表示调用方持有更高一级的审批权限（经升级批准的接口进入）。规则：申请人不能审批
// 自己的计划；计划须待审批、未过期、纪元未变；一人只能表态一次（唯一键）；普通计划一人批准即通过，需要升级审批的
// 计划要两个不同的人批准且至少一人是升级批准；计划含销毁或替换时须原样输入栈名称（confirmName）。
// 达到门槛后置为已批准；生产环境的整栈销毁另有冷静期。表态、计数与状态迁移都在栈行锁内，并发批准不会重复计数。
func (uc *PlanUsecase) Approve(ctx context.Context, userID, id string, elevated bool, comment, confirmName string) (*Plan, error) {
	comment = strings.TrimSpace(comment)
	err := uc.inPlanTx(ctx, userID, id, true, func(ctx context.Context, tx txrun.Tx, ctl *Control, s *Stack, p *Plan) error {
		if err := checkPlanReview(p, ctl.RecoveryEpoch, userID); err != nil {
			return err
		}
		if err := checkDestroyConfirm(p.Counts.Destroys(), s.Name, confirmName); err != nil {
			return err
		}
		if err := uc.k.Approvals.Insert(ctx, tx, TargetPlan, id, Approval{UserID: userID, Elevated: elevated, Approved: true, Comment: comment}); err != nil {
			return err
		}
		votes, err := uc.k.Approvals.List(ctx, TargetPlan, id)
		if err != nil {
			return err
		}
		reached := approvalReached(p.Elevated, votes)
		if reached {
			cooling := planCooling(uc.k.Config, s, p)
			ok, err := uc.k.Plans.Transition(ctx, tx, id, []string{pc.PlanPending}, PlanPatch{Status: pc.PlanApproved, Cooling: &cooling})
			if err != nil {
				return err
			}
			if !ok {
				return detail(ErrPlanState, "the plan is no longer pending")
			}
		}
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objPlan, ObjectID: id, ObjectName: s.Name, Scope: s.ID, Action: actApprove,
			Detail: map[string]any{"elevated": elevated, "comment": comment, "approved": reached, "votes": len(votes)},
		})
	})
	if err != nil {
		return nil, err
	}
	return uc.Get(ctx, userID, id)
}

// planCooling 批准后的冷静期：生产环境的整栈销毁才有，其余为 0（立即可派发）。
func planCooling(c Config, s *Stack, p *Plan) time.Duration {
	if s.Production && p.Destroy {
		return c.Cooling
	}
	return 0
}

// checkDestroyConfirm 放行销毁的闸门（纯判定）：计划含销毁或替换时，批准须原样输入栈名称——
// 让审批人明确知道自己放行的是这个栈的销毁，而不是顺手点掉的普通变更。
func checkDestroyConfirm(destroys int32, stackName, confirmName string) error {
	if destroys == 0 {
		return nil
	}
	if confirmName == "" || confirmName != stackName {
		return ErrConfirmMismatch
	}
	return nil
}

// Reject 拒绝计划：任何一个拒绝即未通过，并让出栈的「当前计划」位。
func (uc *PlanUsecase) Reject(ctx context.Context, userID, id, comment string) (*Plan, error) {
	comment = strings.TrimSpace(comment)
	err := uc.inPlanTx(ctx, userID, id, true, func(ctx context.Context, tx txrun.Tx, ctl *Control, s *Stack, p *Plan) error {
		if err := checkPlanReview(p, ctl.RecoveryEpoch, userID); err != nil {
			return err
		}
		if err := uc.k.Approvals.Insert(ctx, tx, TargetPlan, id, Approval{UserID: userID, Approved: false, Comment: comment}); err != nil {
			return err
		}
		return uc.k.closePlan(ctx, tx, s, p, []string{pc.PlanPending}, PlanPatch{Status: pc.PlanRejected}, actReject,
			map[string]any{"comment": comment})
	})
	if err != nil {
		return nil, err
	}
	return uc.Get(ctx, userID, id)
}

// Withdraw 撤回待审批或已批准（尚未开始执行）的计划。anyone 为假时只能撤回自己申请的（能看到这个栈即可）；
// 为真（经「撤回他人的计划」接口进入）可以撤回任何人的，例如在冷静期内撤销已批准的销毁（要够档位）。
func (uc *PlanUsecase) Withdraw(ctx context.Context, userID, id string, anyone bool) (*Plan, error) {
	err := uc.inPlanTx(ctx, userID, id, anyone, func(ctx context.Context, tx txrun.Tx, _ *Control, s *Stack, p *Plan) error {
		switch {
		case !anyone && p.Creator != userID:
			return detail(ErrApprovalForbidden, "you can only withdraw your own plan")
		case p.Status != pc.PlanPending && p.Status != pc.PlanApproved:
			return detail(ErrPlanState, "the plan is %s and can no longer be withdrawn", p.Status)
		}
		reason := "申请人撤回"
		if p.Creator != userID {
			reason = "被他人撤回"
		}
		return uc.k.closePlan(ctx, tx, s, p, []string{pc.PlanPending, pc.PlanApproved},
			PlanPatch{Status: pc.PlanVoid, VoidReason: reason}, actWithdraw, map[string]any{"from": p.Status})
	})
	if err != nil {
		return nil, err
	}
	return uc.Get(ctx, userID, id)
}

// closePlan 把一个仍占着「当前计划」位的计划条件迁移到结束状态，让出栈的「当前计划」位并留痕。调用方已持有栈行锁。
// 这是计划「没有执行就结束」的收口（拒绝、撤回、过期、派发前作废、批准状态恢复时作废）：等着它的漂移处理申请、
// 以它为当前步骤的迁移都在这里一并了结；它带上的状态操作由计划仓储放回待处理。
func (k *Kernel) closePlan(ctx context.Context, tx txrun.Tx, s *Stack, p *Plan, from []string, patch PlanPatch,
	action string, extra map[string]any,
) error {
	ok, err := k.Plans.Transition(ctx, tx, p.ID, from, patch)
	if err != nil {
		return err
	}
	if !ok {
		return detail(ErrPlanState, "the plan was changed by someone else")
	}
	if s.ActivePlanID == p.ID {
		if err := k.patchStack(ctx, tx, s, StackPatch{ActivePlan: ptr("")}, nil); err != nil {
			return err
		}
	}
	if err := k.closePlanResolution(ctx, tx, s, p, patch.Status, patch.VoidReason); err != nil {
		return err
	}
	// 它是进行中迁移当前步骤的计划：迁移随之失败（否则两个栈的迁移标记永远清不掉）。
	if err := k.transferPlanClosed(ctx, tx, s, p, patch.Status, patch.VoidReason); err != nil {
		return err
	}
	d := map[string]any{"status": patch.Status}
	if patch.VoidReason != "" {
		d["reason"] = patch.VoidReason
	}
	for key, v := range extra {
		d[key] = v
	}
	return k.record(ctx, tx, auditevent.Entry{ObjectType: objPlan, ObjectID: p.ID, ObjectName: s.Name, Scope: s.ID, Action: action, Detail: d})
}
