package biz

import (
	"context"
	"fmt"
	"time"

	v1 "github.com/lanyulei/reborn/backend/core/api/k8s/v1"
	kc "github.com/lanyulei/reborn/backend/kit/k8scontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/go-kratos/kratos/v3/errors"
)

// ---------------------------------------------------------------------------
// 审批结果：流程引擎的监听器（同事务）
// ---------------------------------------------------------------------------

// 工单流程的终态：与 workflow 域的实例状态同值（组合根有编译期断言），监听器把实例状态原样传入。
const (
	TicketApproved   int32 = 2
	TicketRejected   int32 = 3
	TicketCancelled  int32 = 4
	TicketTerminated int32 = 5
)

// ErrSelfApproval 变更的发起人不能审批自己的变更；也不接受超时自动同意。
var ErrSelfApproval = errors.Forbidden(v1.ErrorReason_K8S_CHANGE_STATE.String(), "a change must be approved by someone other than its requester")

// CheckApprover 在「同意」动作生效之前询问（流程引擎的 Guard，同事务）：这张工单挂着待审批的变更单时，
// 发起人本人不能同意，系统的超时自动同意（userID 为空）也不算数——变更审批要求由他人审批。
// 这样流程一旦以「通过」结束，其中的每一次同意都出自发起人以外的人。
func (s *ChangeSyncer) CheckApprover(ctx context.Context, tx txrun.Tx, ticketID, userID string) error {
	c, err := s.flow.PendingByTicketTx(ctx, tx, ticketID)
	if err != nil || c == nil {
		return err
	}
	if userID == "" || userID == c.RequesterID {
		return ErrSelfApproval
	}
	return nil
}

// ChangeSyncer 工单流程结束时把结果落到变更单上。独立于 ChangeUsecase：它被登记到流程引擎的监听器，
// 而 ChangeUsecase 经 ChangeTickets 依赖工单 / 流程用例——合在一起会成环（与作业审批同一做法）。
type ChangeSyncer struct {
	flow  ChangeFlow
	roles RoleSource
	ttl   time.Duration
}

// NewChangeSyncer new a ChangeSyncer.
func NewChangeSyncer(flow ChangeFlow, roles RoleSource) *ChangeSyncer {
	return &ChangeSyncer{flow: flow, roles: roles, ttl: kc.DefaultChangeTTL}
}

// msgUnreviewed 流程以「通过」结束、却没有任何人审批过时写在变更单上的原因。
const msgUnreviewed = "审批流程未产生有效审批：没有任何人（发起人以外）实际审批过——审批环节因处理人为空被自动跳过，或流程里没有审批环节，变更未获批准"

// Resolve 在流程引擎的事务内落审批结果：通过 → 已批准（记下发起人此刻的启用角色与是否超管，数据面据此
// 以发起人身份执行）；驳回 / 终止 → 审批未通过；撤回 → 已撤回。工单没有对应的待审批变更单时什么都不做。
//
// 「通过」不等于有人审批过：CheckApprover 只守住每一次「同意」，而流程引擎对解析不出处理人的审批节点是
// 自动跳过（角色暂时没有成员、部门没有负责人……），流程会以通过结束。所以落批准之前看引擎给出的审批结论
// outcome（规则只在 workflow 域：Outcome.Granted，组合根换算成两个布尔值）：普通变更要 Reviewed，自助申请
// 要 Approved；零值表示无法证明有人审批过（发起时即结束、仓储不具备统计能力），同样按未通过处理，不执行。
func (s *ChangeSyncer) Resolve(ctx context.Context, tx txrun.Tx, ticketID string, ticketStatus int32, outcome ApprovalOutcome) error {
	c, err := s.flow.PendingByTicketTx(ctx, tx, ticketID)
	if err != nil || c == nil {
		return err
	}
	switch ticketStatus {
	case TicketApproved:
		if !outcome.granted(grantsAccess(c.Kind)) {
			return s.flow.ResolveTx(ctx, tx, c.ID, kc.ChangeRejected, msgUnreviewed, nil, 0)
		}
		// 角色查询复用事务连接（事务里再占一条连接，在连接池打满时会互相等死）。
		isAdmin, roleIDs, err := s.roles.EnabledRoleIDs(txrun.NewContext(ctx, tx), c.RequesterID)
		if err != nil {
			return fmt.Errorf("resolve k8s change requester: %w", err)
		}
		if roleIDs == nil {
			roleIDs = []string{}
		}
		req := &kc.ChangeRequester{UserID: c.RequesterID, Username: c.RequesterName, RoleIDs: roleIDs, IsAdmin: isAdmin}
		return s.flow.ResolveTx(ctx, tx, c.ID, kc.ChangeApproved, "", req, s.ttl)
	case TicketCancelled:
		return s.flow.ResolveTx(ctx, tx, c.ID, kc.ChangeCancelled, "审批已撤回", nil, 0)
	case TicketRejected:
		return s.flow.ResolveTx(ctx, tx, c.ID, kc.ChangeRejected, "审批被驳回", nil, 0)
	case TicketTerminated:
		return s.flow.ResolveTx(ctx, tx, c.ID, kc.ChangeRejected, "审批流程被终止", nil, 0)
	default:
		// 不是终态（或值对不上）：是调用方的错误，不能悄悄落成「未通过」——报错让这次事务回滚、日志里看得见。
		return fmt.Errorf("resolve k8s change %s: ticket %s has no terminal status (%d)", c.ID, ticketID, ticketStatus)
	}
}

// grantsAccess 报告这类变更单是不是「审批即授权」的自助申请（申请命名空间、申请集群权限）。
func grantsAccess(kind int32) bool {
	return kind == kc.ChangeKindNamespace || kind == kc.ChangeKindPermission
}

// granted 报告这次「通过」能否落为批准：strict（自助申请权限 / 命名空间，审批即授权）要求有发起人以外的
// 人点过同意；其余要求有人审批过、或流程里本来就没有审批环节被跳过。
func (o ApprovalOutcome) granted(strict bool) bool {
	if strict {
		return o.Approved
	}
	return o.Reviewed
}
