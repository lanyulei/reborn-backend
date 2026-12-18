package biz

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/auditevent"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

const (
	maxPermitTargets = 200
	minPermitTTL     = time.Minute
)

// PermitUsecase 销毁许可：点名到具体资源、单次有效、有截止时间。许可只是放行的前提——用它的仍然是一份由人提交、
// 由人批准的计划；计划守卫在落账时消耗它（条件更新，未用才能标为已用）。
// 带身份的入口都过数据范围：看不到的栈按不存在返回，改要够档位。
type PermitUsecase struct {
	k *Kernel
}

// NewPermitUsecase new a PermitUsecase.
func NewPermitUsecase(k *Kernel) *PermitUsecase { return &PermitUsecase{k: k} }

// List 分页查询销毁许可（只列用户可见的栈的）。
func (uc *PermitUsecase) List(ctx context.Context, userID string, f PermitFilter) ([]*Permit, int64, error) {
	f.Page, f.PageSize = paging.Normalize(f.Page, f.PageSize)
	sc, err := uc.k.scopeOf(ctx, userID)
	if err != nil {
		return nil, 0, err
	}
	f.Visibility = sc.visibility()
	return uc.k.Permits.List(ctx, f)
}

// Get 查看销毁许可（含审批意见）。
func (uc *PermitUsecase) Get(ctx context.Context, userID, id string) (*Permit, error) {
	sc, err := uc.k.scopeOf(ctx, userID)
	if err != nil {
		return nil, err
	}
	p, err := uc.k.Permits.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := requireRead(sc, &Stack{ProjectID: p.ProjectID}); err != nil {
		return nil, err
	}
	p.Approvals, err = uc.k.Approvals.List(ctx, TargetPermit, id)
	return p, err
}

// normalizePermit 校验申请内容并补缺省有效期。
func normalizePermit(in *PermitInput, c Config) error {
	in.Reason = strings.TrimSpace(in.Reason)
	in.BackupNote = strings.TrimSpace(in.BackupNote)
	if in.TTL == 0 {
		in.TTL = c.PermitTTL
	}
	switch {
	case in.Reason == "":
		return detail(ErrInvalid, "reason is required")
	case in.BackupNote == "":
		return detail(ErrInvalid, "backup_note is required: give the backup or snapshot id, or state why no backup is needed")
	case in.TTL < minPermitTTL || in.TTL > MaxPermitTTL:
		return detail(ErrInvalid, "the permit lifetime must be between 1 minute and 7 days")
	case in.WholeStack && len(in.Addresses) > 0:
		return detail(ErrInvalid, "a whole-stack permit must not list resource addresses")
	case !in.WholeStack && (len(in.Addresses) < 1 || len(in.Addresses) > maxPermitTargets):
		return detail(ErrInvalid, "list 1 to %d resource addresses, or request a whole-stack permit", maxPermitTargets)
	}
	sorted := slices.Sorted(slices.Values(in.Addresses))
	if len(slices.Compact(slices.Clone(sorted))) != len(sorted) {
		return detail(ErrInvalid, "duplicate resource address")
	}
	in.Addresses = sorted
	return nil
}

// Create 申请销毁许可：整栈，或点名当前状态里存在的资源地址（云上标识取自栈的资源清单）。
func (uc *PermitUsecase) Create(ctx context.Context, userID string, in PermitInput) (*Permit, error) {
	if err := normalizePermit(&in, uc.k.Config); err != nil {
		return nil, err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	err = uc.k.inStackTxAs(ctx, userID, in.StackID, true, func(ctx context.Context, tx txrun.Tx, ctl *Control, s *Stack) error {
		if err := notTransferring(s); err != nil {
			return err
		}
		if s.Status == pc.StackDestroyed || s.StateSerial == 0 {
			return detail(ErrStackState, "the stack has no resources to destroy")
		}
		targets := make([]pc.PermitTarget, 0, len(in.Addresses))
		if !in.WholeStack {
			ids, err := uc.k.States.ExternalIDs(ctx, s.ID, in.Addresses)
			if err != nil {
				return err
			}
			for _, addr := range in.Addresses {
				ext, ok := ids[addr]
				if !ok {
					return detail(ErrInvalid, "resource %q is not in the current state of the stack", addr)
				}
				targets = append(targets, pc.PermitTarget{Address: addr, ExternalID: ext})
			}
		}
		p := &Permit{
			ID: id, StackID: s.ID, Status: pc.PermitPending, WholeStack: in.WholeStack, Targets: targets,
			Reason: in.Reason, BackupNote: in.BackupNote, RecoveryEpoch: ctl.RecoveryEpoch, Creator: userID, TTL: in.TTL,
		}
		if err := uc.k.Permits.Insert(ctx, tx, p); err != nil {
			return err
		}
		// 通知有审批权的人：申请人、最近一次关闭本栈「禁止销毁」的人不能批准，不通知他们。
		to, err := uc.k.reviewers(ctx, s, permitApprovePerms, userID, s.ProtectOffUser)
		if err != nil {
			return err
		}
		if err := uc.k.notify(ctx, tx, permitPendingNotice(uc.k.Site, s, p, to)); err != nil {
			return err
		}
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objPermit, ObjectID: id, ObjectName: s.Name, Scope: s.ID, Action: actCreate,
			Detail: map[string]any{
				"whole_stack": in.WholeStack, "addresses": in.Addresses, "reason": in.Reason, "backup_note": in.BackupNote,
				"ttl_seconds": int64(in.TTL.Seconds()),
			},
		})
	})
	if err != nil {
		return nil, err
	}
	return uc.Get(ctx, userID, id)
}

// inPermitTx 带身份的许可状态机事务：解析数据范围后以许可所属的栈开事务，并在事务里重新读出许可。
func (uc *PermitUsecase) inPermitTx(ctx context.Context, userID, id string,
	fn func(ctx context.Context, tx txrun.Tx, ctl *Control, s *Stack, p *Permit) error,
) error {
	head, err := uc.k.Permits.Get(ctx, id)
	if err != nil {
		return err
	}
	return uc.k.inStackTxAs(ctx, userID, head.StackID, true, func(ctx context.Context, tx txrun.Tx, ctl *Control, s *Stack) error {
		p, err := uc.k.Permits.Get(ctx, id)
		if err != nil {
			return err
		}
		return fn(ctx, tx, ctl, s, p)
	})
}

// Approve 批准销毁许可。申请人、最近一次关闭本栈「禁止销毁」开关的人不能批准；生产环境的栈要两个不同的人批准且
// 至少一人是升级批准，其余一人批准即可。批准须原样输入栈名称（confirmName）：销毁许可是放行销毁的闸门。
func (uc *PermitUsecase) Approve(ctx context.Context, userID, id string, elevated bool, comment, confirmName string) (*Permit, error) {
	comment = strings.TrimSpace(comment)
	err := uc.inPermitTx(ctx, userID, id, func(ctx context.Context, tx txrun.Tx, ctl *Control, s *Stack, p *Permit) error {
		if err := checkPermitReview(p, ctl.RecoveryEpoch, userID, s.ProtectOffUser, true); err != nil {
			return err
		}
		if confirmName == "" || confirmName != s.Name {
			return ErrConfirmMismatch
		}
		if err := uc.k.Approvals.Insert(ctx, tx, TargetPermit, id, Approval{UserID: userID, Elevated: elevated, Approved: true, Comment: comment}); err != nil {
			return err
		}
		votes, err := uc.k.Approvals.List(ctx, TargetPermit, id)
		if err != nil {
			return err
		}
		reached := approvalReached(s.Production, votes)
		if reached {
			if err := uc.transition(ctx, tx, id, []string{pc.PermitPending}, pc.PermitApproved); err != nil {
				return err
			}
		}
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objPermit, ObjectID: id, ObjectName: s.Name, Scope: s.ID, Action: actApprove,
			Detail: map[string]any{"elevated": elevated, "comment": comment, "approved": reached, "votes": len(votes)},
		})
	})
	if err != nil {
		return nil, err
	}
	return uc.Get(ctx, userID, id)
}

// Reject 拒绝销毁许可。
func (uc *PermitUsecase) Reject(ctx context.Context, userID, id, comment string) (*Permit, error) {
	comment = strings.TrimSpace(comment)
	err := uc.inPermitTx(ctx, userID, id, func(ctx context.Context, tx txrun.Tx, ctl *Control, s *Stack, p *Permit) error {
		if err := checkPermitReview(p, ctl.RecoveryEpoch, userID, s.ProtectOffUser, false); err != nil {
			return err
		}
		if err := uc.k.Approvals.Insert(ctx, tx, TargetPermit, id, Approval{UserID: userID, Approved: false, Comment: comment}); err != nil {
			return err
		}
		if err := uc.transition(ctx, tx, id, []string{pc.PermitPending}, pc.PermitRejected); err != nil {
			return err
		}
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objPermit, ObjectID: id, ObjectName: s.Name, Scope: s.ID, Action: actReject, Detail: map[string]any{"comment": comment},
		})
	})
	if err != nil {
		return nil, err
	}
	return uc.Get(ctx, userID, id)
}

// Revoke 撤销尚未使用的销毁许可（待审批或已批准）。
func (uc *PermitUsecase) Revoke(ctx context.Context, userID, id string) (*Permit, error) {
	err := uc.inPermitTx(ctx, userID, id, func(ctx context.Context, tx txrun.Tx, _ *Control, s *Stack, p *Permit) error {
		if err := uc.transition(ctx, tx, id, []string{pc.PermitPending, pc.PermitApproved}, pc.PermitRevoked); err != nil {
			return err
		}
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objPermit, ObjectID: id, ObjectName: s.Name, Scope: s.ID, Action: actRevoke, Detail: map[string]any{"from": p.Status},
		})
	})
	if err != nil {
		return nil, err
	}
	return uc.Get(ctx, userID, id)
}

func (uc *PermitUsecase) transition(ctx context.Context, tx txrun.Tx, id string, from []string, to string) error {
	ok, err := uc.k.Permits.Transition(ctx, tx, id, from, to, "")
	if err != nil {
		return err
	}
	if !ok {
		return detail(ErrPermitState, "the destroy permit can no longer be changed to %s", to)
	}
	return nil
}
