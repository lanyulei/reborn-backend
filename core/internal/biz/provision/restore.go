package biz

import (
	"context"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/auditevent"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// StateRestore 一份状态版本恢复申请：把栈的状态恢复到某个旧版本。core 只有序号与摘要，读不到状态内容。
type StateRestore struct {
	ID, StackID string
	// Serial 要恢复到的状态版本的平台序号；SHA256 申请时那个版本的摘要。
	Serial                     int64
	SHA256                     string
	Status, Reason, FailReason string
	RequestUser                string
	ReviewUser, ReviewNote     string
	ReviewTime                 *time.Time
	// ResultSerial 恢复后新写入的状态版本的平台序号；未恢复为 0。
	ResultSerial int64
	CreateTime   time.Time
	DoneTime     *time.Time
}

// StateRestoreRepo 状态版本恢复申请仓储（core 建单、改审批列；恢复结果由引擎写）。
type StateRestoreRepo interface {
	// List 栈的恢复申请，新的在前。
	List(ctx context.Context, stackID string, page, pageSize int64) ([]*StateRestore, int64, error)
	Get(ctx context.Context, id string) (*StateRestore, error)
	// Insert 以待审批建单。栈上已有未了结的申请（唯一索引）返回 ErrStateRestoreState。
	Insert(ctx context.Context, tx txrun.Tx, r *StateRestore) error
	// Review 条件更新：仅当当前状态在 from 里才写入审批列并迁移到 status。返回是否生效。
	Review(ctx context.Context, tx txrun.Tx, id string, from []string, status, user, note string) (bool, error)
	// Approved 栈上是否有已批准、引擎尚未恢复完的申请（此时不接受新的运行）。
	Approved(ctx context.Context, stackID string) (bool, error)
}

// StateRestoreUsecase 恢复到旧的状态版本：申请 → 另一人批准 → 执行引擎把旧版本写成新的状态版本。
//
// 这是高危操作——平台记得的资源清单回到过去，与云上的实际情况可能对不上——所以：
//   - 申请人不能自己批准，批准须原样输入栈名称；
//   - 批准时（栈行锁内）栈不能有在途运行，当前的变更计划作废，栈进入「需要核对」；
//   - 已批准、引擎尚未恢复完之前不接受新的运行（RunUsecase.submit 复核），所以「需要核对」不会被一次抢在恢复
//     之前的核对清掉：恢复之后必须有一次只读核对通过，才能再出计划。
//
// 多实例：申请由「一个栈至多一份未了结的申请」的唯一索引收口；审批是栈行锁内的条件更新，两个实例同时批准同一份
// 恰有一个成功。引擎那边同样先锁栈行再锁申请行，加锁顺序一致。
type StateRestoreUsecase struct {
	k *Kernel
}

// NewStateRestoreUsecase new a StateRestoreUsecase.
func NewStateRestoreUsecase(k *Kernel) *StateRestoreUsecase { return &StateRestoreUsecase{k: k} }

// List 分页查询栈的恢复申请。
func (uc *StateRestoreUsecase) List(ctx context.Context, userID, stackID string, page, pageSize int64) ([]*StateRestore, int64, error) {
	if _, err := uc.k.stackRead(ctx, userID, stackID); err != nil {
		return nil, 0, err
	}
	page, pageSize = paging.Normalize(page, pageSize)
	return uc.k.Restores.List(ctx, stackID, page, pageSize)
}

// Request 申请把栈的状态恢复到第 serial 个状态版本。
func (uc *StateRestoreUsecase) Request(ctx context.Context, userID, stackID string, serial int64, reason string) (*StateRestore, error) {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		return nil, detail(ErrInvalid, "reason is required")
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	err = uc.k.inStackTxAs(ctx, userID, stackID, true, func(ctx context.Context, tx txrun.Tx, _ *Control, s *Stack) error {
		if err := notTransferring(s); err != nil {
			return err
		}
		// 有待审核的未采纳状态：先采纳或丢弃它，再谈把状态恢复到旧版本。
		if err := uc.k.requireNoPendingState(ctx, tx, s.ID); err != nil {
			return err
		}
		if err := checkRestoreTarget(s, serial); err != nil {
			return err
		}
		v, err := uc.k.States.Version(ctx, s.ID, serial)
		if err != nil {
			return invalidIfMissing(err, "the state version does not exist")
		}
		r := &StateRestore{ID: id, StackID: s.ID, Serial: serial, SHA256: v.SHA256, Reason: reason, RequestUser: userID}
		if err := uc.k.Restores.Insert(ctx, tx, r); err != nil {
			return err
		}
		to, err := uc.k.reviewers(ctx, s, restoreReviewPerms, userID)
		if err != nil {
			return err
		}
		if err := uc.k.notify(ctx, tx, restorePendingNotice(uc.k.Site, s, r, to)); err != nil {
			return err
		}
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objStateRestore, ObjectID: id, ObjectName: s.Name, Scope: s.ID, Action: actCreate,
			Detail: map[string]any{"serial": serial, "current_serial": s.StateSerial, "sha256": v.SHA256, "reason": reason},
		})
	})
	if err != nil {
		return nil, err
	}
	return uc.k.Restores.Get(ctx, id)
}

// checkRestoreTarget 这个栈能不能恢复到第 serial 个状态版本：栈没有销毁、目标比当前版本旧。
func checkRestoreTarget(s *Stack, serial int64) error {
	switch {
	case s.Status == pc.StackDestroyed:
		return detail(ErrStackState, "the stack has been destroyed")
	case serial < 1 || serial >= s.StateSerial:
		return detail(ErrInvalid, "the state version to restore must be older than the current one (%d)", s.StateSerial)
	}
	return nil
}

// inRestoreTx 带身份的恢复申请事务：以申请所属的栈开事务（档位够改），并在栈行锁内重新读出申请。
func (uc *StateRestoreUsecase) inRestoreTx(ctx context.Context, userID, id string,
	fn func(ctx context.Context, tx txrun.Tx, s *Stack, r *StateRestore) error,
) error {
	head, err := uc.k.Restores.Get(ctx, id)
	if err != nil {
		return err
	}
	return uc.k.inStackTxAs(ctx, userID, head.StackID, true, func(ctx context.Context, tx txrun.Tx, _ *Control, s *Stack) error {
		r, err := uc.k.Restores.Get(ctx, id)
		if err != nil {
			return err
		}
		return fn(ctx, tx, s, r)
	})
}

// Approve 批准恢复申请。申请人不能批准；须原样输入栈名称；栈此刻不能有在途运行。同一事务里作废栈的当前计划、
// 把栈置为「需要核对」，之后由引擎恢复。
func (uc *StateRestoreUsecase) Approve(ctx context.Context, userID, id, note, confirmName string) (*StateRestore, error) {
	note = strings.TrimSpace(note)
	if note == "" {
		return nil, detail(ErrInvalid, "note is required")
	}
	err := uc.inRestoreTx(ctx, userID, id, func(ctx context.Context, tx txrun.Tx, s *Stack, r *StateRestore) error {
		if err := checkRestoreApproval(s, r, userID, confirmName); err != nil {
			return err
		}
		if err := uc.k.requireNoPendingState(ctx, tx, s.ID); err != nil {
			return err
		}
		if s.ActivePlanID != "" {
			p, err := uc.k.Plans.Get(ctx, s.ActivePlanID)
			if err != nil {
				return err
			}
			if p.Status != pc.PlanPending && p.Status != pc.PlanApproved {
				return detail(ErrStackBusy, "the stack has a plan being applied; wait for it to finish")
			}
			const why = "批准了状态版本恢复"
			if err := uc.k.closePlan(ctx, tx, s, p, []string{pc.PlanPending, pc.PlanApproved},
				PlanPatch{Status: pc.PlanVoid, VoidReason: why}, actVoid, map[string]any{"from": p.Status, "restore_id": r.ID}); err != nil {
				return err
			}
			if err := uc.k.notify(ctx, tx, planVoidedNotice(uc.k.Site, s, p, pc.PlanVoid, why)); err != nil {
				return err
			}
		}
		ok, err := uc.k.Restores.Review(ctx, tx, id, []string{pc.StateRestorePending}, pc.StateRestoreApproved, userID, note)
		if err != nil {
			return err
		}
		if !ok {
			return ErrStateRestoreState
		}
		if s.Status != pc.StackEmpty {
			if err := uc.k.patchStack(ctx, tx, s, StackPatch{Status: ptr(pc.StackNeedsCheck)},
				map[string]any{"cause": "state_restore", "restore_id": r.ID}); err != nil {
				return err
			}
		}
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objStateRestore, ObjectID: id, ObjectName: s.Name, Scope: s.ID, Action: actApprove,
			Detail: map[string]any{"serial": r.Serial, "current_serial": s.StateSerial, "note": note},
		})
	})
	if err != nil {
		return nil, err
	}
	return uc.k.Restores.Get(ctx, id)
}

// checkRestoreApproval 这份申请此刻能不能由这个人批准（纯判定）。
func checkRestoreApproval(s *Stack, r *StateRestore, userID, confirmName string) error {
	switch {
	case r.Status != pc.StateRestorePending:
		return detail(ErrStateRestoreState, "the restore request is %s", r.Status)
	case r.RequestUser == userID:
		return detail(ErrApprovalForbidden, "you cannot approve your own restore request")
	case confirmName != s.Name:
		return ErrConfirmMismatch
	case s.ActiveRunID != "":
		return detail(ErrStackBusy, "the stack has a run in progress; wait for it to finish")
	}
	return checkRestoreTarget(s, r.Serial)
}

// Reject 驳回待审批的申请，或取消已批准、引擎尚未恢复的申请（引擎没有部署或迟迟不恢复时用它解除对运行的阻塞；
// 栈已进入的「需要核对」不回退）。
func (uc *StateRestoreUsecase) Reject(ctx context.Context, userID, id, note string) (*StateRestore, error) {
	note = strings.TrimSpace(note)
	if note == "" {
		return nil, detail(ErrInvalid, "note is required")
	}
	err := uc.inRestoreTx(ctx, userID, id, func(ctx context.Context, tx txrun.Tx, s *Stack, r *StateRestore) error {
		ok, err := uc.k.Restores.Review(ctx, tx, id, []string{pc.StateRestorePending, pc.StateRestoreApproved},
			pc.StateRestoreRejected, userID, note)
		if err != nil {
			return err
		}
		if !ok {
			return detail(ErrStateRestoreState, "the restore request is %s", r.Status)
		}
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objStateRestore, ObjectID: id, ObjectName: s.Name, Scope: s.ID, Action: actReject,
			Detail: map[string]any{"serial": r.Serial, "from": r.Status, "note": note},
		})
	})
	if err != nil {
		return nil, err
	}
	return uc.k.Restores.Get(ctx, id)
}
