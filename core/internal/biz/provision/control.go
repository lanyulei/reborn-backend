package biz

import (
	"context"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/auditevent"
	"github.com/lanyulei/reborn/backend/kit/paging"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// RecoveryConfirmText 声明恢复时须原样输入的确认文字。
const RecoveryConfirmText = "RECOVER"

// ControlUsecase 全局控制：暂停执行开关与恢复纪元。
type ControlUsecase struct {
	k *Kernel
}

// NewControlUsecase new a ControlUsecase.
func NewControlUsecase(k *Kernel) *ControlUsecase { return &ControlUsecase{k: k} }

// Get 查看全局控制状态。
func (uc *ControlUsecase) Get(ctx context.Context) (*Control, error) {
	return uc.k.Controls.Get(ctx)
}

// Pause 全局暂停：不再派发会改动云上资源的运行（已批准的计划保持原样，解除后继续），已在执行的不受影响。
func (uc *ControlUsecase) Pause(ctx context.Context, userID, reason string) (*Control, error) {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		return nil, detail(ErrInvalid, "reason is required")
	}
	return uc.setPause(ctx, userID, true, reason)
}

// Resume 解除全局暂停。
func (uc *ControlUsecase) Resume(ctx context.Context, userID string) (*Control, error) {
	return uc.setPause(ctx, userID, false, "")
}

func (uc *ControlUsecase) setPause(ctx context.Context, userID string, paused bool, reason string) (*Control, error) {
	err := uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		ctl, err := uc.k.Controls.Lock(ctx, tx)
		if err != nil {
			return err
		}
		if ctl.Paused == paused && ctl.PauseReason == reason {
			return nil
		}
		if err := uc.k.Controls.SetPause(ctx, tx, paused, reason, userID); err != nil {
			return err
		}
		action := actResume
		if paused {
			action = actPause
		}
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objControl, ObjectID: controlObjectID, ObjectName: "全局控制", Action: action,
			Detail: map[string]any{"reason": reason},
		})
	})
	if err != nil {
		return nil, err
	}
	return uc.k.Controls.Get(ctx)
}

// DeclareRecovery 声明「数据库刚从备份恢复」：平台记得的状态可能比云上的实际情况旧，按旧状态执行是危险的。
// 一个事务里（控制行排它锁，与全部状态机事务互斥）：恢复纪元加一；全部待审批 / 已批准的计划作废、待审批 /
// 已批准的销毁许可撤销、排队中的运行撤销；全部未删除、有状态、未销毁的栈进入「需要核对」并让出「当前计划」位
// （「在途运行」位留给落账循环）。之后每个栈要有一次纪元一致的核对通过才能再发起变更。
// confirm 须为 RecoveryConfirmText；expectEpoch 须等于当前纪元（重复点击不会连加两次）。
func (uc *ControlUsecase) DeclareRecovery(ctx context.Context, userID, confirm string, expectEpoch int32) (*Control, error) {
	if confirm != RecoveryConfirmText {
		return nil, ErrConfirmMismatch
	}
	err := uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		ctl, err := uc.k.Controls.Lock(ctx, tx)
		if err != nil {
			return err
		}
		if ctl.RecoveryEpoch != expectEpoch {
			return detail(ErrVersionConflict, "the recovery epoch is already %d", ctl.RecoveryEpoch)
		}
		if err := uc.k.Controls.BumpEpoch(ctx, tx, userID); err != nil {
			return err
		}
		plans, err := uc.k.Plans.VoidOpen(ctx, tx, "声明了灾难恢复")
		if err != nil {
			return err
		}
		permits, err := uc.k.Permits.RevokeOpen(ctx, tx)
		if err != nil {
			return err
		}
		runs, err := uc.k.Runs.CancelQueued(ctx, tx)
		if err != nil {
			return err
		}
		stacks, err := uc.k.Stacks.ForceNeedsCheck(ctx, tx)
		if err != nil {
			return err
		}
		epoch := ctl.RecoveryEpoch + 1
		for _, sc := range stacks {
			if err := uc.k.record(ctx, tx, auditevent.Entry{
				ObjectType: objStack, ObjectID: sc.ID, ObjectName: sc.Name, Action: actStatus,
				Summary: "栈状态 " + sc.From + " → " + pc.StackNeedsCheck,
				Detail:  map[string]any{"from": sc.From, "to": pc.StackNeedsCheck, "cause": "declare_recovery", "epoch": epoch},
			}); err != nil {
				return err
			}
		}
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objControl, ObjectID: controlObjectID, ObjectName: "全局控制", Action: actDeclareRecovery,
			Summary: "声明灾难恢复",
			Detail: map[string]any{
				"epoch": epoch, "plans_voided": plans, "permits_revoked": permits, "runs_canceled": runs,
				"stacks_need_check": len(stacks),
			},
		})
	})
	if err != nil {
		return nil, err
	}
	return uc.k.Controls.Get(ctx)
}

// PendingStateUsecase 未采纳状态的审核。core 只改审核列；批准后由引擎写入为新的状态版本。任何入口都不读状态内容。
type PendingStateUsecase struct {
	k *Kernel
}

// NewPendingStateUsecase new a PendingStateUsecase.
func NewPendingStateUsecase(k *Kernel) *PendingStateUsecase { return &PendingStateUsecase{k: k} }

// List 分页查询未采纳状态。
func (uc *PendingStateUsecase) List(ctx context.Context, f PendingStateFilter) ([]*PendingState, int64, error) {
	f.Page, f.PageSize = paging.Normalize(f.Page, f.PageSize)
	return uc.k.PendingStates.List(ctx, f)
}

// Get 查看未采纳状态（只有元数据）。
func (uc *PendingStateUsecase) Get(ctx context.Context, id string) (*PendingState, error) {
	return uc.k.PendingStates.Get(ctx, id)
}

// Approve 批准采纳：条件更新为 approved（仅当仍是待审核），之后由引擎采纳。
func (uc *PendingStateUsecase) Approve(ctx context.Context, userID, id, note string) (*PendingState, error) {
	return uc.review(ctx, userID, id, pc.PendingStateApproved, actApprove, note)
}

// Discard 放弃这份未采纳状态。
func (uc *PendingStateUsecase) Discard(ctx context.Context, userID, id, note string) (*PendingState, error) {
	return uc.review(ctx, userID, id, pc.PendingStateDiscarded, actDiscard, note)
}

func (uc *PendingStateUsecase) review(ctx context.Context, userID, id, status, action, note string) (*PendingState, error) {
	note = strings.TrimSpace(note)
	if note == "" {
		return nil, detail(ErrInvalid, "note is required")
	}
	err := uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		ps, err := uc.k.PendingStates.Get(ctx, id)
		if err != nil {
			return err
		}
		ok, err := uc.k.PendingStates.Review(ctx, tx, id, status, userID, note)
		if err != nil {
			return err
		}
		if !ok {
			return ErrPendingStateState
		}
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objPendingState, ObjectID: id, Scope: ps.StackID, Action: action,
			Detail: map[string]any{"run_id": ps.RunID, "sha256": ps.SHA256, "resource_count": ps.ResourceCount, "note": note},
		})
	})
	if err != nil {
		return nil, err
	}
	return uc.k.PendingStates.Get(ctx, id)
}
