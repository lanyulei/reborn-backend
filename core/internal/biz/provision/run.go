package biz

import (
	"context"

	"github.com/lanyulei/reborn/backend/kit/auditevent"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

const (
	defaultLogLimit   = 100
	maxLogLimit       = 200
	defaultEventLimit = 200
	maxEventLimit     = 500
)

// RunUsecase 运行用例：人只能提交计划、只读核对与「状态跟随实际」，撤销排队中的运行，紧急停止执行中的运行。
// 这里没有提交执行类运行的入口：它只由 LaunchUsecase 从已批准的计划引出。
// 带身份的入口都过数据范围：看不到的栈按不存在返回，提交、撤销、停止要够档位。
type RunUsecase struct {
	k *Kernel
}

// NewRunUsecase new a RunUsecase.
func NewRunUsecase(k *Kernel) *RunUsecase { return &RunUsecase{k: k} }

// List 分页查询运行（只列用户可见的栈的）。
func (uc *RunUsecase) List(ctx context.Context, userID string, f RunFilter) ([]*Run, int64, error) {
	f.Page, f.PageSize = paging.Normalize(f.Page, f.PageSize)
	sc, err := uc.k.scopeOf(ctx, userID)
	if err != nil {
		return nil, 0, err
	}
	f.Visibility = sc.visibility()
	return uc.k.Runs.List(ctx, f)
}

// Get 查看运行（含变更集与差异）。
func (uc *RunUsecase) Get(ctx context.Context, userID, id string) (*Run, error) {
	sc, err := uc.k.scopeOf(ctx, userID)
	if err != nil {
		return nil, err
	}
	run, err := uc.k.Runs.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return run, requireRead(sc, &Stack{ProjectID: run.ProjectID})
}

// Logs 增量读取运行日志；返回日志块与运行（判断是否结束、是否截断）。
func (uc *RunUsecase) Logs(ctx context.Context, userID, runID string, afterSeq int64, limit int) ([]RunLog, *Run, error) {
	run, err := uc.Get(ctx, userID, runID)
	if err != nil {
		return nil, nil, err
	}
	if limit <= 0 {
		limit = defaultLogLimit
	}
	logs, err := uc.k.RunLogs.Logs(ctx, runID, max(afterSeq, 0), min(limit, maxLogLimit))
	return logs, run, err
}

// Events 增量读取运行的进度事件。
func (uc *RunUsecase) Events(ctx context.Context, userID, runID string, afterSeq int64, limit int) ([]RunEvent, *Run, error) {
	run, err := uc.Get(ctx, userID, runID)
	if err != nil {
		return nil, nil, err
	}
	if limit <= 0 {
		limit = defaultEventLimit
	}
	events, err := uc.k.RunLogs.Events(ctx, runID, max(afterSeq, 0), min(limit, maxEventLimit))
	return events, run, err
}

// SubmitPlan 对栈发起一次变更计划。revisionID 为空取最新的修订。
func (uc *RunUsecase) SubmitPlan(ctx context.Context, userID, stackID, revisionID string) (*Run, error) {
	return uc.submit(ctx, userID, stackID, pc.RunPlan, false, revisionID, "")
}

// SubmitDestroyPlan 对栈发起整栈销毁的计划；confirmName 须等于栈名称。用栈当前的修订（从未执行过则取最新的）。
func (uc *RunUsecase) SubmitDestroyPlan(ctx context.Context, userID, stackID, confirmName string) (*Run, error) {
	if confirmName == "" {
		return nil, ErrConfirmMismatch
	}
	return uc.submit(ctx, userID, stackID, pc.RunPlan, true, "", confirmName)
}

// SubmitCheck 对栈发起一次只读核对。
func (uc *RunUsecase) SubmitCheck(ctx context.Context, userID, stackID string) (*Run, error) {
	return uc.submit(ctx, userID, stackID, pc.RunCheck, false, "", "")
}

// SubmitSync 对漂移待处理的栈发起「状态跟随实际」。
func (uc *RunUsecase) SubmitSync(ctx context.Context, userID, stackID string) (*Run, error) {
	return uc.submit(ctx, userID, stackID, pc.RunSync, false, "", "")
}

// submit 提交一次运行：一个事务里先对控制行加共享锁、对栈行加排它锁，判定（checkSubmit），再条件更新占用栈的
// 「在途运行」位并以 queued 建单。两个实例同时提交同一个栈，恰有一个成功，另一个得到 PROVISION_STACK_BUSY。
func (uc *RunUsecase) submit(ctx context.Context, userID, stackID, kind string, destroy bool, revisionID, confirmName string) (*Run, error) {
	runID, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	err = uc.k.inStackTxAs(ctx, userID, stackID, true, func(ctx context.Context, tx txrun.Tx, ctl *Control, s *Stack) error {
		if destroy && confirmName != s.Name {
			return ErrConfirmMismatch
		}
		rev, err := uc.revisionFor(ctx, s, kind, destroy, revisionID)
		if err != nil {
			return err
		}
		facts := submitFacts{Kind: kind, Destroy: destroy, Stack: s, Epoch: ctl.RecoveryEpoch, RevisionStackID: rev.StackID}
		version, err := uc.k.Versions.Get(ctx, rev.TemplateVersionID)
		if err != nil {
			return err
		}
		if kind == pc.RunPlan {
			facts.VersionTemplateID = version.TemplateID
		}
		if destroy {
			if facts.Dependents, err = uc.k.References.Dependents(ctx, s.ID, false); err != nil {
				return err
			}
		}
		if err := checkSubmit(facts); err != nil {
			return err
		}
		// 已批准的状态版本恢复还没由引擎恢复完：这期间不接受运行——否则一次抢在恢复之前的核对会把「需要核对」
		// 清掉，恢复之后就没有人再核对了。
		if restoring, err := uc.k.Restores.Approved(ctx, s.ID); err != nil {
			return err
		} else if restoring {
			return detail(ErrStackBusy, "an approved state version restore is being applied; wait for it to finish")
		}
		// 云账号此刻执行不了生产栈的，现在就说，不等到批准之后派发时才作废（派发前仍会复核）。
		if kind == pc.RunPlan {
			acct, err := uc.k.Accounts.Get(ctx, s.AccountID)
			if err != nil {
				return err
			}
			if err := checkProductionAccount(s.Production, acct); err != nil {
				return err
			}
		}
		claimed, err := uc.k.Stacks.ClaimRun(ctx, tx, s.ID, runID)
		if err != nil {
			return err
		}
		if !claimed {
			return detail(ErrStackBusy, "the stack already has a run in progress")
		}
		run := &Run{
			ID: runID, StackID: s.ID, AccountID: s.AccountID, RevisionID: rev.ID, Kind: kind, Destroy: destroy,
			BaseSerial: s.StateSerial, RecoveryEpoch: ctl.RecoveryEpoch, TimeoutS: uc.k.runTimeoutS(version),
			Creator: userID,
		}
		if err := uc.k.Runs.Insert(ctx, tx, run); err != nil {
			return err
		}
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objRun, ObjectID: runID, ObjectName: s.Name, Scope: s.ID, Action: actSubmit,
			Summary: "提交运行 " + kind,
			Detail:  map[string]any{"kind": kind, "destroy": destroy, "revision_id": rev.ID, "base_serial": s.StateSerial},
		})
	})
	if err != nil {
		return nil, err
	}
	return uc.k.Runs.Get(ctx, runID)
}

// requireRunWrite 运行所属的栈对用户可见、且档位够改；先看到运行才谈得上对它操作（栈已删除的运行不能再动）。
func (uc *RunUsecase) requireRunWrite(ctx context.Context, userID, runID string) (*Run, error) {
	sc, err := uc.k.scopeOf(ctx, userID)
	if err != nil {
		return nil, err
	}
	run, err := uc.k.Runs.Get(ctx, runID)
	if err != nil {
		return nil, err
	}
	if err := requireRead(sc, &Stack{ProjectID: run.ProjectID}); err != nil {
		return nil, err
	}
	st, err := uc.k.Stacks.Get(ctx, run.StackID)
	if err != nil {
		return nil, err
	}
	return run, requireWrite(sc, st)
}

// revisionFor 这次运行用哪个修订：变更计划用指定的或最新的；整栈销毁、只读核对、状态同步用栈当前的修订
// （与状态对应的那份声明），栈从未执行过则取最新的。
func (uc *RunUsecase) revisionFor(ctx context.Context, s *Stack, kind string, destroy bool, revisionID string) (*Revision, error) {
	switch {
	case revisionID != "":
		rev, err := uc.k.Revisions.Get(ctx, revisionID)
		return rev, invalidIfMissing(err, "the revision does not exist")
	case (kind != pc.RunPlan || destroy) && s.CurrentRevisionID != "":
		return uc.k.Revisions.Get(ctx, s.CurrentRevisionID)
	}
	return uc.k.Revisions.Latest(ctx, s.ID)
}

// Cancel 撤销排队中的运行（条件更新）；已被节点领取的返回 PROVISION_RUN_STATE。栈的「在途运行」位由落账循环让出。
func (uc *RunUsecase) Cancel(ctx context.Context, userID, runID string) error {
	run, err := uc.requireRunWrite(ctx, userID, runID)
	if err != nil {
		return err
	}
	return uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		ok, err := uc.k.Runs.Cancel(ctx, tx, runID)
		if err != nil {
			return err
		}
		if !ok {
			return detail(ErrRunState, "only a queued run can be canceled")
		}
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objRun, ObjectID: runID, ObjectName: run.StackName, Scope: run.StackID, Action: actCancel,
			Detail: map[string]any{"kind": run.Kind},
		})
	})
}

// Stop 紧急停止执行中的运行：写下停止请求，节点在下一次上报时得知。执行类运行被停止后可能已完成一部分。
func (uc *RunUsecase) Stop(ctx context.Context, userID, runID string) error {
	run, err := uc.requireRunWrite(ctx, userID, runID)
	if err != nil {
		return err
	}
	return uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		ok, err := uc.k.Runs.RequestStop(ctx, tx, runID, userID)
		if err != nil {
			return err
		}
		if !ok {
			return detail(ErrRunState, "only a running run can be stopped")
		}
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objRun, ObjectID: runID, ObjectName: run.StackName, Scope: run.StackID, Action: actStop,
			Summary: "紧急停止", Detail: map[string]any{"kind": run.Kind},
		})
	})
}
