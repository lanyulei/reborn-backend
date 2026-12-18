package biz

import (
	"cmp"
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

// Get 查看运行（含变更集与差异）。模板校验运行不属于任何栈（没有归属项目可判）：要求调用者能查看模板版本
// （Deps.TemplateGate），否则按不存在返回。
func (uc *RunUsecase) Get(ctx context.Context, userID, id string) (*Run, error) {
	sc, err := uc.k.scopeOf(ctx, userID)
	if err != nil {
		return nil, err
	}
	run, err := uc.k.Runs.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if !pc.RunNeedsStack(run.Kind) {
		return run, uc.k.requireTemplateView(ctx, userID)
	}
	return run, requireRead(sc, &Stack{ProjectID: run.ProjectID})
}

// requireTemplateView 不属于栈的运行（模板校验）只对能查看模板版本的人可见：没有这个权限按「不存在」返回，
// 不泄露运行是否存在。判定没能完成（错误）同样按无权处理，原因记日志。
func (k *Kernel) requireTemplateView(ctx context.Context, userID string) error {
	ok, err := k.TemplateGate(ctx, userID)
	if err != nil {
		k.Log.WarnContext(ctx, "provision: template permission check failed, treated as not permitted", "error", err)
	}
	if err != nil || !ok {
		return ErrNotFound
	}
	return nil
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

// SubmitDetach 迁出平台：把栈内全部资源移出状态而不销毁，栈就此结束。confirmName 须等于栈名称。
// 这是不可逆的操作：之后这些资源由平台之外接管，要再纳管只能重新导入。栈内有未了结的计划时不接受。
func (uc *RunUsecase) SubmitDetach(ctx context.Context, userID, stackID, confirmName string) (*Run, error) {
	if err := uc.k.requirePhase3(); err != nil {
		return nil, err
	}
	if confirmName == "" {
		return nil, ErrConfirmMismatch
	}
	return uc.submit(ctx, userID, stackID, pc.RunDetach, false, "", confirmName)
}

// detachTimeoutS 迁出平台运行的最长时限（秒）：只对状态做逐批移除，不调用云接口。
const detachTimeoutS = 600

// SubmitSync 「状态跟随实际」不再由一个人直接发起：它是对带外变更的「采纳」，要申请并由另一人批准
// （DriftUsecase.Request，kind = adopt）。保留这个入口只为给旧客户端一个明确的答复。
func (uc *RunUsecase) SubmitSync(context.Context, string, string) (*Run, error) {
	return nil, detail(ErrStackState, "state sync is now requested as an 'adopt' drift resolution and needs another person's approval")
}

// submit 人提交一次运行：一个事务里先对控制行加共享锁、对栈行加排它锁，判定（checkSubmit），再条件更新占用栈的
// 「在途运行」位并以 queued 建单。两个实例同时提交同一个栈，恰有一个成功，另一个得到 PROVISION_STACK_BUSY。
func (uc *RunUsecase) submit(ctx context.Context, userID, stackID, kind string, destroy bool, revisionID, confirmName string) (*Run, error) {
	runID, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	err = uc.k.inStackTxAs(ctx, userID, stackID, true, func(ctx context.Context, tx txrun.Tx, ctl *Control, s *Stack) error {
		// 整栈销毁与迁出平台都要原样输入栈名称。
		if (destroy || kind == pc.RunDetach) && confirmName != s.Name {
			return ErrConfirmMismatch
		}
		_, err := uc.k.submitRun(ctx, tx, ctl, s, runSpec{
			ID: runID, Kind: kind, Destroy: destroy, RevisionID: revisionID, Creator: userID, Trigger: pc.TriggerManual,
		})
		return err
	})
	if err != nil {
		return nil, err
	}
	return uc.k.Runs.Get(ctx, runID)
}

// runSpec 要建的一次运行。
type runSpec struct {
	// ID 运行的标识（调用方在事务外生成）。
	ID, Kind string
	// Destroy 整栈销毁的计划；Revert 回滚带外变更的计划。
	Destroy, Revert bool
	// RevisionID 指定修订；空 = 按运行类型取（revisionFor）。
	RevisionID string
	// Creator 发起人；空 = 系统发起（定时与事件触发的核对）。Trigger 触发来源（pc.Trigger*）。
	Creator, Trigger string
	// Transfer 拆分 / 合并引出的运行（栈处在迁移中时只接受它）。TicketID 由工单引出的运行与计划。
	Transfer bool
	TicketID string
	// StateOps 这次计划要带上的状态操作（调用方指定时；空 = 计划类运行由节点按栈上待处理的清单带）。
	StateOps []pc.StateOp
}

// submitRun 在栈行锁内判定并建一次运行（计划 / 核对 / 状态同步）：人提交、漂移处理、定时与事件触发的核对都走这里，
// 判定只有一份。调用方已持有控制行共享锁与栈行排它锁。
func (k *Kernel) submitRun(ctx context.Context, tx txrun.Tx, ctl *Control, s *Stack, spec runSpec) (*Run, error) {
	rev, err := k.revisionFor(ctx, s, spec)
	if err != nil {
		return nil, err
	}
	facts := submitFacts{
		Kind: spec.Kind, Destroy: spec.Destroy, Revert: spec.Revert, Stack: s, Epoch: ctl.RecoveryEpoch, RevisionStackID: rev.StackID,
		Transfer: spec.Transfer,
	}
	version, err := k.Versions.Get(ctx, rev.TemplateVersionID)
	if err != nil {
		return nil, err
	}
	if err := k.checkProviderSources(version.Providers); err != nil {
		return nil, err
	}
	if spec.Kind == pc.RunPlan {
		facts.VersionTemplateID = version.TemplateID
	}
	if spec.Destroy {
		if facts.Dependents, err = k.References.Dependents(ctx, s.ID, false); err != nil {
			return nil, err
		}
	}
	if err := checkSubmit(facts); err != nil {
		return nil, err
	}
	// 已批准的状态版本恢复还没由引擎恢复完：这期间不接受运行——否则一次抢在恢复之前的核对会把「需要核对」
	// 清掉，恢复之后就没有人再核对了。
	if restoring, err := k.Restores.Approved(ctx, s.ID); err != nil {
		return nil, err
	} else if restoring {
		return nil, detail(ErrStackBusy, "an approved state version restore is being applied; wait for it to finish")
	}
	// 栈上有待审核的未采纳状态：平台记得的状态可能不是执行器最后写出的那份，以它为基线的运行（计划、状态同步、
	// 迁出）先不接受。只读核对放行——它正是用来看差异的。收口在这里：人提交、漂移处理、迁移、落账后的确认计划
	// 都经过；系统发起的调用点把这个拒绝当业务错误处理，不让自己的事务失败。
	if spec.Kind != pc.RunCheck {
		if err := k.requireNoPendingState(ctx, tx, s.ID); err != nil {
			return nil, err
		}
	}
	// 这次计划会带上的状态操作（导入 / 移出清单）：节点契约要够新才认得。
	stateOps := len(spec.StateOps) > 0
	if spec.Kind == pc.RunPlan && !stateOps && k.StateOps != nil {
		pending, err := k.StateOps.List(ctx, s.ID, StateOpFilter{PendingOnly: true, Limit: 1})
		if err != nil {
			return nil, err
		}
		stateOps = len(pending) > 0
	}
	// 云账号此刻执行不了生产栈的，现在就说，不等到批准之后派发时才作废（派发前仍会复核）。
	if spec.Kind == pc.RunPlan {
		acct, err := k.Accounts.Get(ctx, s.AccountID)
		if err != nil {
			return nil, err
		}
		if err := checkProductionAccount(s.Production, acct); err != nil {
			return nil, err
		}
		if !spec.Destroy && !spec.Revert {
			if err := k.checkAuditRequired(acct); err != nil {
				return nil, err
			}
		}
	}
	claimed, err := k.Stacks.ClaimRun(ctx, tx, s.ID, spec.ID)
	if err != nil {
		return nil, err
	}
	if !claimed {
		return nil, detail(ErrStackBusy, "the stack already has a run in progress")
	}
	s.ActiveRunID = spec.ID
	timeoutS := k.runTimeoutS(version)
	if spec.Kind == pc.RunDetach {
		timeoutS = detachTimeoutS // 只清状态，不调用云接口
	}
	run := &Run{
		ID: spec.ID, StackID: s.ID, AccountID: s.AccountID, RevisionID: rev.ID, Kind: spec.Kind, Destroy: spec.Destroy,
		Revert: spec.Revert, Trigger: cmp.Or(spec.Trigger, pc.TriggerManual), BaseSerial: s.StateSerial, RecoveryEpoch: ctl.RecoveryEpoch,
		TimeoutS: timeoutS, Creator: spec.Creator, TicketID: spec.TicketID,
		Contract: pc.RunContract(spec.Kind, stateOps),
	}
	if err := k.Runs.Insert(ctx, tx, run); err != nil {
		return nil, err
	}
	d := map[string]any{
		"kind": spec.Kind, "destroy": spec.Destroy, "revision_id": rev.ID, "base_serial": s.StateSerial, "trigger": spec.Trigger,
	}
	if spec.Revert {
		d["revert"] = true
	}
	if spec.Creator == "" {
		d["source"] = "system"
	}
	if stateOps {
		d["state_ops"] = true
	}
	if spec.TicketID != "" {
		d["ticket_id"] = spec.TicketID
	}
	return run, k.record(ctx, tx, auditevent.Entry{
		ObjectType: objRun, ObjectID: spec.ID, ObjectName: s.Name, Scope: s.ID, Action: actSubmit,
		Summary: "提交运行 " + spec.Kind, Detail: d,
	})
}

// requireRunWrite 运行所属的栈对用户可见、且档位够改；先看到运行才谈得上对它操作（栈已删除的运行不能再动）。
// 模板校验运行没有栈：不查栈，要求调用者能查看模板版本（撤销 / 停止的接口权限由接口层把关）。
func (uc *RunUsecase) requireRunWrite(ctx context.Context, userID, runID string) (*Run, error) {
	sc, err := uc.k.scopeOf(ctx, userID)
	if err != nil {
		return nil, err
	}
	run, err := uc.k.Runs.Get(ctx, runID)
	if err != nil {
		return nil, err
	}
	if !pc.RunNeedsStack(run.Kind) {
		return run, uc.k.requireTemplateView(ctx, userID)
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

// revisionFor 这次运行用哪个修订：变更计划用指定的或最新的；整栈销毁、回滚、只读核对、状态同步用栈当前的修订
// （与状态对应的那份声明），栈从未执行过则取最新的。
func (k *Kernel) revisionFor(ctx context.Context, s *Stack, spec runSpec) (*Revision, error) {
	switch {
	case spec.RevisionID != "":
		rev, err := k.Revisions.Get(ctx, spec.RevisionID)
		return rev, invalidIfMissing(err, "the revision does not exist")
	case (spec.Kind != pc.RunPlan || spec.Destroy || spec.Revert) && s.CurrentRevisionID != "":
		return k.Revisions.Get(ctx, s.CurrentRevisionID)
	}
	return k.Revisions.Latest(ctx, s.ID)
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
			ObjectType: objRun, ObjectID: runID, ObjectName: runSubjectName(run), Scope: run.StackID, Action: actCancel,
			Detail: runSubjectDetail(run),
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
			ObjectType: objRun, ObjectID: runID, ObjectName: runSubjectName(run), Scope: run.StackID, Action: actStop,
			Summary: "紧急停止", Detail: runSubjectDetail(run),
		})
	})
}

// runSubjectName 变更记录里这次运行的对象名称：所属栈的名称；模板校验运行没有栈。
func runSubjectName(run *Run) string {
	if !pc.RunNeedsStack(run.Kind) {
		return "模板校验"
	}
	return run.StackName
}

// runSubjectDetail 撤销 / 停止的变更记录明细：模板校验运行带上它校验的模板版本。
func runSubjectDetail(run *Run) map[string]any {
	d := map[string]any{"kind": run.Kind}
	if run.TemplateVersionID != "" {
		d["version_id"] = run.TemplateVersionID
	}
	return d
}
