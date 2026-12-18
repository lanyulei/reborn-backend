package biz

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/auditevent"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
	"github.com/lanyulei/reborn/backend/kit/workq"
)

// ---------------------------------------------------------------------------
// 栈的拆分 / 合并（三期，设计 4.1）
//
// 把一组资源从源栈迁到目标栈：先在目标栈导入并确认没有差异，再从源栈移出（不销毁）并确认没有差异。
// 两头都只动状态，不碰云上资源；每一步都是栈上普通的一套「计划 → 执行 → 确认」，由平台自动批准、随落账推进
// （settle.go 的 settleOne 末尾 → advanceTransfer）。进行中两个栈只接受迁移引出的运行。
// 中途失败：两个栈都进入「需要核对」，由人核对之后再决定怎么办——资源一定还在云上，最坏是某一边的
// 状态多了或少了它。
// ---------------------------------------------------------------------------

// 迁移的步骤（Transfer.Step）。
const (
	StepPlanImport   = "plan_import"   // 目标栈：带导入清单的计划
	StepApplyImport  = "apply_import"  // 目标栈：执行导入
	StepVerifyImport = "verify_import" // 目标栈：确认没有差异
	StepPlanForget   = "plan_forget"   // 源栈：带移出清单的计划
	StepApplyForget  = "apply_forget"  // 源栈：执行移出
	StepVerifyForget = "verify_forget" // 源栈：确认没有差异
)

const (
	// maxTransferReason 失败原因的长度上限（列宽 512）。
	maxTransferReason = 512
	// maxVoidReason 计划作废原因的长度上限。
	maxVoidReason = 255
	// transferFailBatch 声明恢复时一批处理的进行中迁移数。
	transferFailBatch = 100
)

// TransferInput 发起拆分 / 合并的输入。
type TransferInput struct {
	SourceStackID, TargetStackID string
	// Items 至少一项：Source 源栈里的实例地址，Target 目标栈里的实例地址（可以不同）。
	Items []TransferInputItem
}

// TransferInputItem 迁移的一个资源。
type TransferInputItem struct {
	Source, Target string
}

// TransferUsecase 栈的拆分 / 合并。
type TransferUsecase struct {
	k *Kernel
}

// NewTransferUsecase new a TransferUsecase.
func NewTransferUsecase(k *Kernel) *TransferUsecase { return &TransferUsecase{k} }

// List 用户可见的迁移（源栈或目标栈有一个可见即可见），新的在前。stackID 非空只看它参与的。
func (uc *TransferUsecase) List(ctx context.Context, userID, stackID string, limit int) ([]*Transfer, error) {
	sc, err := uc.k.scopeOf(ctx, userID)
	if err != nil {
		return nil, err
	}
	return uc.k.Transfers.List(ctx, TransferFilter{StackID: stackID, Visibility: sc.visibility(), Limit: limit})
}

// Get 查看一次迁移：源栈或目标栈可见。
func (uc *TransferUsecase) Get(ctx context.Context, userID, id string) (*Transfer, error) {
	sc, err := uc.k.scopeOf(ctx, userID)
	if err != nil {
		return nil, err
	}
	t, err := uc.k.Transfers.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if !sc.reads(t.SourceProjectID) && !sc.reads(t.TargetProjectID) {
		return nil, ErrNotFound
	}
	return t, nil
}

// Create 发起拆分 / 合并：一个事务里锁住两个栈（按标识升序，避免与别的迁移互相等待），校验后登记迁移、在目标栈
// 登记导入清单并提交带清单的计划。调用方须有发起迁移的接口权限；任一栈是生产环境时还要有高级审批的接口权限
// （迁移虽然只动状态，放错的代价是生产资源从此没人管）。
func (uc *TransferUsecase) Create(ctx context.Context, userID string, in TransferInput) (*Transfer, error) {
	if err := uc.k.requirePhase3(); err != nil {
		return nil, err
	}
	in.SourceStackID, in.TargetStackID = strings.TrimSpace(in.SourceStackID), strings.TrimSpace(in.TargetStackID)
	if in.SourceStackID == "" || in.TargetStackID == "" || len(in.Items) == 0 || len(in.Items) > pc.MaxStateOps {
		return nil, detail(ErrInvalid, "need a source stack, a target stack and between 1 and %d resources", pc.MaxStateOps)
	}
	if in.SourceStackID == in.TargetStackID {
		return nil, detail(ErrInvalid, "the source and the target stack must differ")
	}
	for i := range in.Items {
		in.Items[i].Source, in.Items[i].Target = strings.TrimSpace(in.Items[i].Source), strings.TrimSpace(in.Items[i].Target)
	}
	transferID, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	t := &Transfer{
		ID: transferID, SourceStackID: in.SourceStackID, TargetStackID: in.TargetStackID,
		Status: TransferImporting, Step: StepPlanImport, CreateUser: userID,
		Items: make([]TransferItem, 0, len(in.Items)),
	}
	for _, it := range in.Items {
		t.Items = append(t.Items, TransferItem{Source: it.Source, Target: it.Target})
	}
	sc, err := uc.k.scopeOf(ctx, userID)
	if err != nil {
		return nil, err
	}
	err = uc.k.inTwoStacksTx(ctx, in.SourceStackID, in.TargetStackID, func(ctx context.Context, tx txrun.Tx, ctl *Control, a, b *Stack) error {
		src, dst := a, b
		if src.ID != in.SourceStackID {
			src, dst = dst, src
		}
		if err := uc.k.requireTransferWrite(ctx, sc, userID, src, dst); err != nil {
			return err
		}
		if src.TransferID != "" || dst.TransferID != "" {
			return detail(ErrStackBusy, "a stack already takes part in an unfinished transfer")
		}
		for _, st := range []*Stack{src, dst} {
			// 有未采纳状态的栈，状态不可信：不拿它做迁移的基线（目标栈在提交计划时还会再核一遍）。
			if err := uc.k.requireNoPendingState(ctx, tx, st.ID); err != nil {
				return err
			}
			// 栈上不能有别的待处理的状态操作：迁移的计划必须恰好只带迁移登记的那几条（自动批准的前提），
			// 之后在迁移中的栈上登记清单也不会与已有的撞上唯一键。
			pending, err := uc.k.StateOps.List(ctx, st.ID, StateOpFilter{PendingOnly: true, Limit: 1})
			if err != nil {
				return err
			}
			if len(pending) > 0 {
				return detail(ErrStackBusy, "the stack %q has pending state operations; plan them or delete them before a transfer", st.Name)
			}
		}
		f, err := uc.k.transferFacts(ctx, t, src, dst)
		if err != nil {
			return err
		}
		if err = checkTransfer(t, src, dst, ctl, f); err != nil {
			return err
		}
		if err = uc.k.Transfers.Create(ctx, tx, t); err != nil {
			return err
		}
		// 两个栈从现在起都只接受迁移引出的运行。源栈也要立刻标上：导入期间这些资源同时在两个栈的状态里，而源栈的
		// 声明里已经没有它们——这时在源栈上做一次普通计划会要销毁它们。
		for _, st := range []*Stack{src, dst} {
			if err := uc.k.patchStack(ctx, tx, st, StackPatch{TransferID: ptr(t.ID)}, nil); err != nil {
				return err
			}
		}
		// 目标栈：登记导入清单（来源记为迁移），提交带清单的计划。
		for i := range t.Items {
			it := &t.Items[i]
			row := &StateOp{
				StackID: dst.ID, Kind: pc.OpImport, Address: it.Target, ResourceType: it.ResourceType,
				ExternalID: it.ExternalID, Source: pc.OpSourceTransfer, Status: pc.OpPending,
			}
			if row.ID, err = idgen.NewID(); err != nil {
				return err
			}
			if err := uc.k.StateOps.Add(ctx, tx, row, userID); err != nil {
				return err
			}
			t.ImportOpIDs = append(t.ImportOpIDs, row.ID)
		}
		runID, err := uc.k.startTransferStep(ctx, tx, ctl, dst, t)
		if err != nil {
			return err
		}
		t.CurrentRunID = runID
		if err := uc.k.Transfers.Update(ctx, tx, t); err != nil {
			return err
		}
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objTransfer, ObjectID: t.ID, ObjectName: src.Name + " → " + dst.Name, Action: actTransfer,
			Summary: "拆分 / 合并资源栈",
			Detail:  map[string]any{"source_stack_id": src.ID, "target_stack_id": dst.ID, "items": len(t.Items), "run_id": runID},
		})
	})
	if err != nil {
		return nil, err
	}
	return uc.k.Transfers.Get(ctx, t.ID)
}

// transferFacts 校验一次迁移要读的事实：两个栈最新修订（下一次计划所用的声明）里根模块的资源声明，
// 以及这些地址此刻在两个栈状态里的云上标识（在状态里才有）。
type transferFacts struct {
	srcDeclared, dstDeclared map[string]string
	srcState, dstState       map[string]string
}

// transferFacts 读出校验所需的事实。两个栈都必须有修订（迁移的计划要有声明可用）。
func (k *Kernel) transferFacts(ctx context.Context, t *Transfer, src, dst *Stack) (*transferFacts, error) {
	var f transferFacts
	declared := func(stackID string) (map[string]string, error) {
		rev, err := k.Revisions.Latest(ctx, stackID)
		if err != nil {
			return nil, err
		}
		v, err := k.Versions.Get(ctx, rev.TemplateVersionID)
		if err != nil {
			return nil, err
		}
		return declaredResources(v.Files)
	}
	var err error
	if f.srcDeclared, err = declared(src.ID); err != nil {
		return nil, err
	}
	if f.dstDeclared, err = declared(dst.ID); err != nil {
		return nil, err
	}
	sources := make([]string, len(t.Items))
	targets := make([]string, len(t.Items))
	for i := range t.Items {
		sources[i], targets[i] = t.Items[i].Source, t.Items[i].Target
	}
	if f.srcState, err = k.States.ExternalIDs(ctx, src.ID, sources); err != nil {
		return nil, err
	}
	f.dstState, err = k.States.ExternalIDs(ctx, dst.ID, targets)
	return &f, err
}

// checkTransfer 发起迁移之前的校验（纯函数）：
//   - 两个栈在同一个云账号、同一个地域（资源在同一个地方），都不是已销毁的，都没有在途的运行与未结束的计划，
//     恢复纪元都是当前的；
//   - 每个资源：源地址此刻在源栈的状态里；源栈最新的声明里已经不再有它（还在的话移出之后下一份计划会把它
//     重建）；目标地址在目标栈最新的声明里（类型与源地址上的一致），而此刻不在目标栈的状态里；地址互不重复。
//
// 通过后把每个资源的云上标识与资源类型填进 t.Items。
func checkTransfer(t *Transfer, src, dst *Stack, ctl *Control, f *transferFacts) error {
	bad := func(format string, args ...any) error {
		return detail(ErrInvalid, format, args...)
	}
	switch {
	case src.AccountID != dst.AccountID || src.Region != dst.Region:
		return bad("both stacks must use the same cloud account and region")
	case src.Status == pc.StackDestroyed || dst.Status == pc.StackDestroyed:
		return bad("a destroyed stack cannot take part in a transfer")
	case src.RecoveryEpoch != ctl.RecoveryEpoch || dst.RecoveryEpoch != ctl.RecoveryEpoch:
		return detail(ErrStackState, "a recovery was declared; run a read-only check on both stacks first")
	}
	for _, s := range []*Stack{src, dst} {
		if s.ActiveRunID != "" || s.ActivePlanID != "" {
			return detail(ErrStackBusy, "the stack %q has a run or a plan in progress", s.Name)
		}
	}
	seenSrc, seenDst := map[string]bool{}, map[string]bool{}
	for i := range t.Items {
		it := &t.Items[i]
		typ, declared := f.dstDeclared[configAddressOf(it.Target)]
		switch {
		case seenSrc[it.Source] || seenDst[it.Target]:
			return bad("a resource address is listed twice")
		case f.srcState[it.Source] == "":
			return bad("resource %s is not in the source stack's state", it.Source)
		case f.srcDeclared[configAddressOf(it.Source)] != "":
			return bad("resource %s is still declared in the source stack's template; save a revision without it first",
				configAddressOf(it.Source))
		case !declared:
			return bad("resource %s is not declared in the root module of the target stack's template", configAddressOf(it.Target))
		case f.dstState[it.Target] != "":
			return bad("resource %s is already in the target stack's state", it.Target)
		}
		seenSrc[it.Source], seenDst[it.Target] = true, true
		it.ExternalID, it.ResourceType = f.srcState[it.Source], typ
	}
	return nil
}

// inTwoStacksTx 迁移固定开头的事务：先对控制行加共享锁，再按标识升序锁住两个栈行（加锁顺序全域一致：
// 控制行 → 栈行；两个栈按标识排序，方向相反的两个迁移不会互相等待）。fn 收到的两个栈按传入顺序。
func (k *Kernel) inTwoStacksTx(ctx context.Context, a, b string, fn func(ctx context.Context, tx txrun.Tx, ctl *Control, x, y *Stack) error) error {
	return k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		ctl, err := k.Controls.Share(ctx, tx)
		if err != nil {
			return err
		}
		first, second := a, b
		if cmp.Compare(a, b) > 0 {
			first, second = second, first
		}
		x, err := k.Stacks.Lock(ctx, tx, first)
		if err != nil {
			return err
		}
		y, err := k.Stacks.Lock(ctx, tx, second)
		if err != nil {
			return err
		}
		if x.ID != a {
			x, y = y, x
		}
		return fn(ctx, tx, ctl, x, y)
	})
}

// startTransferStep 给迁移当前步骤所在的栈提交一次计划类运行（系统发起）并把栈标为迁移中；返回运行标识。
func (k *Kernel) startTransferStep(ctx context.Context, tx txrun.Tx, ctl *Control, s *Stack, t *Transfer) (string, error) {
	runID, err := idgen.NewID()
	if err != nil {
		return "", err
	}
	if _, err := k.submitRun(ctx, tx, ctl, s, runSpec{ID: runID, Kind: pc.RunPlan, Trigger: pc.TriggerTransfer, Transfer: true}); err != nil {
		return "", err
	}
	if s.TransferID != t.ID {
		if err := k.patchStack(ctx, tx, s, StackPatch{TransferID: ptr(t.ID)}, nil); err != nil {
			return "", err
		}
	}
	return runID, nil
}

// stepRound 一步里那次运行的结论：这一步是否完成、没完成的原因、计划步骤生成的计划。
type stepRound struct {
	done bool
	plan *Plan
	// reason 没完成的原因（done 为假时非空）。
	reason string
}

// transferActive 迁移是否还在进行。
func transferActive(t *Transfer) bool {
	return t.Status == TransferImporting || t.Status == TransferForgetting
}

// transferStepStack 迁移当前步骤所在的栈：导入在目标栈，移出在源栈。
func transferStepStack(t *Transfer) string {
	if t.Status == TransferForgetting {
		return t.SourceStackID
	}
	return t.TargetStackID
}

// isStepRun 这次落账的运行是不是迁移当前步骤等着的那一次（纯函数）。计划 / 确认步骤等的是迁移自己提交的那次
// 计划类运行（CurrentRunID）；执行步骤等的是「执行迁移那份计划」的运行——执行类运行由派发循环建，迁移事先
// 不知道它的标识，按它所执行的计划（CurrentPlanID）认。
func isStepRun(t *Transfer, run *Run, applied *Plan) bool {
	if !transferActive(t) || run.StackID != transferStepStack(t) {
		return false
	}
	if strings.HasPrefix(t.Step, "apply_") {
		return applied != nil && t.CurrentPlanID != "" && applied.ID == t.CurrentPlanID
	}
	return t.CurrentRunID != "" && run.ID == t.CurrentRunID
}

// classifyRound 由运行的结果推出这一步的结论（纯函数）：
//   - 计划步骤（plan_*）：运行成功且生成了待审批的计划才算完成；被守卫拦截的计划、没有变更、失败都算没完成；
//   - 执行步骤（apply_*）：所执行的计划落账为「已执行」才算完成（看落账结论 res，不看落账前读出的计划对象）；
//   - 确认步骤（verify_*）：运行以「没有变更」结束才算完成（声明与状态一致）。
func classifyRound(step string, run *Run, res settleResult, created *Plan) stepRound {
	fail := func(format string, args ...any) stepRound {
		return stepRound{reason: fmt.Sprintf(format, args...)}
	}
	runFailure := func(what string) stepRound {
		if run.Error != "" {
			return fail("%s: %s", what, run.Error)
		}
		return fail("%s: the run ended as %s %s", what, run.Status, run.Outcome)
	}
	switch {
	case strings.HasPrefix(step, "plan_"):
		switch {
		case created == nil:
			return runFailure("the plan run did not produce a plan")
		case created.Status == pc.PlanBlocked:
			rules := make([]string, 0, len(created.Guard))
			for _, g := range created.Guard {
				if g.Level == pc.GuardBlock {
					rules = append(rules, g.Rule)
				}
			}
			return fail("the plan was blocked by the guard: %s", strings.Join(rules, ", "))
		case created.Status != pc.PlanPending:
			return fail("the plan ended as %s: %s", created.Status, created.VoidReason)
		}
		return stepRound{done: true, plan: created}
	case strings.HasPrefix(step, "apply_"):
		switch res.ApplyPlanStatus {
		case pc.PlanApplied:
			return stepRound{done: true}
		case pc.PlanVoid:
			return fail("the plan was voided before execution: %s", res.VoidReason)
		default:
			return runFailure("the plan did not succeed")
		}
	default: // verify_*
		if res.Plan == planNoChanges {
			return stepRound{done: true}
		}
		if created != nil && created.Status == pc.PlanPending {
			return fail("the declaration does not match the state: the confirmation plan has %d change(s)", created.Counts.Total())
		}
		return runFailure("the confirmation plan run did not finish cleanly")
	}
}

// transferPlanProblem 迁移引出的计划能不能由平台自动批准（纯函数）；返回空串 = 可以，否则是不能的原因。
// 自动批准的前提是「这份计划只做了迁移登记的那几条导入 / 移出，别的什么都没有」：
//   - 计划待审批、没有被守卫标为需要升级审批、不是整栈销毁或回滚；
//   - 变更集非空且只动状态（不创建、不修改、不销毁任何云上资源）；
//   - 变更集里的动作恰好是迁移在这个栈上登记的清单（地址与动作一一对应，不多不少），随计划保存的状态操作
//     快照同样如此。
//
// 栈的声明与状态本来就不一致时（计划里还有别的创建 / 修改 / 销毁），这份计划必须由人看过，迁移不替人批准：
// 迁移失败，由人先让声明与状态一致再迁移。
func transferPlanProblem(t *Transfer, p *Plan) string {
	const notStateOnly = "计划含导入 / 移出之外的变更，请先让栈的声明与状态一致再迁移"
	want := make(map[string]string, len(t.Items))
	for i := range t.Items {
		if t.Status == TransferForgetting {
			want[t.Items[i].Source] = pc.ActionForget
		} else {
			want[t.Items[i].Target] = pc.ActionImport
		}
	}
	switch {
	case p == nil || p.Status != pc.PlanPending:
		return "计划不是待审批"
	case p.Elevated:
		return "计划被守卫标为需要升级审批，不能由迁移自动批准"
	case p.Destroy || p.Revert:
		return notStateOnly
	case p.ChangeSet.Empty() || !p.ChangeSet.StateOnly():
		return notStateOnly
	case len(p.ChangeSet.Resources) != len(want) || len(p.StateOps) != len(want):
		return notStateOnly
	}
	seen := make(map[string]bool, len(want))
	for i := range p.ChangeSet.Resources {
		r := &p.ChangeSet.Resources[i]
		if want[r.Address] != r.Action || seen[r.Address] {
			return notStateOnly
		}
		seen[r.Address] = true
	}
	for _, op := range p.StateOps {
		if want[op.Address] != op.Kind {
			return notStateOnly
		}
	}
	return ""
}

// advanceTransfer 落账之后推进迁移（调用方在落账事务里、持有栈 s 的行锁、栈状态已写回）。只有「当前步骤等着的
// 那次运行」结束才推进（isStepRun）。要动另一个栈时用 LockNoWait：落账事务已经先锁了 s，没法按标识顺序加锁；
// 拿不到就整笔落账回滚、下一轮重试，不与方向相反的事务互相等待。
//
// 提交下一步被业务规则拒绝（另一个栈被置为漂移、云账号此刻执行不了生产栈、有未采纳状态……）时迁移记为失败，
// 落账照常提交；只有故障才让落账回滚。
func (k *Kernel) advanceTransfer(ctx context.Context, tx txrun.Tx, ctl *Control, s *Stack, run *Run, res settleResult, created, applied *Plan) error {
	t, err := k.Transfers.Get(ctx, s.TransferID)
	if err != nil {
		return err
	}
	if !isStepRun(t, run, applied) {
		return nil
	}
	round := classifyRound(t.Step, run, res, created)
	if !round.done {
		return k.failTransfer(ctx, tx, t, round.reason, s)
	}
	switch t.Step {
	case StepPlanImport, StepPlanForget:
		// 只动状态、且恰好是迁移登记的那几条导入 / 移出的计划才由平台自动批准（发起人已过权限与全部校验）。
		if problem := transferPlanProblem(t, round.plan); problem != "" {
			return k.failTransfer(ctx, tx, t, problem, s)
		}
		if err := k.approveTransferPlan(ctx, tx, s, round.plan); err != nil {
			return err
		}
		t.CurrentPlanID, t.Step = round.plan.ID, StepApplyImport
		if t.Status == TransferForgetting {
			t.Step = StepApplyForget
		}
		// current_run_id 留着计划类运行（页面跳转用）；执行步骤按 current_plan_id 认执行类运行。
		return k.saveTransfer(ctx, tx, t, round.plan.RunID)
	case StepApplyImport:
		// 目标栈已持有这些资源：确认声明与状态一致。
		t.Step = StepVerifyImport
		return k.startVerify(ctx, tx, ctl, t, s)
	case StepApplyForget:
		t.Step = StepVerifyForget
		return k.startVerify(ctx, tx, ctl, t, s)
	case StepVerifyImport:
		// 目标栈这一头完成：轮到源栈移出。登记移出清单（来源记为迁移）并提交带清单的计划。
		src, err := k.Stacks.LockNoWait(ctx, tx, t.SourceStackID)
		if err != nil {
			return err
		}
		t.Status, t.Step, t.CurrentPlanID, t.CurrentRunID = TransferForgetting, StepPlanForget, "", ""
		for i := range t.Items {
			it := &t.Items[i]
			row := &StateOp{
				StackID: src.ID, Kind: pc.OpForget, Address: it.Source, ResourceType: it.ResourceType,
				Source: pc.OpSourceTransfer, Status: pc.OpPending,
			}
			if row.ID, err = idgen.NewID(); err != nil {
				return err
			}
			if err := k.StateOps.Add(ctx, tx, row, t.CreateUser); err != nil {
				return err
			}
			t.ForgetOpIDs = append(t.ForgetOpIDs, row.ID)
		}
		runID, err := k.startTransferStep(ctx, tx, ctl, src, t)
		if isBusinessError(err) {
			return k.failTransfer(ctx, tx, t, "源栈的移出计划提交不了："+kerrReason(err), s, src)
		}
		if err != nil {
			return err
		}
		return k.saveTransfer(ctx, tx, t, runID)
	default: // verify_forget：两头都确认没有差异，迁移完成。
		// done_time 由仓储在写成终态时取数据库时间。
		other, err := k.Stacks.LockNoWait(ctx, tx, t.TargetStackID)
		if err != nil {
			return err
		}
		t.Status, t.Step, t.CurrentPlanID = TransferDone, "", ""
		for _, st := range []*Stack{s, other} {
			if err := k.patchStack(ctx, tx, st, StackPatch{TransferID: ptr("")}, nil); err != nil {
				return err
			}
		}
		return k.saveTransfer(ctx, tx, t, "")
	}
}

// startVerify 在刚执行完的那个栈（调用方持有其行锁）上提交确认计划并记下运行；提交被业务规则拒绝时迁移失败。
func (k *Kernel) startVerify(ctx context.Context, tx txrun.Tx, ctl *Control, t *Transfer, s *Stack) error {
	t.CurrentPlanID = ""
	runID, err := k.startTransferStep(ctx, tx, ctl, s, t)
	if isBusinessError(err) {
		return k.failTransfer(ctx, tx, t, "确认计划提交不了："+kerrReason(err), s)
	}
	if err != nil {
		return err
	}
	return k.saveTransfer(ctx, tx, t, runID)
}

// approveTransferPlan 平台自动批准迁移引出的计划（调用方已用 transferPlanProblem 核过它只动状态）。
func (k *Kernel) approveTransferPlan(ctx context.Context, tx txrun.Tx, s *Stack, p *Plan) error {
	ok, err := k.Plans.Transition(ctx, tx, p.ID, []string{pc.PlanPending}, PlanPatch{Status: pc.PlanApproved})
	if err != nil {
		return err
	}
	if !ok {
		return detail(ErrPlanState, "the plan is no longer pending")
	}
	return k.record(ctx, tx, auditevent.Entry{
		ObjectType: objPlan, ObjectID: p.ID, ObjectName: s.Name, Scope: s.ID, Action: actApprove,
		Summary: "迁移自动批准", Detail: map[string]any{"transfer": true, "state_only": true, "state_ops": len(p.StateOps), "source": "system"},
	})
}

// saveTransfer 写回迁移并留痕。runID 非空时写进 current_run_id（空 = 清掉）。
func (k *Kernel) saveTransfer(ctx context.Context, tx txrun.Tx, t *Transfer, runID string) error {
	t.CurrentRunID = runID
	if err := k.Transfers.Update(ctx, tx, t); err != nil {
		return err
	}
	d := map[string]any{"status": t.Status, "step": t.Step, "plan_id": t.CurrentPlanID, "run_id": runID, "source": "system"}
	action := actAdvance
	if t.Status == TransferFailed {
		action, d["reason"] = actFail, t.FailReason
	}
	return k.record(ctx, tx, auditevent.Entry{
		ObjectType: objTransfer, ObjectID: t.ID, ObjectName: t.SourceName + " → " + t.TargetName, Action: action, Detail: d,
	})
}

// failTransfer 迁移失败（同一事务）：两个栈进入「需要核对」（空栈与已销毁的除外）、让出迁移标记，迁移引出的、
// 还没开始执行的计划作废（计划仓储随之把计划带上的清单项放回待处理），迁移登记的、没有执行的清单项删除；
// 迁移记为失败并写明原因。
//
// held 是调用方已经持有行锁的栈（用它们的内存对象，写回后保持同步）。其余的栈：调用方持有别的栈行锁时用
// LockNoWait（拿不到就整个事务回滚、稍后重试，不互相等待成环）；调用方一个栈行锁都没拿（声明恢复：控制行排它锁
// 已与全部状态机事务互斥）时按源栈、目标栈的顺序等锁。
func (k *Kernel) failTransfer(ctx context.Context, tx txrun.Tx, t *Transfer, reason string, held ...*Stack) error {
	reason = workq.Truncate(reason, maxTransferReason)
	t.Status, t.Step, t.CurrentPlanID = TransferFailed, "", ""
	t.FailReason = reason // done_time 由仓储在写成终态时取数据库时间
	lock := k.Stacks.Lock
	if len(held) > 0 {
		lock = k.Stacks.LockNoWait
	}
	for _, side := range []struct {
		stackID string
		ops     []string
	}{{t.SourceStackID, t.ForgetOpIDs}, {t.TargetStackID, t.ImportOpIDs}} {
		i := slices.IndexFunc(held, func(h *Stack) bool { return h.ID == side.stackID })
		var s *Stack
		if i >= 0 {
			s = held[i]
		} else {
			var err error
			if s, err = lock(ctx, tx, side.stackID); kerrIs(err, ErrNotFound) {
				continue // 栈已删除（迁移中的栈删不掉，正常不会发生）
			} else if err != nil {
				return err
			}
		}
		if err := k.voidTransferPlan(ctx, tx, s, reason); err != nil {
			return err
		}
		patch := StackPatch{}
		if s.Status != pc.StackEmpty && s.Status != pc.StackDestroyed {
			patch.Status = ptr(pc.StackNeedsCheck)
		}
		if s.TransferID != "" {
			patch.TransferID = ptr("")
		}
		if err := k.patchStack(ctx, tx, s, patch, map[string]any{"transfer_id": t.ID, "reason": reason, "source": "system"}); err != nil {
			return err
		}
		// 迁移登记的清单项：没有执行的（待处理、失败）删除；已完成的留作记录；仍挂在执行中的计划上的，
		// 由那次执行的落账了结（Delete 只删未进计划的，删不到按不存在返回）。
		for _, id := range side.ops {
			if err := k.StateOps.Delete(ctx, tx, s.ID, id, ""); err != nil && !kerrIs(err, ErrNotFound) {
				return err
			}
		}
	}
	return k.saveTransfer(ctx, tx, t, "")
}

// voidTransferPlan 作废栈上迁移引出的、还没开始执行的计划（待审批 / 已批准）。迁移中的栈只接受迁移引出的运行，
// 占着「当前计划」位的就是迁移的计划；已在执行中的不动——它的落账会把栈带到该去的状态。
func (k *Kernel) voidTransferPlan(ctx context.Context, tx txrun.Tx, s *Stack, reason string) error {
	if s.ActivePlanID == "" {
		return nil
	}
	p, err := k.Plans.Get(ctx, s.ActivePlanID)
	if err != nil {
		return err
	}
	if p.Status != pc.PlanPending && p.Status != pc.PlanApproved {
		return nil
	}
	why := workq.Truncate("栈迁移失败："+reason, maxVoidReason)
	ok, err := k.Plans.Transition(ctx, tx, p.ID, []string{pc.PlanPending, pc.PlanApproved}, PlanPatch{Status: pc.PlanVoid, VoidReason: why})
	if err != nil || !ok {
		return err
	}
	if err := k.patchStack(ctx, tx, s, StackPatch{ActivePlan: ptr("")}, nil); err != nil {
		return err
	}
	return k.record(ctx, tx, auditevent.Entry{
		ObjectType: objPlan, ObjectID: p.ID, ObjectName: s.Name, Scope: s.ID, Action: actVoid,
		Detail: map[string]any{"status": pc.PlanVoid, "reason": why, "from": p.Status, "source": "system"},
	})
}

// transferPlanClosed 计划离开开放状态（被撤回、拒绝、过期、派发前作废）时，如果它正是某个进行中迁移当前步骤的
// 计划，迁移随之失败（同一事务）：否则再没有运行会落账来推进它，两个栈的迁移标记永远清不掉。
// 调用方（closePlan）持有栈 s 的行锁。
func (k *Kernel) transferPlanClosed(ctx context.Context, tx txrun.Tx, s *Stack, p *Plan, status, reason string) error {
	if s.TransferID == "" {
		return nil
	}
	t, err := k.Transfers.Get(ctx, s.TransferID)
	if err != nil {
		return err
	}
	if !transferActive(t) || t.CurrentPlanID != p.ID {
		return nil
	}
	why := "迁移的计划已" + map[string]string{
		pc.PlanVoid: "作废", pc.PlanRejected: "被拒绝", pc.PlanExpired: "过期",
	}[status]
	if reason != "" {
		why += "：" + reason
	}
	return k.failTransfer(ctx, tx, t, why, s)
}

// failActiveTransfers 声明恢复时把全部进行中的迁移记为失败（它们的计划已被作废、排队中的运行已被撤销）。
// 调用方持有控制行排它锁，没有持有任何栈行锁。分批取到取完为止：记为失败的不再是「进行中」。
func (k *Kernel) failActiveTransfers(ctx context.Context, tx txrun.Tx, reason string) (int, error) {
	n := 0
	for {
		items, err := k.Transfers.List(ctx, TransferFilter{Active: true, Limit: transferFailBatch})
		if err != nil {
			return n, err
		}
		for _, t := range items {
			if err := k.failTransfer(ctx, tx, t, reason); err != nil {
				return n, err
			}
			n++
		}
		if len(items) < transferFailBatch {
			return n, nil
		}
	}
}

// Abort 人工终止一次进行中的迁移：两个栈都没有在途运行时把迁移记为失败——作废迁移引出的、还没执行的计划，
// 删除迁移登记的、没有执行的清单项，清掉两个栈的迁移标记，栈进入「需要核对」。有在途运行时返回
// PROVISION_STACK_BUSY：等它结束（落账会推进或结束迁移）再试。权限与发起迁移相同（两个栈都够档位改；任一栈
// 是生产环境还要高级审批的接口权限）。不受三期开关影响：关掉开关之后在途的迁移仍然要能收场。
func (uc *TransferUsecase) Abort(ctx context.Context, userID, transferID, reason string) (*Transfer, error) {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		return nil, detail(ErrInvalid, "reason is required")
	}
	sc, err := uc.k.scopeOf(ctx, userID)
	if err != nil {
		return nil, err
	}
	head, err := uc.k.Transfers.Get(ctx, transferID)
	if err != nil {
		return nil, err
	}
	if !sc.reads(head.SourceProjectID) && !sc.reads(head.TargetProjectID) {
		return nil, ErrNotFound
	}
	err = uc.k.inTwoStacksTx(ctx, head.SourceStackID, head.TargetStackID, func(ctx context.Context, tx txrun.Tx, _ *Control, src, dst *Stack) error {
		if err := uc.k.requireTransferWrite(ctx, sc, userID, src, dst); err != nil {
			return err
		}
		// 栈行锁内重新读出迁移：落账可能刚把它推进或结束。
		t, err := uc.k.Transfers.Get(ctx, transferID)
		if err != nil {
			return err
		}
		if err := checkTransferAbort(t, src, dst); err != nil {
			return err
		}
		return uc.k.failTransfer(ctx, tx, t, "人工终止："+reason, src, dst)
	})
	if err != nil {
		return nil, err
	}
	return uc.k.Transfers.Get(ctx, transferID)
}

// checkTransferAbort 这次迁移此刻能不能人工终止（纯函数）：还在进行，且两个栈都没有在途的运行。
func checkTransferAbort(t *Transfer, src, dst *Stack) error {
	if !transferActive(t) {
		return detail(ErrStackState, "the transfer is already %s", t.Status)
	}
	for _, s := range []*Stack{src, dst} {
		if s.ActiveRunID != "" {
			return detail(ErrStackBusy, "the transfer's run on stack %q is still in progress; wait for it to finish, or stop that run first, then abort the transfer", s.Name)
		}
	}
	return nil
}

// requireTransferWrite 发起 / 终止迁移的权限：两个栈都对用户可见且够档位改；任一栈是生产环境时还要有高级审批的
// 接口权限（迁移虽然只动状态，放错的代价是生产资源从此没人管）。没有配置高级审批的判定时按无权处理。
func (k *Kernel) requireTransferWrite(ctx context.Context, sc Scope, userID string, src, dst *Stack) error {
	if err := requireWrite(sc, src); err != nil {
		return err
	}
	if err := requireWrite(sc, dst); err != nil {
		return err
	}
	if !src.Production && !dst.Production {
		return nil
	}
	if k.ElevatedGate != nil {
		ok, err := k.ElevatedGate(ctx, userID)
		if err != nil {
			return err
		}
		if ok {
			return nil
		}
	}
	return detail(ErrApprovalForbidden, "moving resources of a production stack requires the elevated approval permission")
}
