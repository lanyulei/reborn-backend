package biz

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// ---------------------------------------------------------------------------
// 用例层流程测试的内存替身：一个 world 承载栈、运行、计划、状态操作与迁移；各仓储替身内嵌接口（只实现用到的
// 方法，调用没实现的方法会 panic——那说明流程走到了预期之外的地方）。Lock / Get 返回拷贝，写入经 Patch /
// Transition 落到 world：与数据库一样，事务开头读到的对象不会自己变新。
// ---------------------------------------------------------------------------

// testProject 测试里的交付项目（viewer 在它上面只有查看档）。
const testProject = "11111111-1111-4111-8111-111111111111"

type world struct {
	t         *testing.T
	stacks    map[string]*Stack
	runs      map[string]*Run
	runOrder  []string
	plans     map[string]*Plan
	ops       map[string]*StateOp
	opOrder   []string
	transfers map[string]*Transfer
	revisions map[string]*Revision
	latest    map[string]string // 栈 → 最新修订
	versions  map[string]*TemplateVersion
	accounts  map[string]*Account
	// stateIDs 栈状态里的资源：栈 → 地址 → 云上标识。
	stateIDs map[string]map[string]string
	// pendingOpen 有待审核未采纳状态的栈；locked LockNoWait 拿不到锁的栈。
	pendingOpen, locked map[string]bool
	// drifts 漂移项（按标识）。
	drifts map[string]*Drift
	// execs 事务里执行过的语句（变更记录、advisory lock）。
	execs []string
	seq   int
}

func newWorld(t *testing.T) *world {
	return &world{
		t: t, stacks: map[string]*Stack{}, runs: map[string]*Run{}, plans: map[string]*Plan{}, ops: map[string]*StateOp{},
		transfers: map[string]*Transfer{}, revisions: map[string]*Revision{}, latest: map[string]string{},
		versions: map[string]*TemplateVersion{}, accounts: map[string]*Account{}, stateIDs: map[string]map[string]string{},
		pendingOpen: map[string]bool{}, locked: map[string]bool{}, drifts: map[string]*Drift{},
	}
}

// kernel 以 world 为后端装出 Kernel；三期开关缺省打开。
func (w *world) kernel() *Kernel {
	cfg, err := NewConfig(Config{Phase3Enabled: true})
	if err != nil {
		w.t.Fatal(err)
	}
	gate := func(context.Context, string) (bool, error) { return true, nil }
	return &Kernel{Deps: Deps{
		Accounts: fAccounts{w: w}, Versions: fVersions{w: w}, Stacks: fStacks{w: w}, Revisions: fRevisions{w: w},
		References: fReferences{}, States: fStates{w: w}, Runs: fRuns{w: w}, Plans: fPlans{w: w}, Permits: fPermits{},
		Controls: fControls{}, PendingStates: fPendingStates{w: w}, Restores: fRestores{}, Drifts: fDrifts{w: w},
		Resolutions: fResolutions{}, Approvals: fApprovals{}, StateOps: fStateOps{w: w}, Transfers: fTransfers{w: w},
		Projects: fakeProjects{"root": {All: true}, "viewer": {Levels: map[string]int32{testProject: 1}}},
		Txs:      fTxs{w: w}, Config: cfg, Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		TemplateGate: gate, ElevatedGate: gate,
	}}
}

// addStack 加一个已同步的栈（带一个修订与模板版本；files 是模板版本的文件）。
func (w *world) addStack(id string, files map[string]string) *Stack {
	w.accounts["acct"] = &Account{ID: "acct", Name: "acct", Provider: "alicloud", AllowProduction: true}
	w.versions["ver-"+id] = &TemplateVersion{ID: "ver-" + id, TemplateID: "tpl-" + id, Files: files, Providers: []string{"registry.opentofu.org/aliyun/alicloud"}}
	w.revisions["rev-"+id] = &Revision{ID: "rev-" + id, StackID: id, TemplateVersionID: "ver-" + id}
	w.latest[id] = "rev-" + id
	s := &Stack{
		ID: id, Name: id, TemplateID: "tpl-" + id, AccountID: "acct", Region: "cn-hangzhou", Status: pc.StackSynced,
		CurrentRevisionID: "rev-" + id, StateSerial: 1,
	}
	w.stacks[id] = s
	w.stateIDs[id] = map[string]string{}
	return s
}

// finish 模拟引擎结束一次运行（执行成功时状态序号加一）。
func (w *world) finish(runID, status, outcome string, cs *pc.ChangeSet) *Run {
	r := w.runs[runID]
	if r == nil {
		w.t.Fatalf("run %q does not exist", runID)
	}
	r.Status, r.Outcome, r.ChangeSet = status, outcome, cs
	if r.Kind == pc.RunApply && status == pc.RunSucceeded {
		r.Applied = true
		w.stacks[r.StackID].StateSerial++
	}
	return r
}

// settle 落账一次运行（与落账循环领到它时一样：先 Share 控制行）。
func (w *world) settle(k *Kernel, runID string) error {
	run := *w.runs[runID]
	return NewSettleUsecase(k).settleOne(txrun.NewContext(context.Background(), fTx{w: w}), fTx{w: w}, &settleJob{run: &run, ctl: &Control{}})
}

// launch 派发一个已批准的计划。
func (w *world) launch(k *Kernel, planID string) error {
	p := *w.plans[planID]
	return NewLaunchUsecase(k).launchOne(context.Background(), fTx{w: w}, &launchJob{plan: &p, ctl: &Control{}})
}

// lastRun 最近建的一次运行。
func (w *world) lastRun() *Run {
	if len(w.runOrder) == 0 {
		w.t.Fatal("no run was submitted")
	}
	return w.runs[w.runOrder[len(w.runOrder)-1]]
}

// planOf 由这次计划类运行生成的计划。
func (w *world) planOf(runID string) *Plan {
	for _, p := range w.plans {
		if p.RunID == runID {
			return p
		}
	}
	return nil
}

func (w *world) opsOf(stackID, status string) []*StateOp {
	var out []*StateOp
	for _, id := range w.opOrder {
		if o := w.ops[id]; o != nil && o.StackID == stackID && (status == "" || o.Status == status) {
			out = append(out, o)
		}
	}
	return out
}

type fTx struct{ w *world }

func (t fTx) Exec(_ context.Context, sql string, _ ...any) (int64, error) {
	t.w.execs = append(t.w.execs, sql)
	return 1, nil
}

func (t fTx) QueryRow(context.Context, string, ...any) txrun.Row {
	t.w.t.Fatal("unexpected QueryRow on the fake transaction")
	return nil
}

type fTxs struct{ w *world }

func (m fTxs) WithinTx(_ context.Context, fn func(tx txrun.Tx) error) error { return fn(fTx{w: m.w}) }

type fControls struct{ ControlRepo }

func (fControls) Share(context.Context, txrun.Tx) (*Control, error) { return &Control{}, nil }

type fAccounts struct {
	AccountRepo
	w *world
}

func (f fAccounts) Get(_ context.Context, id string) (*Account, error) {
	if a := f.w.accounts[id]; a != nil {
		c := *a
		return &c, nil
	}
	return nil, ErrNotFound
}

type fVersions struct {
	TemplateVersionRepo
	w *world
}

func (f fVersions) Get(_ context.Context, id string) (*TemplateVersion, error) {
	if v := f.w.versions[id]; v != nil {
		return v, nil
	}
	return nil, ErrNotFound
}

type fRevisions struct {
	RevisionRepo
	w *world
}

func (f fRevisions) Get(_ context.Context, id string) (*Revision, error) {
	if r := f.w.revisions[id]; r != nil {
		return r, nil
	}
	return nil, ErrNotFound
}

func (f fRevisions) Latest(ctx context.Context, stackID string) (*Revision, error) {
	return f.Get(ctx, f.w.latest[stackID])
}

type fReferences struct{ ReferenceRepo }

func (fReferences) Dependents(context.Context, string, bool) (int, error) { return 0, nil }

type fStates struct {
	StateRepo
	w *world
}

func (fStates) FinalizeRun(context.Context, txrun.Tx, string, string, int64) error { return nil }

func (f fStates) ExternalIDs(_ context.Context, stackID string, addresses []string) (map[string]string, error) {
	out := map[string]string{}
	for _, a := range addresses {
		if id := f.w.stateIDs[stackID][a]; id != "" {
			out[a] = id
		}
	}
	return out, nil
}

type fPermits struct{ PermitRepo }

func (fPermits) Candidate(context.Context, string, int32) (*Permit, error) { return nil, nil }

type fRestores struct{ StateRestoreRepo }

func (fRestores) Approved(context.Context, string) (bool, error) { return false, nil }

type fDrifts struct {
	DriftRepo
	w *world
}

func (fDrifts) Counts(context.Context, string) (DriftCounts, error) { return DriftCounts{}, nil }

func (f fDrifts) ByIDs(_ context.Context, stackID string, ids []string) ([]*Drift, error) {
	var out []*Drift
	for _, id := range ids {
		if d := f.w.drifts[id]; d != nil && d.StackID == stackID {
			out = append(out, d)
		}
	}
	return out, nil
}

type fResolutions struct{ ResolutionRepo }

func (fResolutions) Open(context.Context, string) (*Resolution, error) { return nil, nil }

type fApprovals struct{ ApprovalRepo }

func (fApprovals) List(context.Context, string, string) ([]Approval, error) { return nil, nil }

type fPendingStates struct {
	PendingStateRepo
	w *world
}

func (f fPendingStates) HasOpen(_ context.Context, _ txrun.Tx, stackID string) (bool, error) {
	return f.w.pendingOpen[stackID], nil
}

type fStacks struct {
	StackRepo
	w *world
}

// AddressInstances 状态里的实例地址（stateIDs 的键）：只支持按实例地址精确查。
func (f fStacks) AddressInstances(_ context.Context, stackID, address string) ([]string, error) {
	if _, ok := f.w.stateIDs[stackID][address]; ok {
		return []string{address}, nil
	}
	return nil, nil
}

// OwnerOf 云上标识在哪个栈的状态里（stateIDs 的值）。
func (f fStacks) OwnerOf(_ context.Context, externalID, _ string) (string, string, error) {
	for stackID, ids := range f.w.stateIDs {
		for address, id := range ids {
			if id == externalID {
				return stackID, address, nil
			}
		}
	}
	return "", "", nil
}

// AccountRegions 云账号下的栈的不同地域（升序，至多 limit 个）。
func (f fStacks) AccountRegions(_ context.Context, accountID string, limit int) ([]string, error) {
	var out []string
	for _, s := range f.w.stacks {
		if s.AccountID == accountID && !slices.Contains(out, s.Region) {
			out = append(out, s.Region)
		}
	}
	slices.Sort(out)
	return out[:min(limit, len(out))], nil
}

func (f fStacks) Get(_ context.Context, id string) (*Stack, error) {
	if s := f.w.stacks[id]; s != nil {
		c := *s
		return &c, nil
	}
	return nil, ErrNotFound
}

func (f fStacks) Lock(ctx context.Context, _ txrun.Tx, id string) (*Stack, error) {
	return f.Get(ctx, id)
}

func (f fStacks) LockNoWait(ctx context.Context, _ txrun.Tx, id string) (*Stack, error) {
	if f.w.locked[id] {
		return nil, StackLocked(id)
	}
	return f.Get(ctx, id)
}

func (f fStacks) Patch(_ context.Context, _ txrun.Tx, id string, p StackPatch) error {
	s := f.w.stacks[id]
	if s == nil {
		return ErrNotFound
	}
	p.applyTo(s)
	return nil
}

func (f fStacks) ClaimRun(_ context.Context, _ txrun.Tx, id, runID string) (bool, error) {
	s := f.w.stacks[id]
	if s == nil || s.ActiveRunID != "" || s.Status == pc.StackDestroyed {
		return false, nil
	}
	s.ActiveRunID = runID
	return true, nil
}

type fRuns struct {
	RunRepo
	w *world
}

func (f fRuns) Get(_ context.Context, id string) (*Run, error) {
	if r := f.w.runs[id]; r != nil {
		c := *r
		return &c, nil
	}
	return nil, ErrNotFound
}

func (f fRuns) Insert(_ context.Context, _ txrun.Tx, r *Run) error {
	c := *r
	c.Status = pc.RunQueued
	f.w.runs[r.ID] = &c
	f.w.runOrder = append(f.w.runOrder, r.ID)
	return nil
}

func (f fRuns) MarkSettled(context.Context, txrun.Tx, string) (bool, error) { return true, nil }

func (f fRuns) Cancel(_ context.Context, _ txrun.Tx, id string) (bool, error) {
	r := f.w.runs[id]
	if r == nil || r.Status != pc.RunQueued {
		return false, nil
	}
	r.Status = pc.RunCanceled
	return true, nil
}

type fPlans struct {
	PlanRepo
	w *world
}

func (f fPlans) Get(_ context.Context, id string) (*Plan, error) {
	if p := f.w.plans[id]; p != nil {
		c := *p
		return &c, nil
	}
	return nil, ErrNotFound
}

func (f fPlans) Insert(_ context.Context, _ txrun.Tx, p *Plan) error {
	c := *p
	f.w.plans[p.ID] = &c
	return nil
}

// Transition 条件迁移，并像计划仓储那样同步它带上的状态操作（计划仍开着时不动）。
func (f fPlans) Transition(_ context.Context, _ txrun.Tx, id string, from []string, patch PlanPatch) (bool, error) {
	p := f.w.plans[id]
	if p == nil || !slices.Contains(from, p.Status) {
		return false, nil
	}
	p.Status, p.VoidReason = patch.Status, patch.VoidReason
	if patch.ApplyRunID != "" {
		p.ApplyRunID = patch.ApplyRunID
	}
	if pc.PlanOpen(patch.Status) {
		return true, nil
	}
	for _, o := range f.w.ops {
		if o.PlanID == id && o.Status == pc.OpPlanned {
			if patch.Status == pc.PlanApplied {
				o.Status = pc.OpDone
			} else {
				o.Status, o.PlanID = pc.OpPending, ""
			}
		}
	}
	return true, nil
}

type fStateOps struct {
	StateOpRepo
	w *world
}

func (f fStateOps) Add(_ context.Context, _ txrun.Tx, op *StateOp, _ string) error {
	c := *op
	f.w.ops[op.ID] = &c
	f.w.opOrder = append(f.w.opOrder, op.ID)
	return nil
}

func (f fStateOps) List(_ context.Context, stackID string, flt StateOpFilter) ([]*StateOp, error) {
	var out []*StateOp
	for _, o := range f.w.opsOf(stackID, "") {
		if flt.PendingOnly && o.Status != pc.OpPending {
			continue
		}
		c := *o
		out = append(out, &c)
	}
	return out, nil
}

func (f fStateOps) Delete(_ context.Context, _ txrun.Tx, stackID, id, _ string) error {
	o := f.w.ops[id]
	if o == nil || o.StackID != stackID || !slices.Contains([]string{pc.OpPending, pc.OpFailed, pc.OpCancelled}, o.Status) {
		return ErrNotFound
	}
	delete(f.w.ops, id)
	return nil
}

func (f fStateOps) MarkPlanned(_ context.Context, _ txrun.Tx, ids []string, planID string) (int, error) {
	for _, id := range ids {
		f.w.ops[id].Status, f.w.ops[id].PlanID = pc.OpPlanned, planID
	}
	return len(ids), nil
}

func (f fStateOps) MarkFailed(_ context.Context, _ txrun.Tx, ids []string, reason string) (int, error) {
	for _, id := range ids {
		f.w.ops[id].Status, f.w.ops[id].FailReason = pc.OpFailed, reason
	}
	return len(ids), nil
}

type fTransfers struct {
	TransferRepo
	w *world
}

func (f fTransfers) Get(_ context.Context, id string) (*Transfer, error) {
	if t := f.w.transfers[id]; t != nil {
		c := *t
		c.ImportOpIDs, c.ForgetOpIDs = slices.Clone(t.ImportOpIDs), slices.Clone(t.ForgetOpIDs)
		return &c, nil
	}
	return nil, ErrNotFound
}

func (f fTransfers) List(_ context.Context, flt TransferFilter) ([]*Transfer, error) {
	var out []*Transfer
	for _, t := range f.w.transfers {
		if !flt.Active || transferActive(t) {
			c := *t
			out = append(out, &c)
		}
	}
	return out, nil
}

func (f fTransfers) Create(_ context.Context, _ txrun.Tx, t *Transfer) error {
	c := *t
	f.w.transfers[t.ID] = &c
	return nil
}

func (f fTransfers) Update(_ context.Context, _ txrun.Tx, t *Transfer) error {
	c := *t
	f.w.transfers[t.ID] = &c
	return nil
}

// ---------------------------------------------------------------------------
// 落账：带导入 / 移出的执行成功后接着提交确认计划（第 8、4、9 条）
// ---------------------------------------------------------------------------

// applyWithStateOps 布置一个「带导入的计划正在执行」的栈：返回执行类运行的标识。
func applyWithStateOps(w *world) string {
	s := w.addStack("s1", nil)
	s.ActiveRunID, s.ActivePlanID = "run-apply", "plan-1"
	w.plans["plan-1"] = &Plan{
		ID: "plan-1", StackID: "s1", RevisionID: "rev-s1", Status: pc.PlanApplying, Creator: "alice", BaseSerial: 1,
		StateOps: []pc.StateOp{{Kind: pc.OpImport, Address: "test_thing.a", ExternalID: "i-1"}},
	}
	w.ops["op-1"] = &StateOp{ID: "op-1", StackID: "s1", Kind: pc.OpImport, Address: "test_thing.a", Status: pc.OpPlanned, PlanID: "plan-1"}
	w.opOrder = []string{"op-1"}
	w.runs["run-apply"] = &Run{ID: "run-apply", StackID: "s1", AccountID: "acct", RevisionID: "rev-s1", PlanID: "plan-1", Kind: pc.RunApply, Creator: "alice"}
	return "run-apply"
}

func TestSettleOne_StateOpsApplySubmitsConfirmPlan(t *testing.T) {
	w := newWorld(t)
	k := w.kernel()
	runID := applyWithStateOps(w)
	w.finish(runID, pc.RunSucceeded, pc.OutcomeOK, nil)
	if err := w.settle(k, runID); err != nil {
		t.Fatalf("settle must commit, got %v", err)
	}
	confirm := w.lastRun()
	s := w.stacks["s1"]
	switch {
	case confirm.ID == runID || confirm.Kind != pc.RunPlan || confirm.Trigger != pc.TriggerConfirm:
		t.Fatalf("expected a confirm plan run, got %+v", confirm)
	case confirm.Creator != "alice":
		t.Fatalf("the confirm plan must inherit the applied plan's creator, got %q", confirm.Creator)
	case s.ActiveRunID != confirm.ID || s.ActivePlanID != "" || s.Status != pc.StackSynced:
		t.Fatalf("stack after settle: run=%q plan=%q status=%q", s.ActiveRunID, s.ActivePlanID, s.Status)
	case w.plans["plan-1"].Status != pc.PlanApplied || w.ops["op-1"].Status != pc.OpDone:
		t.Fatalf("plan %q op %q", w.plans["plan-1"].Status, w.ops["op-1"].Status)
	}
	// 确认计划算在申请人名下：申请人不能批准它。
	if err := checkPlanReview(&Plan{Status: pc.PlanPending, Creator: confirm.Creator}, 0, "alice"); !kerrIs(err, ErrApprovalForbidden) {
		t.Fatalf("the applicant must not review the confirm plan, got %v", err)
	}
}

// 确认计划提交不了（业务上的拒绝）不让落账失败：栈照常让出在途运行位。
func TestSettleOne_ConfirmPlanRefusedStillSettles(t *testing.T) {
	w := newWorld(t)
	k := w.kernel()
	runID := applyWithStateOps(w)
	w.pendingOpen["s1"] = true
	w.finish(runID, pc.RunSucceeded, pc.OutcomeOK, nil)
	if err := w.settle(k, runID); err != nil {
		t.Fatalf("a refused follow-up must not fail the settlement, got %v", err)
	}
	if s := w.stacks["s1"]; s.ActiveRunID != "" || s.ActivePlanID != "" || len(w.runOrder) != 0 {
		t.Fatalf("stack must be released without a follow-up run: run=%q plan=%q runs=%v", s.ActiveRunID, s.ActivePlanID, w.runOrder)
	}
}

// 最终状态有风险的执行失败：栈需要核对、计划记为失败，带上的状态操作放回待处理。
func TestSettleOne_StateAtRisk(t *testing.T) {
	w := newWorld(t)
	k := w.kernel()
	runID := applyWithStateOps(w)
	w.finish(runID, pc.RunFailed, pc.OutcomeErrored, nil).Result = &pc.RunResult{StateAtRisk: true}
	if err := w.settle(k, runID); err != nil {
		t.Fatal(err)
	}
	if s := w.stacks["s1"]; s.Status != pc.StackNeedsCheck || w.plans["plan-1"].Status != pc.PlanFailed || w.ops["op-1"].Status != pc.OpPending {
		t.Fatalf("stack %q plan %q op %q", s.Status, w.plans["plan-1"].Status, w.ops["op-1"].Status)
	}
}

// ---------------------------------------------------------------------------
// 提交运行：未采纳状态、迁出确认、派发的契约版本
// ---------------------------------------------------------------------------

func TestSubmit_PendingStateBlocksAllButCheck(t *testing.T) {
	w := newWorld(t)
	k := w.kernel()
	w.addStack("s1", nil)
	w.pendingOpen["s1"] = true
	uc := NewRunUsecase(k)
	if _, err := uc.SubmitPlan(context.Background(), "root", "s1", ""); !IsPendingStateOpen(err) {
		t.Fatalf("plan with an open pending state: %v", err)
	}
	if _, err := uc.SubmitDetach(context.Background(), "root", "s1", "s1"); !IsPendingStateOpen(err) {
		t.Fatalf("detach with an open pending state: %v", err)
	}
	if w.stacks["s1"].ActiveRunID != "" {
		t.Fatal("a refused submit must not claim the run slot")
	}
	if _, err := uc.SubmitCheck(context.Background(), "root", "s1"); err != nil {
		t.Fatalf("a read-only check must still be accepted: %v", err)
	}
}

func TestSubmitDetach_GateAndConfirm(t *testing.T) {
	w := newWorld(t)
	k := w.kernel()
	w.addStack("s1", nil)
	uc := NewRunUsecase(k)
	if _, err := uc.SubmitDetach(context.Background(), "root", "s1", "other"); !kerrIs(err, ErrConfirmMismatch) {
		t.Fatalf("detach must require the stack name, got %v", err)
	}
	run, err := uc.SubmitDetach(context.Background(), "root", "s1", "s1")
	if err != nil || run.Kind != pc.RunDetach || run.Contract != pc.ContractVersion {
		t.Fatalf("detach: %+v %v", run, err)
	}
	k.Config.Phase3Enabled = false
	if _, err := uc.SubmitDetach(context.Background(), "root", "s1", "s1"); !errors.Is(err, ErrFeatureDisabled) {
		t.Fatalf("detach with phase 3 disabled: %v", err)
	}
}

func TestLaunchOne_Contract(t *testing.T) {
	for _, tc := range []struct {
		name string
		ops  []pc.StateOp
		want int32
	}{
		{"plain", nil, pc.ContractVersion2},
		{"with state ops", []pc.StateOp{{Kind: pc.OpForget, Address: "test_thing.a"}}, pc.ContractVersion},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newWorld(t)
			k := w.kernel()
			s := w.addStack("s1", nil)
			s.ActivePlanID = "plan-1"
			w.plans["plan-1"] = &Plan{ID: "plan-1", StackID: "s1", RevisionID: "rev-s1", Status: pc.PlanApproved, BaseSerial: 1, StateOps: tc.ops}
			if err := w.launch(k, "plan-1"); err != nil {
				t.Fatal(err)
			}
			if run := w.lastRun(); run.Kind != pc.RunApply || run.Contract != tc.want {
				t.Fatalf("apply run contract = %d, want %d", run.Contract, tc.want)
			}
			if w.plans["plan-1"].Status != pc.PlanApplying {
				t.Fatalf("plan = %q", w.plans["plan-1"].Status)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// 拆分 / 合并：整条流程与各失败路径（第 11–14 条）
// ---------------------------------------------------------------------------

const tfThing = `resource "test_thing" "a" {}`

// transferWorld 源栈 src 的状态里有 test_thing.a（声明里已没有），目标栈 dst 声明了它（状态里没有）。
func transferWorld(t *testing.T) (*world, *Kernel) {
	w := newWorld(t)
	w.addStack("src", map[string]string{"main.tf": ""})
	w.addStack("dst", map[string]string{"main.tf": tfThing})
	w.stateIDs["src"]["test_thing.a"] = "i-1"
	return w, w.kernel()
}

func startTransfer(t *testing.T, w *world, k *Kernel) *Transfer {
	t.Helper()
	tr, err := NewTransferUsecase(k).Create(context.Background(), "root", TransferInput{
		SourceStackID: "src", TargetStackID: "dst", Items: []TransferInputItem{{Source: "test_thing.a", Target: "test_thing.a"}},
	})
	if err != nil {
		t.Fatalf("create transfer: %v", err)
	}
	return tr
}

func stateChange(action string) *pc.ChangeSet {
	return &pc.ChangeSet{Resources: []pc.ResourceChange{{Address: "test_thing.a", Type: "test_thing", Action: action}}}
}

// step 结束当前运行并落账。
func step(t *testing.T, w *world, k *Kernel, status, outcome string, cs *pc.ChangeSet) {
	t.Helper()
	run := w.lastRun()
	w.finish(run.ID, status, outcome, cs)
	if err := w.settle(k, run.ID); err != nil {
		t.Fatalf("settle %s run %s: %v", run.Kind, run.ID, err)
	}
}

func TestTransfer_FullFlow(t *testing.T) {
	w, k := transferWorld(t)
	tr := startTransfer(t, w, k)
	if w.stacks["src"].TransferID != tr.ID || w.stacks["dst"].TransferID != tr.ID {
		t.Fatal("both stacks must be marked as transferring from the start")
	}
	// 迁移中的源栈不接受普通计划（导入期间资源同时在两个栈的状态里）。
	if _, err := NewRunUsecase(k).SubmitPlan(context.Background(), "root", "src", ""); !kerrIs(err, ErrStackBusy) {
		t.Fatalf("plan on the source stack during a transfer: %v", err)
	}

	// 目标栈：计划（导入）→ 自动批准 → 执行 → 确认。
	step(t, w, k, pc.RunSucceeded, pc.OutcomeOK, stateChange(pc.ActionImport))
	planID := w.transfers[tr.ID].CurrentPlanID
	if w.transfers[tr.ID].Step != StepApplyImport || w.plans[planID].Status != pc.PlanApproved {
		t.Fatalf("after plan_import: step=%q plan=%v", w.transfers[tr.ID].Step, w.plans[planID])
	}
	if got := w.opsOf("dst", pc.OpPlanned); len(got) != 1 {
		t.Fatalf("an approved plan must keep its state operations planned, got %d", len(got))
	}
	if err := w.launch(k, planID); err != nil {
		t.Fatal(err)
	}
	if run := w.lastRun(); run.Kind != pc.RunApply || run.Contract != pc.ContractVersion {
		t.Fatalf("apply run: %+v", run)
	}
	step(t, w, k, pc.RunSucceeded, pc.OutcomeOK, nil)
	if got := w.transfers[tr.ID]; got.Step != StepVerifyImport || w.lastRun().Kind != pc.RunPlan || w.lastRun().StackID != "dst" {
		t.Fatalf("the apply step must advance to verify_import, got step=%q status=%q reason=%q", got.Step, got.Status, got.FailReason)
	}
	step(t, w, k, pc.RunSucceeded, pc.OutcomeNoChanges, nil)

	// 源栈：计划（移出）→ 自动批准 → 执行 → 确认。
	if got := w.transfers[tr.ID]; got.Status != TransferForgetting || got.Step != StepPlanForget || w.lastRun().StackID != "src" {
		t.Fatalf("after verify_import: %+v", got)
	}
	step(t, w, k, pc.RunSucceeded, pc.OutcomeOK, stateChange(pc.ActionForget))
	if err := w.launch(k, w.transfers[tr.ID].CurrentPlanID); err != nil {
		t.Fatal(err)
	}
	step(t, w, k, pc.RunSucceeded, pc.OutcomeOK, nil)
	step(t, w, k, pc.RunSucceeded, pc.OutcomeNoChanges, nil)

	got := w.transfers[tr.ID]
	if got.Status != TransferDone || w.stacks["src"].TransferID != "" || w.stacks["dst"].TransferID != "" {
		t.Fatalf("transfer %q (%s), src=%q dst=%q", got.Status, got.FailReason, w.stacks["src"].TransferID, w.stacks["dst"].TransferID)
	}
	for _, id := range []string{"src", "dst"} {
		if s := w.stacks[id]; s.Status != pc.StackSynced || s.ActiveRunID != "" || s.ActivePlanID != "" {
			t.Fatalf("stack %s after the transfer: %+v", id, s)
		}
		if done := w.opsOf(id, pc.OpDone); len(done) != 1 {
			t.Fatalf("stack %s: want one done state operation, got %d", id, len(done))
		}
	}
}

// 计划里有导入之外的变更：不自动批准，迁移失败，计划作废，登记的清单删除，两个栈让出迁移标记。
func TestTransfer_PlanNotStateOnlyFails(t *testing.T) {
	w, k := transferWorld(t)
	tr := startTransfer(t, w, k)
	cs := stateChange(pc.ActionImport)
	cs.Resources = append(cs.Resources, pc.ResourceChange{Address: "test_thing.b", Type: "test_thing", Action: pc.ActionCreate})
	step(t, w, k, pc.RunSucceeded, pc.OutcomeOK, cs)

	got := w.transfers[tr.ID]
	plan := w.planOf(w.runOrder[0])
	switch {
	case got.Status != TransferFailed || !strings.Contains(got.FailReason, "导入 / 移出之外的变更"):
		t.Fatalf("transfer %q: %s", got.Status, got.FailReason)
	case plan == nil || plan.Status != pc.PlanVoid:
		t.Fatalf("the plan must be voided, got %+v", plan)
	case len(w.opsOf("dst", "")) != 0:
		t.Fatalf("the transfer's state operations must be removed, got %d", len(w.opsOf("dst", "")))
	case w.stacks["src"].TransferID != "" || w.stacks["dst"].TransferID != "" || w.stacks["dst"].ActivePlanID != "":
		t.Fatal("both stacks must be released")
	case w.stacks["src"].Status != pc.StackNeedsCheck || w.stacks["dst"].Status != pc.StackNeedsCheck:
		t.Fatalf("stacks must need a check: src=%q dst=%q", w.stacks["src"].Status, w.stacks["dst"].Status)
	}
}

// 提交下一步被业务规则拒绝：迁移失败，落账照常提交。
func TestTransfer_NextStepRefusedFailsTransfer(t *testing.T) {
	w, k := transferWorld(t)
	tr := startTransfer(t, w, k)
	step(t, w, k, pc.RunSucceeded, pc.OutcomeOK, stateChange(pc.ActionImport))
	if err := w.launch(k, w.transfers[tr.ID].CurrentPlanID); err != nil {
		t.Fatal(err)
	}
	step(t, w, k, pc.RunSucceeded, pc.OutcomeOK, nil)
	w.pendingOpen["src"] = true // 源栈此刻提交不了计划
	step(t, w, k, pc.RunSucceeded, pc.OutcomeNoChanges, nil)

	got := w.transfers[tr.ID]
	if got.Status != TransferFailed || !strings.Contains(got.FailReason, "移出计划提交不了") {
		t.Fatalf("transfer %q: %s", got.Status, got.FailReason)
	}
	if len(w.opsOf("src", "")) != 0 || w.stacks["src"].TransferID != "" || w.stacks["dst"].TransferID != "" || w.stacks["dst"].ActiveRunID != "" {
		t.Fatalf("stacks must be released and the forget operations removed: src=%+v dst=%+v", w.stacks["src"], w.stacks["dst"])
	}
}

// 另一个栈此刻被锁着：整笔落账回滚重试（返回可辨认的错误），不当业务失败吞掉。
func TestTransfer_OtherStackLockedRetries(t *testing.T) {
	w, k := transferWorld(t)
	tr := startTransfer(t, w, k)
	step(t, w, k, pc.RunSucceeded, pc.OutcomeOK, stateChange(pc.ActionImport))
	if err := w.launch(k, w.transfers[tr.ID].CurrentPlanID); err != nil {
		t.Fatal(err)
	}
	step(t, w, k, pc.RunSucceeded, pc.OutcomeOK, nil)
	w.locked["src"] = true
	run := w.lastRun()
	w.finish(run.ID, pc.RunSucceeded, pc.OutcomeNoChanges, nil)
	if err := w.settle(k, run.ID); !IsStackLocked(err) || isBusinessError(err) {
		t.Fatalf("want a retryable lock error, got %v", err)
	}
}

// 已自动批准的计划被撤回：迁移随之失败，两个栈让出迁移标记。
func TestTransfer_PlanWithdrawnFailsTransfer(t *testing.T) {
	w, k := transferWorld(t)
	tr := startTransfer(t, w, k)
	step(t, w, k, pc.RunSucceeded, pc.OutcomeOK, stateChange(pc.ActionImport))
	planID := w.transfers[tr.ID].CurrentPlanID
	if _, err := NewPlanUsecase(k).Withdraw(context.Background(), "root", planID, true); err != nil {
		t.Fatalf("withdraw: %v", err)
	}
	got := w.transfers[tr.ID]
	if got.Status != TransferFailed || w.stacks["src"].TransferID != "" || w.stacks["dst"].TransferID != "" {
		t.Fatalf("transfer %q, src=%q dst=%q", got.Status, w.stacks["src"].TransferID, w.stacks["dst"].TransferID)
	}
	if len(w.opsOf("dst", "")) != 0 {
		t.Fatal("the released state operations of the transfer must be removed")
	}
}

func TestTransfer_Abort(t *testing.T) {
	w, k := transferWorld(t)
	tr := startTransfer(t, w, k)
	uc := NewTransferUsecase(k)
	// 计划类运行在途：不能终止。
	if _, err := uc.Abort(context.Background(), "root", tr.ID, "stuck"); !kerrIs(err, ErrStackBusy) {
		t.Fatalf("abort with a run in progress: %v", err)
	}
	step(t, w, k, pc.RunSucceeded, pc.OutcomeOK, stateChange(pc.ActionImport))
	if _, err := uc.Abort(context.Background(), "root", tr.ID, " "); !kerrIs(err, ErrInvalid) {
		t.Fatalf("abort without a reason: %v", err)
	}
	got, err := uc.Abort(context.Background(), "root", tr.ID, "stuck")
	if err != nil {
		t.Fatalf("abort: %v", err)
	}
	if got.Status != TransferFailed || !strings.Contains(got.FailReason, "人工终止：stuck") {
		t.Fatalf("transfer %q: %s", got.Status, got.FailReason)
	}
	if w.stacks["src"].TransferID != "" || w.stacks["dst"].TransferID != "" || w.stacks["dst"].ActivePlanID != "" || len(w.opsOf("dst", "")) != 0 {
		t.Fatal("abort must release both stacks, void the plan and remove the transfer's state operations")
	}
	if _, err := uc.Abort(context.Background(), "root", tr.ID, "again"); !kerrIs(err, ErrStackState) {
		t.Fatalf("abort of a finished transfer: %v", err)
	}
}

// 终止属于收尾：关掉三期开关之后，在途的迁移仍然要能终止（发起则被开关挡住）。
func TestTransfer_AbortIgnoresPhase3Switch(t *testing.T) {
	w, k := transferWorld(t)
	tr := startTransfer(t, w, k)
	step(t, w, k, pc.RunSucceeded, pc.OutcomeOK, stateChange(pc.ActionImport))
	k.Config.Phase3Enabled = false
	got, err := NewTransferUsecase(k).Abort(context.Background(), "root", tr.ID, "switch turned off")
	if err != nil {
		t.Fatalf("abort with phase 3 disabled: %v", err)
	}
	if got.Status != TransferFailed || w.stacks["src"].TransferID != "" || w.stacks["dst"].TransferID != "" {
		t.Fatalf("transfer %q must be failed and both stacks released", got.Status)
	}
}

// 从孤儿资源导入：按用户限次（与状态导出同一个配置值、各算各的），限次、登记、留痕在同一个事务里。
func TestStateOps_ImportOrphanQuota(t *testing.T) {
	ctx := context.Background()
	setup := func(t *testing.T) (*world, *Kernel) {
		w := newWorld(t)
		w.addStack("s1", map[string]string{"main.tf": tfThing})
		w.drifts["d1"] = &Drift{ID: "d1", StackID: "s1", Kind: pc.DriftOrphan, Address: "test_thing.a", ResourceType: "test_thing", ExternalID: "i-9"}
		return w, w.kernel()
	}
	t.Run("under the limit: recorded as import_orphan after the user's lock", func(t *testing.T) {
		w, k := setup(t)
		counts := &fExports{n: int(k.Config.ExportRatePerHour) - 1}
		op, err := NewStateOpUsecase(k, counts).ImportOrphan(ctx, "root", "s1", "d1")
		if err != nil || op == nil || op.Source != pc.OpSourceOrphan || op.ExternalID != "i-9" || op.DriftID != "d1" {
			t.Fatalf("op=%+v err=%v", op, err)
		}
		if counts.action != actImportOrphan || counts.window != exportWindow {
			t.Fatalf("counted action %q over %s", counts.action, counts.window)
		}
		if len(w.execs) != 2 || !strings.Contains(w.execs[0], "pg_advisory_xact_lock") || !strings.Contains(w.execs[1], "audit_event") {
			t.Fatalf("statements: %q", w.execs)
		}
	})
	t.Run("over the limit: 429, nothing registered or recorded", func(t *testing.T) {
		w, k := setup(t)
		counts := &fExports{n: int(k.Config.ExportRatePerHour)}
		_, err := NewStateOpUsecase(k, counts).ImportOrphan(ctx, "root", "s1", "d1")
		if !kerrIs(err, ErrRateLimited) {
			t.Fatalf("got %v", err)
		}
		if len(w.ops) != 0 || len(w.execs) != 1 {
			t.Fatalf("ops=%d statements=%q", len(w.ops), w.execs)
		}
	})
	t.Run("a manual import is not limited", func(t *testing.T) {
		w, k := setup(t)
		counts := &fExports{n: int(k.Config.ExportRatePerHour)}
		in := StateOpInput{Address: "test_thing.a", ExternalID: "i-9"}
		if _, err := NewStateOpUsecase(k, counts).AddImport(ctx, "root", "s1", in, ""); err != nil {
			t.Fatalf("got %v", err)
		}
		if counts.action != "" || len(w.execs) != 1 {
			t.Fatalf("a manual import must not touch the quota: action=%q statements=%q", counts.action, w.execs)
		}
	})
}

func TestTransfer_CreateGuards(t *testing.T) {
	in := TransferInput{SourceStackID: "src", TargetStackID: "dst", Items: []TransferInputItem{{Source: "test_thing.a", Target: "test_thing.a"}}}
	t.Run("phase 3 disabled", func(t *testing.T) {
		w, k := transferWorld(t)
		k.Config.Phase3Enabled = false
		if _, err := NewTransferUsecase(k).Create(context.Background(), "root", in); !errors.Is(err, ErrFeatureDisabled) {
			t.Fatalf("got %v", err)
		}
		if len(w.transfers) != 0 {
			t.Fatal("nothing must be written")
		}
	})
	t.Run("pending state operations", func(t *testing.T) {
		w, k := transferWorld(t)
		w.ops["x"] = &StateOp{ID: "x", StackID: "dst", Kind: pc.OpImport, Address: "test_thing.z", Status: pc.OpPending}
		w.opOrder = []string{"x"}
		if _, err := NewTransferUsecase(k).Create(context.Background(), "root", in); !kerrIs(err, ErrStackBusy) {
			t.Fatalf("got %v", err)
		}
	})
	t.Run("open pending state", func(t *testing.T) {
		w, k := transferWorld(t)
		w.pendingOpen["src"] = true
		if _, err := NewTransferUsecase(k).Create(context.Background(), "root", in); !IsPendingStateOpen(err) {
			t.Fatalf("got %v", err)
		}
	})
}

// 声明恢复时进行中的迁移一并失败（没有持有栈行锁：等锁而不是 NOWAIT）。
func TestFailActiveTransfers(t *testing.T) {
	w, k := transferWorld(t)
	tr := startTransfer(t, w, k)
	w.locked["src"], w.locked["dst"] = true, true // 只影响 LockNoWait
	n, err := k.failActiveTransfers(context.Background(), fTx{w: w}, "声明了灾难恢复")
	if err != nil || n != 1 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if w.transfers[tr.ID].Status != TransferFailed || w.stacks["src"].TransferID != "" || w.stacks["dst"].TransferID != "" {
		t.Fatalf("transfer %q", w.transfers[tr.ID].Status)
	}
}

// ---------------------------------------------------------------------------
// 状态操作清单的登记与删除（第 20、22 条）
// ---------------------------------------------------------------------------

func TestStateOps_BusyStackAndGate(t *testing.T) {
	w := newWorld(t)
	k := w.kernel()
	s := w.addStack("s1", nil)
	uc := NewStateOpUsecase(k, nil)
	w.ops["op"] = &StateOp{ID: "op", StackID: "s1", Kind: pc.OpForget, Address: "test_thing.a", Status: pc.OpPending}

	s.ActiveRunID = "run"
	if _, err := uc.AddForget(context.Background(), "root", "s1", "test_thing.a", "s1", ""); !kerrIs(err, ErrStackBusy) {
		t.Fatalf("add with a run in progress: %v", err)
	}
	if err := uc.Delete(context.Background(), "root", "s1", "op"); !kerrIs(err, ErrStackBusy) {
		t.Fatalf("delete with a run in progress: %v", err)
	}
	s.ActiveRunID, s.ActivePlanID = "", "plan"
	if err := uc.Delete(context.Background(), "root", "s1", "op"); !kerrIs(err, ErrStackBusy) {
		t.Fatalf("delete with an open plan: %v", err)
	}
	s.ActivePlanID = ""
	k.Config.Phase3Enabled = false
	if _, err := uc.AddForget(context.Background(), "root", "s1", "test_thing.a", "s1", ""); !errors.Is(err, ErrFeatureDisabled) {
		t.Fatalf("add with phase 3 disabled: %v", err)
	}
	// 关掉开关之后留下的清单仍然能清理。
	if err := uc.Delete(context.Background(), "root", "s1", "op"); err != nil || w.ops["op"] != nil {
		t.Fatalf("delete with phase 3 disabled: %v", err)
	}
}

// ---------------------------------------------------------------------------
// 模板校验运行的可见性与撤销（第 21 条）
// ---------------------------------------------------------------------------

func TestValidateRun_VisibilityAndCancel(t *testing.T) {
	w := newWorld(t)
	k := w.kernel()
	w.runs["v"] = &Run{ID: "v", Kind: pc.RunValidate, TemplateVersionID: "ver", Status: pc.RunQueued}
	uc := NewRunUsecase(k)

	allowed := false
	k.TemplateGate = func(context.Context, string) (bool, error) { return allowed, nil }
	if _, err := uc.Get(context.Background(), "root", "v"); !kerrIs(err, ErrNotFound) {
		t.Fatalf("a validate run must be hidden without the template permission, got %v", err)
	}
	if err := uc.Cancel(context.Background(), "root", "v"); !kerrIs(err, ErrNotFound) {
		t.Fatalf("cancel without the template permission: %v", err)
	}
	allowed = true
	if run, err := uc.Get(context.Background(), "root", "v"); err != nil || run.ID != "v" {
		t.Fatalf("get: %v", err)
	}
	// 撤销不查栈（没有栈）：排队中的可以撤销。
	if err := uc.Cancel(context.Background(), "root", "v"); err != nil || w.runs["v"].Status != pc.RunCanceled {
		t.Fatalf("cancel: %v, status %q", err, w.runs["v"].Status)
	}
	k.TemplateGate = func(context.Context, string) (bool, error) { return true, errors.New("authz down") }
	if _, err := uc.Get(context.Background(), "root", "v"); !kerrIs(err, ErrNotFound) {
		t.Fatalf("a failed permission check is treated as not permitted, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// 栈的删除与跨栈引用在迁移中被拦（第 5 条）；状态恢复申请遇到未采纳状态被拦（第 3 条）
// ---------------------------------------------------------------------------

type fGraph struct{ ReferenceRepo }

func (fGraph) LockGraph(context.Context, txrun.Tx) error { return nil }

func TestStackWritesBlockedDuringTransfer(t *testing.T) {
	w := newWorld(t)
	k := w.kernel()
	k.References = fGraph{}
	w.addStack("s1", nil).TransferID = "tr"
	uc := NewStackUsecase(k)
	if err := uc.Delete(context.Background(), "root", "s1"); !kerrIs(err, ErrStackBusy) {
		t.Fatalf("delete during a transfer: %v", err)
	}
	if _, err := uc.SetReferences(context.Background(), "root", "s1", nil); !kerrIs(err, ErrStackBusy) {
		t.Fatalf("set references during a transfer: %v", err)
	}
}

func TestRestoreRequest_PendingStateOpen(t *testing.T) {
	w := newWorld(t)
	k := w.kernel()
	w.addStack("s1", nil).StateSerial = 3
	w.pendingOpen["s1"] = true
	if _, err := NewStateRestoreUsecase(k).Request(context.Background(), "root", "s1", 1, "roll back"); !IsPendingStateOpen(err) {
		t.Fatalf("restore request with an open pending state: %v", err)
	}
}

// 派发前复核平台的 provider 来源清单：计划批准之后清单收紧，清单之外的计划作废而不执行；清单之内的照常派发。
func TestLaunchOne_ProviderSources(t *testing.T) {
	for _, tc := range []struct {
		name    string
		sources []string
		status  string
	}{
		{"still allowed", []string{"registry.opentofu.org/aliyun"}, pc.PlanApplying},
		{"no longer allowed", []string{"registry.opentofu.org/hashicorp"}, pc.PlanVoid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newWorld(t)
			k := w.kernel()
			k.Config.ProviderSources = tc.sources
			s := w.addStack("s1", nil)
			s.ActivePlanID = "plan-1"
			w.plans["plan-1"] = &Plan{ID: "plan-1", StackID: "s1", RevisionID: "rev-s1", Status: pc.PlanApproved, BaseSerial: 1}
			if err := w.launch(k, "plan-1"); err != nil {
				t.Fatal(err)
			}
			p := w.plans["plan-1"]
			if p.Status != tc.status {
				t.Fatalf("plan status = %q (%s), want %q", p.Status, p.VoidReason, tc.status)
			}
			if voided := tc.status == pc.PlanVoid; voided != (len(w.runOrder) == 0) || voided != strings.Contains(p.VoidReason, "provider") {
				t.Fatalf("runs = %d, void reason = %q", len(w.runOrder), p.VoidReason)
			}
		})
	}
}

// 登记移出返回刚登记的那一条（接口要把它带回页面）。
func TestStateOps_AddForgetReturnsOp(t *testing.T) {
	w := newWorld(t)
	k := w.kernel()
	w.addStack("s1", nil)
	w.stateIDs["s1"]["test_thing.a"] = "x-1"
	op, err := NewStateOpUsecase(k, nil).AddForget(context.Background(), "root", "s1", " test_thing.a ", "s1", "")
	if err != nil || op == nil || op.Kind != pc.OpForget || op.Address != "test_thing.a" || op.Status != pc.OpPending {
		t.Fatalf("forget: %+v %v", op, err)
	}
}
