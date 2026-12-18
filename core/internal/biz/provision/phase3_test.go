package biz

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// ---------------------------------------------------------------------------
// 纯判定
// ---------------------------------------------------------------------------

// 会写状态的运行失败且最终状态有风险：栈需要核对，执行的计划记为失败；不写状态的运行、成功的运行不受影响。
func TestSettle_StateAtRisk(t *testing.T) {
	base := settleFacts{StackStatus: pc.StackSynced, StateSerial: 3, Status: pc.RunFailed, StateAtRisk: true}
	for _, tc := range []struct {
		name      string
		mutate    func(*settleFacts)
		wantStack string
		wantPlan  string
	}{
		{"apply failed before touching the cloud", func(f *settleFacts) { f.Kind, f.Outcome = pc.RunApply, pc.OutcomeStale }, pc.StackNeedsCheck, pc.PlanFailed},
		{"apply failed half way", func(f *settleFacts) { f.Kind, f.Applied = pc.RunApply, true }, pc.StackNeedsCheck, pc.PlanFailed},
		{"sync failed", func(f *settleFacts) { f.Kind, f.StackStatus = pc.RunSync, pc.StackDrifted }, pc.StackNeedsCheck, ""},
		{"detach failed", func(f *settleFacts) { f.Kind = pc.RunDetach }, pc.StackNeedsCheck, ""},
		{"plan failed does not write state", func(f *settleFacts) { f.Kind = pc.RunPlan }, "", ""},
		{"check failed does not write state", func(f *settleFacts) { f.Kind = pc.RunCheck }, "", ""},
		{"apply succeeded", func(f *settleFacts) { f.Kind, f.Status, f.Outcome = pc.RunApply, pc.RunSucceeded, pc.OutcomeOK }, "", pc.PlanApplied},
		{"not at risk keeps the ordinary rule", func(f *settleFacts) { f.Kind, f.Applied, f.StateAtRisk = pc.RunApply, true, false }, pc.StackPartial, pc.PlanFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := base
			tc.mutate(&f)
			r := settle(f)
			if r.StackStatus != tc.wantStack || r.ApplyPlanStatus != tc.wantPlan {
				t.Fatalf("stack %q plan %q, want %q %q", r.StackStatus, r.ApplyPlanStatus, tc.wantStack, tc.wantPlan)
			}
			if tc.wantPlan == pc.PlanFailed && r.VoidReason != "" {
				t.Fatalf("a failed plan carries no void reason, got %q", r.VoidReason)
			}
		})
	}
}

// 迁入状态之后栈是「部分完成」：确认计划以「没有变更」结束即回到「已同步」，读到差异即「漂移待处理」。
func TestSettle_ConfirmPlanAfterImport(t *testing.T) {
	f := settleFacts{Kind: pc.RunPlan, Status: pc.RunSucceeded, Outcome: pc.OutcomeNoChanges, StackStatus: pc.StackPartial, StateSerial: 1}
	if r := settle(f); r.StackStatus != pc.StackSynced || r.Plan != planNoChanges {
		t.Fatalf("no changes: %+v", r)
	}
	f.Outcome = pc.OutcomeDrifted
	if r := settle(f); r.StackStatus != pc.StackDrifted {
		t.Fatalf("drifted: %+v", r)
	}
	f.Outcome = pc.OutcomeOK
	if r := settle(f); r.StackStatus != "" || r.Plan != planCreate {
		t.Fatalf("changes: %+v", r)
	}
}

func TestStackPatchApplyTo(t *testing.T) {
	now := time.Now()
	s := &Stack{
		Status: pc.StackSynced, ActiveRunID: "run", ActivePlanID: "plan", UnknownRunID: "unk", CurrentRevisionID: "rev1",
		TransferID: "tr", RecoveryEpoch: 1, RecoveryPending: true, Tier: pc.TierStrict, CheckRequestTime: &now, CheckRequestCause: "cmdb",
	}
	StackPatch{
		Status: ptr(pc.StackPartial), ActiveRun: ptr(""), ActivePlan: ptr(""), UnknownRun: ptr(""), CurrentRevision: ptr("rev2"),
		TransferID: ptr(""), RecoveryEpoch: ptr(int32(2)), Tier: ptr(pc.TierStandard), ClearCheckRequest: true,
	}.applyTo(s)
	want := Stack{Status: pc.StackPartial, CurrentRevisionID: "rev2", RecoveryEpoch: 2, Tier: pc.TierStandard}
	if *s != want {
		t.Fatalf("got %+v", *s)
	}
	// 没给的项不动。
	s2 := &Stack{Status: pc.StackSynced, ActiveRunID: "run", ActivePlanID: "plan"}
	StackPatch{ActiveRun: ptr("")}.applyTo(s2)
	if s2.ActiveRunID != "" || s2.ActivePlanID != "plan" || s2.Status != pc.StackSynced {
		t.Fatalf("got %+v", *s2)
	}
}

func TestErrorClassification(t *testing.T) {
	locked := StackLocked("s1")
	for _, tc := range []struct {
		name               string
		err                error
		business, isLocked bool
	}{
		{"nil", nil, false, false},
		{"stack busy", detail(ErrStackBusy, "busy"), true, false},
		{"pending state", ErrPendingStateOpen, true, false},
		{"wrapped refusal", fmt.Errorf("submit: %w", ErrStackState), true, false},
		{"plane unavailable is a fault", ErrPlaneUnavailable, false, false},
		{"plain error is a fault", errors.New("connection reset"), false, false},
		{"lock not available is retried, not swallowed", locked, false, true},
		{"wrapped lock error", fmt.Errorf("settle: %w", locked), false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := isBusinessError(tc.err); got != tc.business {
				t.Fatalf("isBusinessError = %v", got)
			}
			if got := IsStackLocked(tc.err); got != tc.isLocked {
				t.Fatalf("IsStackLocked = %v", got)
			}
		})
	}
	// 对外仍是一条 409 的「栈忙」。
	if !kerrIs(locked, ErrStackBusy) {
		t.Fatal("a lock error must surface as PROVISION_STACK_BUSY")
	}
	if !IsPendingStateOpen(ErrPendingStateOpen) || IsPendingStateOpen(detail(ErrStackState, "the stack is drifted")) || IsPendingStateOpen(nil) {
		t.Fatal("IsPendingStateOpen must only match the pending-state refusal")
	}
	if kerrIs(ErrPendingStateOpen, ErrStackState) || ErrPendingStateOpen.Code != 409 || ErrPendingStateOpen.Reason != "PROVISION_PENDING_STATE_OPEN" {
		t.Fatalf("the pending-state refusal has its own reason (409 PROVISION_PENDING_STATE_OPEN), got %v", ErrPendingStateOpen)
	}
	if kerrIs(ErrFeatureDisabled, ErrForbidden) || ErrFeatureDisabled.Code != 403 || ErrFeatureDisabled.Reason != "PROVISION_FEATURE_DISABLED" {
		t.Fatalf("the feature switch refusal has its own reason (403 PROVISION_FEATURE_DISABLED), got %v", ErrFeatureDisabled)
	}
	if !isRefusal(ErrPendingStateOpen) {
		t.Fatal("the pending-state refusal is still a refusal for the background check loop")
	}
}

func TestPlanTakesStateOps(t *testing.T) {
	for status, want := range map[string]bool{
		pc.PlanPending: true, pc.PlanNoChanges: true, pc.PlanBlocked: false, pc.PlanVoid: false,
	} {
		if got := planTakesStateOps(status); got != want {
			t.Errorf("planTakesStateOps(%q) = %v", status, got)
		}
	}
}

func TestStateOpsEditable(t *testing.T) {
	for _, tc := range []struct {
		name string
		s    Stack
		busy bool
	}{
		{"idle", Stack{}, false},
		{"transferring", Stack{TransferID: "t"}, true},
		{"run in progress", Stack{ActiveRunID: "r"}, true},
		{"open plan", Stack{ActivePlanID: "p"}, true},
	} {
		if err := stateOpsEditable(&tc.s); kerrIs(err, ErrStackBusy) != tc.busy {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
}

func transferOf(status string) *Transfer {
	return &Transfer{
		ID: "t", SourceStackID: "src", TargetStackID: "dst", Status: status,
		Items: []TransferItem{{Source: "test_thing.old", Target: "test_thing.a"}, {Source: "test_thing.x[0]", Target: "test_thing.b"}},
	}
}

func TestTransferPlanProblem(t *testing.T) {
	imports := func() *Plan {
		return &Plan{
			Status: pc.PlanPending,
			ChangeSet: cs(
				pc.ResourceChange{Address: "test_thing.a", Action: pc.ActionImport},
				pc.ResourceChange{Address: "test_thing.b", Action: pc.ActionImport}),
			StateOps: []pc.StateOp{{Kind: pc.OpImport, Address: "test_thing.a"}, {Kind: pc.OpImport, Address: "test_thing.b"}},
		}
	}
	for _, tc := range []struct {
		name   string
		status string
		mutate func(*Plan)
		ok     bool
	}{
		{"exact imports", TransferImporting, func(*Plan) {}, true},
		{"exact forgets", TransferForgetting, func(p *Plan) {
			p.ChangeSet = cs(
				pc.ResourceChange{Address: "test_thing.old", Action: pc.ActionForget},
				pc.ResourceChange{Address: "test_thing.x[0]", Action: pc.ActionForget})
			p.StateOps = []pc.StateOp{{Kind: pc.OpForget, Address: "test_thing.old"}, {Kind: pc.OpForget, Address: "test_thing.x[0]"}}
		}, true},
		{"imports offered in the forget phase", TransferForgetting, func(*Plan) {}, false},
		{"extra create", TransferImporting, func(p *Plan) {
			p.ChangeSet.Resources = append(p.ChangeSet.Resources, pc.ResourceChange{Address: "test_thing.c", Action: pc.ActionCreate})
		}, false},
		{"extra update replaces an import", TransferImporting, func(p *Plan) { p.ChangeSet.Resources[1].Action = pc.ActionUpdate }, false},
		{"extra delete", TransferImporting, func(p *Plan) {
			p.ChangeSet.Resources = append(p.ChangeSet.Resources, pc.ResourceChange{Address: "test_thing.c", Action: pc.ActionDelete})
		}, false},
		{"extra move only touches the state but is not the transfer's", TransferImporting, func(p *Plan) {
			p.ChangeSet.Resources = append(p.ChangeSet.Resources, pc.ResourceChange{Address: "test_thing.c", PreviousAddress: "test_thing.d", Action: pc.ActionMove})
		}, false},
		{"one import missing", TransferImporting, func(p *Plan) { p.ChangeSet.Resources = p.ChangeSet.Resources[:1] }, false},
		{"import of another address", TransferImporting, func(p *Plan) { p.ChangeSet.Resources[1].Address = "test_thing.z" }, false},
		{"snapshot differs", TransferImporting, func(p *Plan) { p.StateOps[1].Address = "test_thing.z" }, false},
		{"snapshot missing", TransferImporting, func(p *Plan) { p.StateOps = nil }, false},
		{"empty change set", TransferImporting, func(p *Plan) { p.ChangeSet = cs() }, false},
		{"nil change set", TransferImporting, func(p *Plan) { p.ChangeSet = nil }, false},
		{"elevated", TransferImporting, func(p *Plan) { p.Elevated = true }, false},
		{"destroy plan", TransferImporting, func(p *Plan) { p.Destroy = true }, false},
		{"not pending", TransferImporting, func(p *Plan) { p.Status = pc.PlanBlocked }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := imports()
			tc.mutate(p)
			if problem := transferPlanProblem(transferOf(tc.status), p); (problem == "") != tc.ok {
				t.Fatalf("problem = %q", problem)
			}
		})
	}
	if problem := transferPlanProblem(transferOf(TransferImporting), nil); problem == "" {
		t.Fatal("a missing plan cannot be approved")
	}
}

func TestIsStepRun(t *testing.T) {
	tr := transferOf(TransferImporting)
	tr.Step, tr.CurrentRunID = StepPlanImport, "plan-run"
	if !isStepRun(tr, &Run{ID: "plan-run", StackID: "dst"}, nil) || isStepRun(tr, &Run{ID: "other", StackID: "dst"}, nil) ||
		isStepRun(tr, &Run{ID: "plan-run", StackID: "src"}, nil) {
		t.Fatal("the plan step waits for its own plan run on the target stack")
	}
	// 执行步骤：current_run_id 仍是计划类运行；执行类运行按它执行的计划认。
	tr.Step, tr.CurrentPlanID = StepApplyImport, "plan"
	apply := &Run{ID: "apply-run", StackID: "dst", Kind: pc.RunApply}
	if !isStepRun(tr, apply, &Plan{ID: "plan"}) || isStepRun(tr, apply, &Plan{ID: "other"}) || isStepRun(tr, apply, nil) {
		t.Fatal("the apply step is matched by the plan it executes")
	}
	tr.Status, tr.Step = TransferForgetting, StepApplyForget
	if isStepRun(tr, apply, &Plan{ID: "plan"}) {
		t.Fatal("the forget phase runs on the source stack")
	}
	tr.Status = TransferFailed
	if isStepRun(tr, &Run{ID: "apply-run", StackID: "src"}, &Plan{ID: "plan"}) {
		t.Fatal("a finished transfer is not advanced")
	}
}

func TestClassifyRound_Apply(t *testing.T) {
	run := &Run{Status: pc.RunSucceeded}
	if r := classifyRound(StepApplyImport, run, settleResult{ApplyPlanStatus: pc.PlanApplied}, nil); !r.done {
		t.Fatalf("an applied plan completes the step: %+v", r)
	}
	if r := classifyRound(StepApplyForget, run, settleResult{ApplyPlanStatus: pc.PlanVoid, VoidReason: "状态在计划之后变过"}, nil); r.done ||
		!strings.Contains(r.reason, "状态在计划之后变过") {
		t.Fatalf("a voided plan fails the step with its reason: %+v", r)
	}
	if r := classifyRound(StepApplyImport, &Run{Status: pc.RunFailed, Error: "boom"}, settleResult{ApplyPlanStatus: pc.PlanFailed}, nil); r.done ||
		!strings.Contains(r.reason, "boom") {
		t.Fatalf("a failed plan fails the step: %+v", r)
	}
}

func TestCheckTransferAbort(t *testing.T) {
	idle, busy := &Stack{Name: "a"}, &Stack{Name: "b", ActiveRunID: "r"}
	if err := checkTransferAbort(transferOf(TransferImporting), idle, idle); err != nil {
		t.Fatal(err)
	}
	if err := checkTransferAbort(transferOf(TransferForgetting), idle, busy); !kerrIs(err, ErrStackBusy) {
		t.Fatalf("got %v", err)
	}
	if err := checkTransferAbort(transferOf(TransferDone), idle, idle); !kerrIs(err, ErrStackState) {
		t.Fatalf("got %v", err)
	}
}

func TestCheckImportable(t *testing.T) {
	for _, tc := range []struct {
		name string
		s    Stack
		want error
	}{
		{"empty", Stack{Status: pc.StackEmpty}, nil},
		{"has a state", Stack{Status: pc.StackEmpty, StateSerial: 1}, ErrStackState},
		{"import in progress", Stack{Status: pc.StackNeedsCheck}, ErrStackState},
		{"run in progress", Stack{Status: pc.StackEmpty, ActiveRunID: "r"}, ErrStackBusy},
		{"open plan", Stack{Status: pc.StackEmpty, ActivePlanID: "p"}, ErrStackBusy},
		{"transferring", Stack{Status: pc.StackEmpty, TransferID: "t"}, ErrStackBusy},
	} {
		err := checkImportable(&tc.s)
		if (tc.want == nil) != (err == nil) || (tc.want != nil && !kerrIs(err, tc.want)) {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
}

func TestCheckOptionsAccount(t *testing.T) {
	v := &TemplateVersion{Providers: []string{"registry.opentofu.org/hashicorp/random", "registry.opentofu.org/aliyun/alicloud"}}
	ok := &Account{Name: "a", Provider: "alicloud"}
	if err := checkOptionsAccount(ok, v, false); err != nil {
		t.Fatal(err)
	}
	for name, acct := range map[string]*Account{
		"paused":             {Name: "a", Provider: "alicloud", Paused: true},
		"unsupported cloud":  {Name: "a", Provider: "aws"},
		"not the template's": {Name: "a", Provider: "tencentcloud"},
	} {
		if err := checkOptionsAccount(acct, v, false); !kerrIs(err, ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
	// 生产环境的栈：账号得执行得了生产栈（与建栈同一口径）。
	if err := checkOptionsAccount(ok, v, true); !kerrIs(err, ErrInvalid) {
		t.Fatalf("production with a non-production account: %v", err)
	}
}

// ---------------------------------------------------------------------------
// 执行引擎内部接口一侧的用例：候选项、导出、迁入（第 16–19 条）
// ---------------------------------------------------------------------------

type fPlane struct {
	w *world
	// 记下收到的调用；importErr 非空时迁入失败。
	options   []pc.OptionsRequest
	exports   int
	exportErr error
	importErr error
	imported  bool
}

func (*fPlane) Configured() bool { return true }

func (p *fPlane) Options(_ context.Context, req pc.OptionsRequest) (*pc.OptionsResponse, error) {
	p.options = append(p.options, req)
	return &pc.OptionsResponse{Items: []pc.OptionItem{{}}}, nil
}

func (p *fPlane) ExportState(context.Context, string, string) ([]byte, error) {
	p.exports++
	return []byte("tar"), p.exportErr
}

func (*fPlane) InspectState(context.Context, string, []byte) (*pc.StateInspectResponse, error) {
	return &pc.StateInspectResponse{}, nil
}

// ImportState 像引擎那样写下第 1 个状态版本（只动状态序号，不动栈的状态）。
func (p *fPlane) ImportState(_ context.Context, stackID, _ string, _ []byte) (*pc.StateImportResponse, error) {
	if p.importErr != nil {
		return nil, p.importErr
	}
	p.w.stacks[stackID].StateSerial = 1
	p.imported = true
	return &pc.StateImportResponse{VersionID: "sv-1", Serial: 1, ResourceCount: 2}, nil
}

type fExports struct {
	n      int
	window time.Duration
	action string
}

func (f *fExports) RecentExports(_ context.Context, _, action string, window time.Duration, _ int) (int, error) {
	f.window, f.action = window, action
	return f.n, nil
}

func planeWorld(t *testing.T) (*world, *Kernel, *fPlane) {
	w := newWorld(t)
	k := w.kernel()
	p := &fPlane{w: w}
	k.Plane = p
	return w, k, p
}

func TestExportStackState(t *testing.T) {
	ctx := context.Background()
	t.Run("view level is not enough", func(t *testing.T) {
		w, k, plane := planeWorld(t)
		w.addStack("s1", nil).ProjectID = testProject
		if _, err := NewPlaneUsecase(k, nil).ExportStackState(ctx, "viewer", "s1"); !kerrIs(err, ErrForbidden) {
			t.Fatalf("got %v", err)
		}
		if plane.exports != 0 || len(w.execs) != 0 {
			t.Fatal("nothing must be exported or recorded")
		}
	})
	t.Run("quota is taken under the lock before the engine is called", func(t *testing.T) {
		w, k, plane := planeWorld(t)
		w.addStack("s1", nil)
		counts := &fExports{}
		data, err := NewPlaneUsecase(k, counts).ExportStackState(ctx, "root", "s1")
		if err != nil || string(data) != "tar" || plane.exports != 1 {
			t.Fatalf("export: %q %v", data, err)
		}
		// 先取按用户的 advisory lock，再写导出的变更记录：都在调引擎之前。
		if len(w.execs) != 2 || !strings.Contains(w.execs[0], "pg_advisory_xact_lock") || !strings.Contains(w.execs[1], "audit_event") {
			t.Fatalf("statements: %q", w.execs)
		}
		if counts.window != time.Hour || counts.action != actExportState {
			t.Fatalf("window = %s action = %q", counts.window, counts.action)
		}
	})
	t.Run("over the limit", func(t *testing.T) {
		w, k, plane := planeWorld(t)
		w.addStack("s1", nil)
		counts := &fExports{n: int(k.Config.ExportRatePerHour)}
		if _, err := NewPlaneUsecase(k, counts).ExportStackState(ctx, "root", "s1"); !kerrIs(err, ErrRateLimited) {
			t.Fatalf("got %v", err)
		}
		if plane.exports != 0 || len(w.execs) != 1 {
			t.Fatalf("the engine must not be called and nothing recorded: exports=%d statements=%q", plane.exports, w.execs)
		}
	})
	t.Run("engine failure leaves a note", func(t *testing.T) {
		w, k, plane := planeWorld(t)
		w.addStack("s1", nil)
		plane.exportErr = ErrPlaneUnavailable
		if _, err := NewPlaneUsecase(k, nil).ExportStackState(ctx, "root", "s1"); !kerrIs(err, ErrPlaneUnavailable) {
			t.Fatalf("got %v", err)
		}
		if len(w.execs) != 3 {
			t.Fatalf("want lock + export record + failure note, got %q", w.execs)
		}
	})
}

func TestImportStackState(t *testing.T) {
	ctx := context.Background()
	empty := func(w *world) *Stack {
		s := w.addStack("s1", nil)
		s.Status, s.StateSerial, s.CurrentRevisionID = pc.StackEmpty, 0, ""
		return s
	}
	t.Run("success leaves a non-empty stack with a confirm plan", func(t *testing.T) {
		w, k, _ := planeWorld(t)
		empty(w)
		res, err := NewPlaneUsecase(k, nil).ImportStackState(ctx, "root", "s1", []byte("{}"))
		if err != nil {
			t.Fatal(err)
		}
		s, confirm := w.stacks["s1"], w.lastRun()
		if s.Status != pc.StackPartial || s.ActiveRunID != confirm.ID || res.ConfirmRunID != confirm.ID {
			t.Fatalf("stack %+v, confirm %q", s, res.ConfirmRunID)
		}
		if confirm.Kind != pc.RunPlan || confirm.Trigger != pc.TriggerConfirm {
			t.Fatalf("confirm run: %+v", confirm)
		}
		// 确认计划「没有变更」：栈回到已同步。
		w.finish(confirm.ID, pc.RunSucceeded, pc.OutcomeNoChanges, nil)
		if err := w.settle(k, confirm.ID); err != nil {
			t.Fatal(err)
		}
		if s.Status != pc.StackSynced || s.ActiveRunID != "" {
			t.Fatalf("after the confirm plan: %+v", s)
		}
	})
	t.Run("engine failure puts the stack back to empty", func(t *testing.T) {
		w, k, plane := planeWorld(t)
		empty(w)
		plane.importErr = detail(ErrStackBusy, "the stack is locked")
		if _, err := NewPlaneUsecase(k, nil).ImportStackState(ctx, "root", "s1", []byte("{}")); !kerrIs(err, ErrStackBusy) {
			t.Fatalf("got %v", err)
		}
		if s := w.stacks["s1"]; s.Status != pc.StackEmpty || s.StateSerial != 0 {
			t.Fatalf("stack %+v", s)
		}
	})
	t.Run("the intent is written before the engine is called", func(t *testing.T) {
		w, k, plane := planeWorld(t)
		empty(w)
		uc := NewPlaneUsecase(k, nil)
		if err := uc.beginImport(ctx, "root", "s1", 2); err != nil {
			t.Fatal(err)
		}
		if s := w.stacks["s1"]; s.Status != pc.StackNeedsCheck || plane.imported {
			t.Fatalf("stack %+v", s)
		}
		// 进行中的迁入挡住第二次迁入。
		if _, err := uc.ImportStackState(ctx, "root", "s1", []byte("{}")); !kerrIs(err, ErrStackState) {
			t.Fatalf("second import: %v", err)
		}
	})
	t.Run("confirm plan refused is not an import failure", func(t *testing.T) {
		w, k, _ := planeWorld(t)
		empty(w)
		uc := NewPlaneUsecase(k, nil)
		if err := uc.beginImport(ctx, "root", "s1", 2); err != nil {
			t.Fatal(err)
		}
		w.stacks["s1"].StateSerial = 1
		w.pendingOpen["s1"] = true
		id, err := uc.afterImport(ctx, "s1", &pc.StateImportResponse{VersionID: "sv-1"}, "root")
		if err != nil || id != "" || w.stacks["s1"].Status != pc.StackPartial {
			t.Fatalf("id=%q err=%v stack=%+v", id, err, w.stacks["s1"])
		}
	})
	t.Run("phase 3 disabled", func(t *testing.T) {
		w, k, plane := planeWorld(t)
		empty(w)
		k.Config.Phase3Enabled = false
		if _, err := NewPlaneUsecase(k, nil).ImportStackState(ctx, "root", "s1", []byte("{}")); !errors.Is(err, ErrFeatureDisabled) {
			t.Fatalf("got %v", err)
		}
		if plane.imported || w.stacks["s1"].Status != pc.StackEmpty {
			t.Fatal("nothing must change")
		}
	})
}

func TestVariableOptions_Target(t *testing.T) {
	ctx := context.Background()
	setup := func(t *testing.T) (*world, *Kernel, *fPlane) {
		w, k, plane := planeWorld(t)
		s := w.addStack("s1", nil)
		s.ProjectID = testProject
		w.versions["ver-s1"].Variables = []pc.Variable{{Name: "vpc", OptionsSource: &pc.VarOptionsSource{Query: "vpcs"}}}
		w.accounts["other"] = &Account{ID: "other", Name: "other", Provider: "alicloud"}
		return w, k, plane
	}
	t.Run("stack decides the account and region", func(t *testing.T) {
		_, k, plane := setup(t)
		_, err := NewPlaneUsecase(k, nil).VariableOptions(ctx, "root", OptionsQuery{
			VersionID: "ver-s1", Variable: "vpc", StackID: "s1", AccountID: "other", Region: "us-east-1",
		})
		if err != nil || len(plane.options) != 1 {
			t.Fatalf("err=%v calls=%d", err, len(plane.options))
		}
		if got := plane.options[0]; got.AccountID != "acct" || got.Region != "cn-hangzhou" {
			t.Fatalf("the request's account and region must be ignored, got %+v", got)
		}
	})
	t.Run("a viewer cannot query through a stack", func(t *testing.T) {
		_, k, plane := setup(t)
		_, err := NewPlaneUsecase(k, nil).VariableOptions(ctx, "viewer", OptionsQuery{VersionID: "ver-s1", Variable: "vpc", StackID: "s1"})
		if !kerrIs(err, ErrForbidden) || len(plane.options) != 0 {
			t.Fatalf("got %v", err)
		}
	})
	t.Run("new stack needs the create level in the project", func(t *testing.T) {
		_, k, plane := setup(t)
		q := OptionsQuery{VersionID: "ver-s1", Variable: "vpc", AccountID: "other", Region: "cn-beijing", ProjectID: testProject}
		if _, err := NewPlaneUsecase(k, nil).VariableOptions(ctx, "viewer", q); !kerrIs(err, ErrForbidden) || len(plane.options) != 0 {
			t.Fatalf("viewer: %v", err)
		}
		if _, err := NewPlaneUsecase(k, nil).VariableOptions(ctx, "root", q); err != nil || plane.options[0].AccountID != "other" {
			t.Fatalf("root: %v", err)
		}
	})
	t.Run("account must exist and be usable", func(t *testing.T) {
		w, k, plane := setup(t)
		q := OptionsQuery{VersionID: "ver-s1", Variable: "vpc", AccountID: "gone", Region: "cn-beijing"}
		if _, err := NewPlaneUsecase(k, nil).VariableOptions(ctx, "root", q); !kerrIs(err, ErrInvalid) {
			t.Fatalf("missing account: %v", err)
		}
		w.accounts["other"].Paused = true
		q.AccountID = "other"
		if _, err := NewPlaneUsecase(k, nil).VariableOptions(ctx, "root", q); !kerrIs(err, ErrInvalid) || len(plane.options) != 0 {
			t.Fatalf("paused account: %v", err)
		}
	})
	t.Run("new stack needs an account", func(t *testing.T) {
		_, k, plane := setup(t)
		q := OptionsQuery{VersionID: "ver-s1", Variable: "vpc", Region: "cn-beijing"}
		if _, err := NewPlaneUsecase(k, nil).VariableOptions(ctx, "root", q); !kerrIs(err, ErrInvalid) || len(plane.options) != 0 {
			t.Fatalf("got %v", err)
		}
	})
	t.Run("region is taken from the account's stacks when they share one", func(t *testing.T) {
		w, k, plane := setup(t)
		q := OptionsQuery{VersionID: "ver-s1", Variable: "vpc", AccountID: "acct"}
		if _, err := NewPlaneUsecase(k, nil).VariableOptions(ctx, "root", q); err != nil || plane.options[0].Region != "cn-hangzhou" {
			t.Fatalf("one region: err=%v calls=%+v", err, plane.options)
		}
		// 给了地域就用给的，不推断。
		q.Region = "cn-beijing"
		if _, err := NewPlaneUsecase(k, nil).VariableOptions(ctx, "root", q); err != nil || plane.options[1].Region != "cn-beijing" {
			t.Fatalf("explicit region: err=%v calls=%+v", err, plane.options)
		}
		// 账号下的栈不止一个地域：必须给。
		q.Region = ""
		w.addStack("s2", nil).Region = "cn-shanghai"
		if _, err := NewPlaneUsecase(k, nil).VariableOptions(ctx, "root", q); !kerrIs(err, ErrInvalid) || len(plane.options) != 2 {
			t.Fatalf("two regions: %v", err)
		}
		// 账号下没有栈：必须给。
		q.AccountID = "other"
		if _, err := NewPlaneUsecase(k, nil).VariableOptions(ctx, "root", q); !kerrIs(err, ErrInvalid) || len(plane.options) != 2 {
			t.Fatalf("no stack: %v", err)
		}
	})
	t.Run("dependent value missing returns an empty list without a query", func(t *testing.T) {
		w, k, plane := setup(t)
		w.versions["ver-s1"].Variables = []pc.Variable{
			{Name: "vpc"}, {Name: "subnet", OptionsSource: &pc.VarOptionsSource{Query: "subnets", Param: "vpc"}},
		}
		items, err := NewPlaneUsecase(k, nil).VariableOptions(ctx, "root", OptionsQuery{
			VersionID: "ver-s1", Variable: "subnet", StackID: "s1", Values: map[string]json.RawMessage{},
		})
		if err != nil || len(items) != 0 || len(plane.options) != 0 {
			t.Fatalf("items=%v err=%v", items, err)
		}
	})
}
