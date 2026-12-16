package biz

import (
	"errors"
	"testing"
	"time"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

func TestSettle(t *testing.T) {
	cases := []struct {
		name string
		in   settleFacts
		want settleResult
	}{
		// 计划类。
		{"plan ok creates a plan", settleFacts{Kind: pc.RunPlan, Status: pc.RunSucceeded, Outcome: pc.OutcomeOK, StackStatus: pc.StackSynced}, settleResult{Plan: planCreate}},
		{"plan no_changes on a partial stack heals it", settleFacts{Kind: pc.RunPlan, Status: pc.RunSucceeded, Outcome: pc.OutcomeNoChanges, StackStatus: pc.StackPartial, StateSerial: 3}, settleResult{Plan: planNoChanges, StackStatus: pc.StackSynced}},
		{"plan no_changes on a synced stack", settleFacts{Kind: pc.RunPlan, Status: pc.RunSucceeded, Outcome: pc.OutcomeNoChanges, StackStatus: pc.StackSynced}, settleResult{Plan: planNoChanges}},
		{"plan found drift", settleFacts{Kind: pc.RunPlan, Status: pc.RunSucceeded, Outcome: pc.OutcomeDrifted, StackStatus: pc.StackSynced}, settleResult{StackStatus: pc.StackDrifted}},
		{"plan failed leaves everything", settleFacts{Kind: pc.RunPlan, Status: pc.RunFailed, Outcome: pc.OutcomeError, StackStatus: pc.StackSynced}, settleResult{}},
		{"plan unknown leaves everything (nothing was written)", settleFacts{Kind: pc.RunPlan, Status: pc.RunUnknown, StackStatus: pc.StackSynced}, settleResult{}},
		{"plan canceled leaves everything", settleFacts{Kind: pc.RunPlan, Status: pc.RunCanceled, StackStatus: pc.StackEmpty}, settleResult{}},
		// 只读核对。
		{"check clean resolves needs_check", settleFacts{Kind: pc.RunCheck, Status: pc.RunSucceeded, Outcome: pc.OutcomeOK, StackStatus: pc.StackNeedsCheck, StateSerial: 2}, settleResult{StackStatus: pc.StackSynced, Checked: true, AdoptEpoch: true}},
		{"check clean resolves drifted", settleFacts{Kind: pc.RunCheck, Status: pc.RunSucceeded, Outcome: pc.OutcomeNoChanges, StackStatus: pc.StackDrifted, StateSerial: 2}, settleResult{StackStatus: pc.StackSynced, Checked: true, AdoptEpoch: true}},
		{"check clean on a stateless needs_check stack goes back to empty", settleFacts{Kind: pc.RunCheck, Status: pc.RunSucceeded, Outcome: pc.OutcomeOK, StackStatus: pc.StackNeedsCheck}, settleResult{StackStatus: pc.StackEmpty, Checked: true, AdoptEpoch: true}},
		{"check clean keeps partial", settleFacts{Kind: pc.RunCheck, Status: pc.RunSucceeded, Outcome: pc.OutcomeOK, StackStatus: pc.StackPartial, StateSerial: 2}, settleResult{Checked: true, AdoptEpoch: true}},
		{"check drifted", settleFacts{Kind: pc.RunCheck, Status: pc.RunSucceeded, Outcome: pc.OutcomeDrifted, StackStatus: pc.StackSynced, StateSerial: 2}, settleResult{StackStatus: pc.StackDrifted, Checked: true}},
		{"check drifted on a destroyed stack keeps destroyed", settleFacts{Kind: pc.RunCheck, Status: pc.RunSucceeded, Outcome: pc.OutcomeDrifted, StackStatus: pc.StackDestroyed, StateSerial: 2}, settleResult{Checked: true}},
		{"check failed leaves everything", settleFacts{Kind: pc.RunCheck, Status: pc.RunFailed, Outcome: pc.OutcomeError, StackStatus: pc.StackNeedsCheck, StateSerial: 2}, settleResult{}},
		{"check queued before a recovery does not adopt the epoch and the stack stays needs_check", settleFacts{Kind: pc.RunCheck, Status: pc.RunSucceeded, Outcome: pc.OutcomeOK, StackStatus: pc.StackNeedsCheck, StateSerial: 2, RunEpoch: 1, Epoch: 2}, settleResult{Checked: true}},
		// 状态同步。
		{"sync succeeded needs a new plan", settleFacts{Kind: pc.RunSync, Status: pc.RunSucceeded, Outcome: pc.OutcomeOK, StackStatus: pc.StackDrifted, StateSerial: 2}, settleResult{StackStatus: pc.StackPartial, FinalizeStates: true}},
		{"sync failed stays drifted", settleFacts{Kind: pc.RunSync, Status: pc.RunFailed, Outcome: pc.OutcomeError, StackStatus: pc.StackDrifted, StateSerial: 2}, settleResult{FinalizeStates: true}},
		{"sync unknown needs a check", settleFacts{Kind: pc.RunSync, Status: pc.RunUnknown, StackStatus: pc.StackDrifted, StateSerial: 2}, settleResult{StackStatus: pc.StackNeedsCheck, FinalizeStates: true}},
		// 执行类。
		{"apply succeeded", settleFacts{Kind: pc.RunApply, Status: pc.RunSucceeded, Outcome: pc.OutcomeOK, StackStatus: pc.StackEmpty, StateSerial: 1}, settleResult{StackStatus: pc.StackSynced, ApplyPlanStatus: pc.PlanApplied, ClearActivePlan: true, AdoptRevision: true, ClearUnknownRun: true, FinalizeStates: true}},
		{"apply of a destroy plan succeeded", settleFacts{Kind: pc.RunApply, Status: pc.RunSucceeded, Outcome: pc.OutcomeOK, StackStatus: pc.StackSynced, StateSerial: 5, PlanDestroy: true}, settleResult{StackStatus: pc.StackDestroyed, ApplyPlanStatus: pc.PlanApplied, ClearActivePlan: true, AdoptRevision: true, ClearUnknownRun: true, FinalizeStates: true}},
		{"apply failed after it started is partial", settleFacts{Kind: pc.RunApply, Status: pc.RunFailed, Outcome: pc.OutcomeError, Applied: true, StackStatus: pc.StackSynced, StateSerial: 5}, settleResult{StackStatus: pc.StackPartial, ApplyPlanStatus: pc.PlanFailed, ClearActivePlan: true, FinalizeStates: true}},
		{"apply rejected before it started voids the plan", settleFacts{Kind: pc.RunApply, Status: pc.RunFailed, Outcome: pc.OutcomeStale, StackStatus: pc.StackSynced, StateSerial: 5}, settleResult{ApplyPlanStatus: pc.PlanVoid, VoidReason: voidReason(pc.OutcomeStale), ClearActivePlan: true, FinalizeStates: true}},
		{"apply pre-check found drift", settleFacts{Kind: pc.RunApply, Status: pc.RunFailed, Outcome: pc.OutcomeDrifted, StackStatus: pc.StackSynced, StateSerial: 5}, settleResult{StackStatus: pc.StackDrifted, ApplyPlanStatus: pc.PlanVoid, VoidReason: voidReason(pc.OutcomeDrifted), ClearActivePlan: true, FinalizeStates: true}},
		{"apply unknown: never retried, stack needs a check", settleFacts{Kind: pc.RunApply, Status: pc.RunUnknown, Applied: true, StackStatus: pc.StackSynced, StateSerial: 5}, settleResult{StackStatus: pc.StackNeedsCheck, ApplyPlanStatus: pc.PlanFailed, ClearActivePlan: true, SetUnknownRun: true, FinalizeStates: true}},
		{"apply unknown before applied flag is still unknown", settleFacts{Kind: pc.RunApply, Status: pc.RunUnknown, StackStatus: pc.StackEmpty}, settleResult{StackStatus: pc.StackNeedsCheck, ApplyPlanStatus: pc.PlanFailed, ClearActivePlan: true, SetUnknownRun: true, FinalizeStates: true}},
		{"apply canceled while queued voids the plan", settleFacts{Kind: pc.RunApply, Status: pc.RunCanceled, StackStatus: pc.StackSynced, StateSerial: 5}, settleResult{ApplyPlanStatus: pc.PlanVoid, VoidReason: "执行在排队期间被撤销", ClearActivePlan: true, FinalizeStates: true}},
		// 运行建单之后声明过恢复。
		{"recovery declared while an apply ran: needs_check wins over synced", settleFacts{Kind: pc.RunApply, Status: pc.RunSucceeded, Outcome: pc.OutcomeOK, StackStatus: pc.StackNeedsCheck, StateSerial: 5, RunEpoch: 1, Epoch: 2}, settleResult{ApplyPlanStatus: pc.PlanApplied, ClearActivePlan: true, AdoptRevision: true, ClearUnknownRun: true, FinalizeStates: true}},
		{"recovery declared while a destroy ran: destroyed stays destroyed", settleFacts{Kind: pc.RunApply, Status: pc.RunSucceeded, Outcome: pc.OutcomeOK, StackStatus: pc.StackNeedsCheck, StateSerial: 5, PlanDestroy: true, RunEpoch: 1, Epoch: 2}, settleResult{StackStatus: pc.StackDestroyed, ApplyPlanStatus: pc.PlanApplied, ClearActivePlan: true, AdoptRevision: true, ClearUnknownRun: true, FinalizeStates: true}},
		{"recovery declared while a plan ran on a stateful stack", settleFacts{Kind: pc.RunPlan, Status: pc.RunSucceeded, Outcome: pc.OutcomeOK, StackStatus: pc.StackSynced, StateSerial: 5, RunEpoch: 1, Epoch: 2}, settleResult{Plan: planCreate, StackStatus: pc.StackNeedsCheck}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := settle(tc.in); got != tc.want {
				t.Fatalf("settle(%+v)\n got  %+v\n want %+v", tc.in, got, tc.want)
			}
		})
	}
}

// 落账表的两条不变量：执行类运行无论怎么结束都让出「当前计划」位并整理状态版本；只有成功的执行才采纳修订。
func TestSettle_ApplyInvariants(t *testing.T) {
	for _, status := range []string{pc.RunSucceeded, pc.RunFailed, pc.RunUnknown, pc.RunCanceled} {
		for _, applied := range []bool{false, true} {
			for _, outcome := range []string{"", pc.OutcomeOK, pc.OutcomeError, pc.OutcomeStale, pc.OutcomeDrifted, pc.OutcomeRejected, pc.OutcomeInterrupted} {
				r := settle(settleFacts{Kind: pc.RunApply, Status: status, Outcome: outcome, Applied: applied, StackStatus: pc.StackSynced, StateSerial: 1})
				if !r.ClearActivePlan || !r.FinalizeStates || r.ApplyPlanStatus == "" {
					t.Errorf("apply %s/%s applied=%v: %+v must release the plan slot, finalize states and close the plan", status, outcome, applied, r)
				}
				if r.AdoptRevision != (status == pc.RunSucceeded) {
					t.Errorf("apply %s/%s applied=%v: AdoptRevision=%v", status, outcome, applied, r.AdoptRevision)
				}
				if r.Plan != planNone {
					t.Errorf("apply %s/%s: an apply run must never create a plan", status, outcome)
				}
				if status != pc.RunSucceeded && r.ApplyPlanStatus == pc.PlanApplied {
					t.Errorf("apply %s/%s: plan marked applied", status, outcome)
				}
			}
		}
	}
}

func TestCheckSubmit(t *testing.T) {
	const id = "stack-1"
	base := func() *Stack {
		return &Stack{ID: id, TemplateID: "tpl", Status: pc.StackSynced, StateSerial: 3, RecoveryEpoch: 1}
	}
	cases := []struct {
		name string
		edit func(f *submitFacts)
		want error
	}{
		{"plan ok", nil, nil},
		{"apply can never be submitted", func(f *submitFacts) { f.Kind = pc.RunApply }, ErrInvalid},
		{"unknown kind", func(f *submitFacts) { f.Kind = "import" }, ErrInvalid},
		{"destroy flag only on plan runs", func(f *submitFacts) { f.Kind = pc.RunCheck; f.Destroy = true }, ErrInvalid},
		{"destroyed stack", func(f *submitFacts) { f.Stack.Status = pc.StackDestroyed }, ErrStackState},
		{"run in progress", func(f *submitFacts) { f.Stack.ActiveRunID = "r" }, ErrStackBusy},
		{"revision of another stack", func(f *submitFacts) { f.RevisionStackID = "other" }, ErrInvalid},
		{"plan on needs_check", func(f *submitFacts) { f.Stack.Status = pc.StackNeedsCheck }, ErrStackState},
		{"plan on drifted", func(f *submitFacts) { f.Stack.Status = pc.StackDrifted }, ErrStackState},
		{"plan while another plan is open", func(f *submitFacts) { f.Stack.ActivePlanID = "p" }, ErrStackBusy},
		{"plan after a recovery before a check", func(f *submitFacts) { f.Epoch = 2 }, ErrStackState},
		{"plan with a version of another template", func(f *submitFacts) { f.VersionTemplateID = "other" }, ErrInvalid},
		{"destroy plan while referenced", func(f *submitFacts) { f.Destroy = true; f.Dependents = 1 }, ErrInUse},
		{"destroy plan unreferenced", func(f *submitFacts) { f.Destroy = true }, nil},
		{"check on needs_check", func(f *submitFacts) { f.Kind = pc.RunCheck; f.Stack.Status = pc.StackNeedsCheck }, nil},
		{"check after a recovery", func(f *submitFacts) { f.Kind = pc.RunCheck; f.Epoch = 2 }, nil},
		{"check with an open plan", func(f *submitFacts) { f.Kind = pc.RunCheck; f.Stack.ActivePlanID = "p" }, nil},
		{"check with a run in progress", func(f *submitFacts) { f.Kind = pc.RunCheck; f.Stack.ActiveRunID = "r" }, ErrStackBusy},
		{"sync only when drifted", func(f *submitFacts) { f.Kind = pc.RunSync }, ErrStackState},
		{"sync on drifted", func(f *submitFacts) { f.Kind = pc.RunSync; f.Stack.Status = pc.StackDrifted }, nil},
		{"sync inside the fence window", func(f *submitFacts) {
			f.Kind = pc.RunSync
			f.Stack.Status = pc.StackDrifted
			f.Stack.FenceWait = 90 * time.Second
		}, ErrFenced},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := submitFacts{Kind: pc.RunPlan, Stack: base(), Epoch: 1, RevisionStackID: id, VersionTemplateID: "tpl"}
			if tc.edit != nil {
				tc.edit(&f)
			}
			err := checkSubmit(f)
			if (tc.want == nil) != (err == nil) || (tc.want != nil && !errors.Is(err, tc.want)) {
				t.Fatalf("checkSubmit() = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestFenceSeconds(t *testing.T) {
	for d, want := range map[time.Duration]int64{time.Millisecond: 1, time.Second: 1, 1500 * time.Millisecond: 2, 90 * time.Second: 90} {
		if got := fenceSeconds(d); got != want {
			t.Errorf("fenceSeconds(%s) = %d, want %d", d, got, want)
		}
	}
}

func TestApprovalReached(t *testing.T) {
	yes := func(user string, elevated bool) Approval {
		return Approval{UserID: user, Approved: true, Elevated: elevated}
	}
	no := Approval{UserID: "z", Approved: false}
	cases := []struct {
		name     string
		elevated bool
		votes    []Approval
		want     bool
	}{
		{"normal: nobody yet", false, nil, false},
		{"normal: one approval", false, []Approval{yes("a", false)}, true},
		{"normal: a rejection", false, []Approval{no}, false},
		{"elevated: one normal approval is not enough", true, []Approval{yes("a", false)}, false},
		{"elevated: one elevated approval alone is not enough", true, []Approval{yes("a", true)}, false},
		{"elevated: two normal approvals are not enough", true, []Approval{yes("a", false), yes("b", false)}, false},
		{"elevated: normal + elevated", true, []Approval{yes("a", false), yes("b", true)}, true},
		{"elevated: two elevated", true, []Approval{yes("a", true), yes("b", true)}, true},
		{"elevated: any rejection fails it", true, []Approval{yes("a", true), yes("b", true), no}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := approvalReached(tc.elevated, tc.votes); got != tc.want {
				t.Fatalf("approvalReached() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestCheckPlanReview(t *testing.T) {
	cases := []struct {
		name string
		plan Plan
		user string
		want error
	}{
		{"ok", Plan{Status: pc.PlanPending, RecoveryEpoch: 1, Creator: "a"}, "b", nil},
		{"own plan", Plan{Status: pc.PlanPending, RecoveryEpoch: 1, Creator: "a"}, "a", ErrApprovalForbidden},
		{"already approved", Plan{Status: pc.PlanApproved, RecoveryEpoch: 1, Creator: "a"}, "b", ErrPlanState},
		{"blocked plans cannot be reviewed", Plan{Status: pc.PlanBlocked, RecoveryEpoch: 1, Creator: "a"}, "b", ErrPlanState},
		{"expired", Plan{Status: pc.PlanPending, RecoveryEpoch: 1, Creator: "a", Expired: true}, "b", ErrPlanState},
		{"recovery declared since", Plan{Status: pc.PlanPending, RecoveryEpoch: 0, Creator: "a"}, "b", ErrPlanState},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := checkPlanReview(&tc.plan, 1, tc.user)
			if (tc.want == nil) != (err == nil) || (tc.want != nil && !errors.Is(err, tc.want)) {
				t.Fatalf("checkPlanReview() = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestCheckPermitReview(t *testing.T) {
	pending := Permit{Status: pc.PermitPending, RecoveryEpoch: 1, Creator: "a"}
	cases := []struct {
		name      string
		permit    Permit
		user, off string
		approve   bool
		want      error
	}{
		{"ok", pending, "b", "", true, nil},
		{"own permit", pending, "a", "", true, ErrApprovalForbidden},
		{"turned protection off: cannot approve", pending, "b", "b", true, ErrApprovalForbidden},
		{"turned protection off: may still reject", pending, "b", "b", false, nil},
		{"someone else turned it off", pending, "b", "c", true, nil},
		{"not pending", Permit{Status: pc.PermitApproved, RecoveryEpoch: 1, Creator: "a"}, "b", "", true, ErrPermitState},
		{"expired", Permit{Status: pc.PermitPending, RecoveryEpoch: 1, Creator: "a", Expired: true}, "b", "", true, ErrPermitState},
		{"recovery declared since", Permit{Status: pc.PermitPending, RecoveryEpoch: 0, Creator: "a"}, "b", "", true, ErrPermitState},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := checkPermitReview(&tc.permit, 1, tc.user, tc.off, tc.approve)
			if (tc.want == nil) != (err == nil) || (tc.want != nil && !errors.Is(err, tc.want)) {
				t.Fatalf("checkPermitReview() = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestDecideLaunch(t *testing.T) {
	cases := []struct {
		name       string
		edit       func(f *launchFacts)
		want       launchAction
		wantReason string
		finding    bool
	}{
		{"go", nil, launchGo, "", false},
		{"withdrawn concurrently", func(f *launchFacts) { f.Plan.Status = pc.PlanVoid }, launchWait, "", false},
		{"expired is left to the expiry loop", func(f *launchFacts) { f.Plan.Expired = true }, launchWait, "", false},
		{"recovery declared", func(f *launchFacts) { f.Epoch = 2 }, launchVoid, "计划生成之后声明过灾难恢复", false},
		{"global pause waits", func(f *launchFacts) { f.GlobalPaused = true }, launchWait, "", false},
		{"account pause waits", func(f *launchFacts) { f.AccountPaused = true }, launchWait, "", false},
		{"pause does not hide a serial change forever, but waits first", func(f *launchFacts) { f.GlobalPaused = true; f.Stack.StateSerial = 9 }, launchWait, "", false},
		{"run in progress waits", func(f *launchFacts) { f.Stack.ActiveRunID = "r" }, launchWait, "", false},
		{"fence window waits", func(f *launchFacts) { f.Stack.FenceWait = time.Second }, launchWait, "", false},
		{"stack no longer plannable", func(f *launchFacts) { f.Stack.Status = pc.StackNeedsCheck }, launchVoid, "栈的状态（needs_check）已不允许执行变更", false},
		{"state serial changed", func(f *launchFacts) { f.Stack.StateSerial = 4 }, launchVoid, "状态在计划之后变过", false},
		{"destroy protect turned on after planning", func(f *launchFacts) {
			f.Stack.DestroyProtect = true
			f.Plan.Counts.Replace = 1
		}, launchVoid, "栈在计划之后打开了「禁止销毁」，本计划含销毁或替换", false},
		{"destroy protect on, whole-stack destroy plan", func(f *launchFacts) {
			f.Stack.DestroyProtect = true
			f.Plan.Destroy = true
		}, launchVoid, "栈在计划之后打开了「禁止销毁」，本计划含销毁或替换", false},
		{"destroy protect on, plan without destroys", func(f *launchFacts) { f.Stack.DestroyProtect = true }, launchGo, "", false},
		{"stale reference", func(f *launchFacts) { f.StaleRefs = []string{"vpc_id"} }, launchVoid, "引用的下层栈输出在计划之后变过", true},
		{"production on a non-fenceable account without the explicit switch", func(f *launchFacts) { f.Stack.Production = true }, launchVoid, "云账号的写凭据不是可围栏的临时凭据，且未允许用于生产环境的栈", false},
		{"production with fenceable credentials", func(f *launchFacts) { f.Stack.Production = true; f.WriteFenceable = true }, launchGo, "", false},
		{"production explicitly allowed", func(f *launchFacts) { f.Stack.Production = true; f.AllowProduction = true }, launchGo, "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := launchFacts{
				Plan:  &Plan{Status: pc.PlanApproved, BaseSerial: 3, RecoveryEpoch: 1},
				Stack: &Stack{Status: pc.StackSynced, StateSerial: 3, RecoveryEpoch: 1},
				Epoch: 1,
			}
			if tc.edit != nil {
				tc.edit(&f)
			}
			d := decideLaunch(f)
			if d.Action != tc.want || d.Reason != tc.wantReason || (d.Finding != nil) != tc.finding {
				t.Fatalf("decideLaunch() = %+v, want action %v reason %q finding %v", d, tc.want, tc.wantReason, tc.finding)
			}
			if d.Finding != nil && (d.Finding.Rule != pc.RuleStaleReference || d.Finding.Level != pc.GuardBlock) {
				t.Fatalf("finding = %+v", d.Finding)
			}
		})
	}
}
