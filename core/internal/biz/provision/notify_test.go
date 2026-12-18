package biz

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	notifyevents "github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 通知的判定都是纯函数：按落账结论决定发什么、发给谁、去重键是什么。

func notifyStack() *Stack {
	return &Stack{ID: "stack-1", Name: "订单服务-生产", Env: "prod", Production: true, OwnerUser: "owner", FenceWait: 25 * time.Minute}
}

func TestSettleNoticesApplyVoidOnlyPlanNotice(t *testing.T) {
	// 执行类在动手之前失败：计划作废一条，不再重复发运行失败。
	s := notifyStack()
	run := &Run{ID: "run-1", Kind: pc.RunApply, Status: pc.RunFailed, Outcome: pc.OutcomeStale, Creator: "alice"}
	plan := &Plan{ID: "plan-1", Creator: "alice", Destroy: true}
	res := settleResult{ApplyPlanStatus: pc.PlanVoid, VoidReason: "状态在计划之后变过"}
	got := settleNotices("https://ops.example.com/", s, run, res, plan)
	if len(got) != 1 {
		t.Fatalf("notices = %d, want 1", len(got))
	}
	p, ok := got[0].Payload.(notifyevents.ProvisionPlanVoided)
	if !ok || p.EventName() != notifyevents.ProvisionPlanVoidedEvent {
		t.Fatalf("payload = %#v", got[0].Payload)
	}
	if p.Reason != "状态在计划之后变过" || !p.Destroy || p.URL != "https://ops.example.com/provision/plan/plan-1" || p.StackURL != "https://ops.example.com/provision/stack/stack-1" {
		t.Fatalf("payload = %+v", p)
	}
	if got[0].DedupKey != "provision:plan:plan-1:void" {
		t.Fatalf("dedup = %q", got[0].DedupKey)
	}
	if len(got[0].Recipients) != 2 || got[0].Recipients[0] != "alice" || got[0].Recipients[1] != "owner" {
		t.Fatalf("recipients = %v", got[0].Recipients)
	}
}

func TestSettleNoticesApplyFailedAfterApplied(t *testing.T) {
	// 动手之后失败：运行失败（级别 3），栈为部分完成，不发栈状态通知。
	s := notifyStack()
	run := &Run{ID: "run-2", Kind: pc.RunApply, Status: pc.RunFailed, Outcome: pc.OutcomeErrored, Applied: true, Error: "quota exceeded", Creator: "owner"}
	plan := &Plan{ID: "plan-2", Creator: "owner"}
	res := settleResult{ApplyPlanStatus: pc.PlanFailed, StackStatus: pc.StackPartial}
	got := settleNotices("", s, run, res, plan)
	if len(got) != 1 {
		t.Fatalf("notices = %d, want 1", len(got))
	}
	p := got[0].Payload.(notifyevents.ProvisionRunFailed)
	if p.KindText != "执行变更" || !p.Applied || p.Error != "quota exceeded" || p.URL != "/provision/run/run-2" {
		t.Fatalf("payload = %+v", p)
	}
	if got[0].Severity != 3 || len(got[0].Recipients) != 1 || got[0].Recipients[0] != "owner" {
		t.Fatalf("severity / recipients = %d / %v（同一人只收一次）", got[0].Severity, got[0].Recipients)
	}
}

func TestSettleNoticesUnknownRunNeedsCheckWithFenceWait(t *testing.T) {
	s := notifyStack()
	run := &Run{ID: "run-3", Kind: pc.RunApply, Status: pc.RunUnknown, Creator: "alice"}
	plan := &Plan{ID: "plan-3", Creator: "alice"}
	res := settleResult{ApplyPlanStatus: pc.PlanFailed, StackStatus: pc.StackNeedsCheck, SetUnknownRun: true}
	got := settleNotices("", s, run, res, plan)
	if len(got) != 1 {
		t.Fatalf("notices = %d, want 1（结果未知不是失败，只发需要核对）", len(got))
	}
	p := got[0].Payload.(notifyevents.ProvisionStackStatus)
	if p.EventName() != notifyevents.ProvisionStackNeedsCheckEvent || p.RunID != "run-3" || p.FenceWait != "约 25 分钟" {
		t.Fatalf("payload = %+v", p)
	}
	if !strings.Contains(p.Reason, "失联") || got[0].DedupKey != "provision:stack:stack-1:needs_check:run-3" {
		t.Fatalf("reason / dedup = %q / %q", p.Reason, got[0].DedupKey)
	}
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestSettleNoticesRecoveryEpochNeedsCheck(t *testing.T) {
	// 运行成功，但建单之后声明过数据恢复：原因写明是恢复，不是失联；没有围栏期就不写等待。
	s := notifyStack()
	s.FenceWait = 0
	run := &Run{ID: "run-4", Kind: pc.RunCheck, Status: pc.RunSucceeded, Outcome: pc.OutcomeOK, Creator: "alice"}
	got := settleNotices("", s, run, settleResult{StackStatus: pc.StackNeedsCheck}, nil)
	if len(got) != 1 {
		t.Fatalf("notices = %d, want 1", len(got))
	}
	p := got[0].Payload.(notifyevents.ProvisionStackStatus)
	if !strings.Contains(p.Reason, "数据恢复") || p.FenceWait != "" {
		t.Fatalf("payload = %+v", p)
	}
}

func TestSettleNoticesDriftedAndCheckFailed(t *testing.T) {
	s := notifyStack()
	// 只读核对发现漂移：运行成功，发一条漂移。
	run := &Run{ID: "run-5", Kind: pc.RunCheck, Status: pc.RunSucceeded, Outcome: pc.OutcomeDrifted, Creator: "alice"}
	got := settleNotices("", s, run, settleResult{StackStatus: pc.StackDrifted, Checked: true}, nil)
	if len(got) != 1 || got[0].Payload.EventName() != notifyevents.ProvisionStackDriftedEvent {
		t.Fatalf("notices = %+v", got)
	}
	// 核对自己失败：运行失败一条。
	run = &Run{ID: "run-6", Kind: pc.RunCheck, Status: pc.RunFailed, Outcome: pc.OutcomeError, Error: "sandbox unavailable", Creator: "alice"}
	got = settleNotices("", s, run, settleResult{}, nil)
	if len(got) != 1 || got[0].Payload.EventName() != notifyevents.ProvisionRunFailedEvent || got[0].Severity != 2 {
		t.Fatalf("notices = %+v", got)
	}
	// 成功且无状态变化：不发。
	run = &Run{ID: "run-7", Kind: pc.RunPlan, Status: pc.RunSucceeded, Outcome: pc.OutcomeOK, Creator: "alice"}
	if got = settleNotices("", s, run, settleResult{Plan: planCreate}, nil); len(got) != 0 {
		t.Fatalf("notices = %+v, want none", got)
	}
}

func TestPlanVoidedNoticeExpired(t *testing.T) {
	s := notifyStack()
	p := &Plan{ID: "plan-9", Creator: ""}
	n := planVoidedNotice("", s, p, pc.PlanExpired, "超过有效期")
	if n.Title != "变更计划已过期：订单服务-生产" || n.DedupKey != "provision:plan:plan-9:expired" {
		t.Fatalf("notice = %+v", n)
	}
	if len(n.Recipients) != 1 || n.Recipients[0] != "owner" {
		t.Fatalf("recipients = %v（申请人为空时只剩负责人）", n.Recipients)
	}
}

func TestStackStatusPayloadValidate(t *testing.T) {
	if err := (notifyevents.ProvisionStackStatus{Status: "synced"}).Validate(); err == nil {
		t.Fatal("expected invalid status to be rejected")
	}
}

func TestHumanDuration(t *testing.T) {
	cases := map[time.Duration]string{
		10 * time.Second: "1 分钟", 25 * time.Minute: "25 分钟", 61 * time.Minute: "1 小时 1 分钟", 2 * time.Hour: "2 小时",
	}
	for d, want := range cases {
		if got := humanDuration(d); got != want {
			t.Errorf("humanDuration(%s) = %q, want %q", d, got, want)
		}
	}
}

// ---------------------------------------------------------------------------
// 待审批通知：收件人 = 有审批权、够档位改这个栈、不是申请人
// ---------------------------------------------------------------------------

type fakeApprovers struct {
	ids   []string
	perms []string
}

func (f *fakeApprovers) Holders(_ context.Context, perms []string, _ int) ([]string, error) {
	f.perms = perms
	return f.ids, nil
}

type fakeProjects map[string]Scope

func (f fakeProjects) Resolve(_ context.Context, userID string) (Scope, error) { return f[userID], nil }
func (fakeProjects) Lock(context.Context, txrun.Tx, string) error              { return nil }

type nopNotifier struct{}

func (nopNotifier) NotifyTx(context.Context, txrun.Tx, Notice) error { return nil }

func TestReviewers(t *testing.T) {
	approvers := &fakeApprovers{ids: []string{"alice", "bob", "carol", "dave"}}
	k := &Kernel{Deps: Deps{
		Approvers: approvers, Notifier: nopNotifier{},
		Projects: fakeProjects{
			"bob":   {Levels: map[string]int32{"p1": LevelWrite}},           // 开发档：改不了生产栈
			"carol": {Levels: map[string]int32{"p1": LevelWriteProduction}}, // 发布档
			"dave":  {All: true},
		},
	}}
	prod := &Stack{ID: "s1", ProjectID: "p1", Production: true}
	got, err := k.reviewers(context.Background(), prod, planApprovePerms, "alice")
	if err != nil || !slices.Equal(got, []string{"carol", "dave"}) {
		t.Fatalf("reviewers(production stack in a project) = %v, %v; want the applicant and under-levelled users dropped", got, err)
	}
	if !slices.Equal(approvers.perms, planApprovePerms) {
		t.Fatalf("looked up perms %v", approvers.perms)
	}
	// 没有归属项目的栈：只看审批权，不查档位。
	got, err = k.reviewers(context.Background(), &Stack{ID: "s2"}, permitApprovePerms, "alice", "bob")
	if err != nil || !slices.Equal(got, []string{"carol", "dave"}) {
		t.Fatalf("reviewers(stack without a project) = %v, %v", got, err)
	}
	// 人数封顶。
	many := make([]string, 0, 30)
	for i := range 30 {
		many = append(many, "u"+strconv.Itoa(i))
	}
	approvers.ids = many
	if got, _ = k.reviewers(context.Background(), &Stack{ID: "s2"}, planApprovePerms); len(got) != maxReviewers {
		t.Fatalf("reviewers capped at %d, got %d", maxReviewers, len(got))
	}
	// 没有装配 Approvers：不通知。
	k.Approvers = nil
	if got, err = k.reviewers(context.Background(), prod, planApprovePerms); err != nil || got != nil {
		t.Fatalf("reviewers without Approvers = %v, %v", got, err)
	}
}

func TestPendingApprovalNotices(t *testing.T) {
	s := notifyStack()
	plan := &Plan{ID: "plan-9", Destroy: true, Elevated: true, Counts: pc.Counts{Delete: 3}, TTL: 24 * time.Hour}
	n := planPendingNotice("https://ops.example.com", s, plan, []string{"carol"})
	p, ok := n.Payload.(notifyevents.ProvisionPlanPendingApproval)
	if !ok || p.EventName() != notifyevents.ProvisionPlanPendingApprovalEvent || !p.Destroy || !p.Elevated || p.Deletes != 3 ||
		p.URL != "https://ops.example.com/provision/plan/plan-9" || p.ExpireText == "" {
		t.Fatalf("plan notice payload = %#v", n.Payload)
	}
	if n.Severity != 3 || n.DedupKey != "provision:plan:plan-9:pending" || !strings.Contains(n.Title, "整栈销毁") ||
		!slices.Equal(n.Recipients, []string{"carol"}) {
		t.Fatalf("plan notice = %+v", n)
	}
	permit := &Permit{ID: "permit-1", Targets: []pc.PermitTarget{{Address: "x.a"}, {Address: "x.b"}}, Reason: "下线", BackupNote: "snap-1"}
	n = permitPendingNotice("", s, permit, []string{"dave"})
	q, ok := n.Payload.(notifyevents.ProvisionPermitPendingApproval)
	if !ok || q.Targets != 2 || q.WholeStack || !q.Elevated || q.Reason != "下线" || q.URL != "/provision/permit?id=permit-1" {
		t.Fatalf("permit notice payload = %#v", n.Payload)
	}
	if n.DedupKey != "provision:permit:permit-1:pending" {
		t.Fatalf("permit dedup key = %q", n.DedupKey)
	}
}

func TestSettleNoticesStateAtRiskNeedsCheck(t *testing.T) {
	// 会改状态的运行失败且节点不能确认状态完整写入：原因写明状态可能不完整，不说成声明过数据恢复。
	s := notifyStack()
	run := &Run{
		ID: "run-8", Kind: pc.RunApply, Status: pc.RunFailed, Outcome: pc.OutcomeError, Creator: "alice",
		Result: &pc.RunResult{StateAtRisk: true},
	}
	got := settleNotices("", s, run, settleResult{StackStatus: pc.StackNeedsCheck, ApplyPlanStatus: pc.PlanFailed}, &Plan{ID: "plan-8"})
	var reason string
	for _, n := range got {
		if p, ok := n.Payload.(notifyevents.ProvisionStackStatus); ok {
			reason = p.Reason
		}
	}
	if !strings.Contains(reason, "没有完整写入") || strings.Contains(reason, "数据恢复") {
		t.Fatalf("reason = %q (notices = %d)", reason, len(got))
	}
	// 只读核对失败不写状态：即使带着这个标记也不是这个原因。
	run.Kind = pc.RunCheck
	got = settleNotices("", s, run, settleResult{StackStatus: pc.StackNeedsCheck}, nil)
	for _, n := range got {
		if p, ok := n.Payload.(notifyevents.ProvisionStackStatus); ok && strings.Contains(p.Reason, "没有完整写入") {
			t.Fatalf("a read-only run must not report an incomplete state: %q", p.Reason)
		}
	}
}
