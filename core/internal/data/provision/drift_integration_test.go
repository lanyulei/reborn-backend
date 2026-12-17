//go:build integration

package data

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// attrDrift 一份只读核对读到的差异：x_vm.a 的 tags 被改、x_vm.b 被带外删除。
func attrDrift() *pc.ChangeSet {
	return &pc.ChangeSet{Resources: []pc.ResourceChange{
		{
			Address: "x_vm.a", Type: "x_vm", Provider: "registry.opentofu.org/hashicorp/x", Action: pc.ActionUpdate, ExternalID: "i-a",
			Before: json.RawMessage(`{"id":"i-a","tags":{"k":"1"},"size":"s"}`), After: json.RawMessage(`{"id":"i-a","tags":{"k":"2"},"size":"s"}`),
		},
		{
			Address: "x_vm.b", Type: "x_vm", Provider: "registry.opentofu.org/hashicorp/x", Action: pc.ActionDelete, ExternalID: "i-b",
			Before: json.RawMessage(`{"id":"i-b"}`),
		},
	}}
}

// engineDrift 模拟引擎写回只读核对读到的差异。
func (e *provEnv) engineDrift(runID string, cs *pc.ChangeSet) {
	e.t.Helper()
	if err := cs.Normalize(); err != nil {
		e.t.Fatal(err)
	}
	raw, err := json.Marshal(cs)
	if err != nil {
		e.t.Fatal(err)
	}
	e.exec(`UPDATE provision_run SET drift = $2 WHERE id = $1`, runID, raw)
}

// syncedStack 一个执行成功过、处于 synced 的栈（状态里有 resources 个资源）。
func (e *provEnv) syncedStack(name string, approver string) *biz.Stack {
	e.t.Helper()
	ctx := context.Background()
	s := e.newStack(name, false)
	plan := e.planned(s.ID, creates(2))
	if _, err := e.plans.Approve(ctx, approver, plan.ID, false, "", e.confirm(plan.ID)); err != nil {
		e.t.Fatal(err)
	}
	if _, err := e.launch.Run(ctx); err != nil {
		e.t.Fatal(err)
	}
	p, err := e.plans.Get(ctx, e.creator, plan.ID)
	if err != nil {
		e.t.Fatal(err)
	}
	e.engineState(s.ID, p.ApplyRunID, 2)
	e.engineFinish(p.ApplyRunID, pc.RunSucceeded, pc.OutcomeOK, true, nil)
	e.settleAll()
	if st := e.stack(s.ID); st.Status != pc.StackSynced {
		e.t.Fatalf("stack %s is %s, want synced", name, st.Status)
	}
	return e.stack(s.ID)
}

// driftedStack 在 syncedStack 之上跑一次读到差异的核对。
func (e *provEnv) driftedStack(name, approver string) *biz.Stack {
	e.t.Helper()
	s := e.syncedStack(name, approver)
	e.checkWith(s.ID, attrDrift())
	if st := e.stack(s.ID); st.Status != pc.StackDrifted {
		e.t.Fatalf("stack %s is %s, want drifted", name, st.Status)
	}
	return e.stack(s.ID)
}

// checkWith 提交一次核对并让它以给定的差异结束（nil = 无差异）。
func (e *provEnv) checkWith(stackID string, drift *pc.ChangeSet) *biz.Run {
	e.t.Helper()
	run, err := e.runs.SubmitCheck(context.Background(), e.creator, stackID)
	if err != nil {
		e.t.Fatalf("SubmitCheck() error = %v", err)
	}
	e.finishCheck(run.ID, drift)
	return run
}

func (e *provEnv) finishCheck(runID string, drift *pc.ChangeSet) {
	e.t.Helper()
	outcome := pc.OutcomeOK
	if drift != nil {
		outcome = pc.OutcomeDrifted
		e.engineDrift(runID, drift)
	}
	e.engineFinish(runID, pc.RunSucceeded, outcome, false, nil)
	e.settleAll()
}

func (e *provEnv) openDrifts(stackID string) []*biz.Drift {
	e.t.Helper()
	items, _, err := e.drifts.List(context.Background(), e.creator, biz.DriftFilter{StackID: stackID, Status: pc.DriftOpen, Page: 1, PageSize: 100})
	if err != nil {
		e.t.Fatalf("list drifts: %v", err)
	}
	return items
}

func (e *provEnv) resolution(id string) *biz.Resolution {
	e.t.Helper()
	items, _, err := e.drifts.ListResolutions(context.Background(), e.creator, biz.ResolutionFilter{Page: 1, PageSize: 100})
	if err != nil {
		e.t.Fatalf("list resolutions: %v", err)
	}
	for _, r := range items {
		if r.ID == id {
			return r
		}
	}
	e.t.Fatalf("resolution %s not found", id)
	return nil
}

// 核对读到的差异逐条落成漂移项；再次核对整组覆盖：还在的累加次数，不在的标为已消失；无差异的核对让栈回到已同步。
func TestIntegration_DriftItemsFollowChecks(t *testing.T) {
	e := newProvEnv(t)
	approver := itID(t)
	s := e.driftedStack("drift-items", approver)
	items := e.openDrifts(s.ID)
	if len(items) != 2 {
		t.Fatalf("open drifts = %d, want 2", len(items))
	}
	by := map[string]*biz.Drift{}
	for _, d := range items {
		by[d.Address] = d
	}
	a, b := by["x_vm.a"], by["x_vm.b"]
	if a == nil || a.Kind != pc.DriftAttribute || a.Action != pc.ActionUpdate || len(a.Attributes) != 1 || a.Attributes[0] != "tags" ||
		a.ExternalID != "i-a" || a.Source != pc.DriftFromCheck || a.Certainty != pc.CertaintyConfirmed || a.SeenCount != 1 {
		t.Fatalf("x_vm.a: %+v", a)
	}
	if b == nil || b.Action != pc.ActionDelete || len(b.Attributes) != 0 {
		t.Fatalf("x_vm.b: %+v", b)
	}
	detail, err := e.stacks.Get(context.Background(), e.creator, s.ID)
	if err != nil || detail.OpenDrifts.Attribute != 2 || detail.OpenDrifts.Blocking != 0 {
		t.Fatalf("counts: %+v %v", detail.OpenDrifts, err)
	}

	// 第二次核对只剩 x_vm.a：它的次数加一，x_vm.b 标为已消失。
	again := attrDrift()
	again.Resources = again.Resources[:1]
	e.checkWith(s.ID, again)
	items = e.openDrifts(s.ID)
	if len(items) != 1 || items[0].ID != a.ID || items[0].SeenCount != 2 {
		t.Fatalf("after second check: %+v", items)
	}
	if got := e.count(`SELECT count(*) FROM provision_drift WHERE stack_id = $1 AND status = 'cleared'`, s.ID); got != 1 {
		t.Fatalf("cleared = %d, want 1", got)
	}
	// 无差异：全部消失，栈回到已同步。
	e.checkWith(s.ID, nil)
	if st := e.stack(s.ID); st.Status != pc.StackSynced || len(e.openDrifts(s.ID)) != 0 {
		t.Fatalf("after clean check: %s, %d open", st.Status, len(e.openDrifts(s.ID)))
	}
}

// 采纳：申请 → 自己不能批 → 别人批准后提交状态同步 → 同步成功，漂移项已处理、申请完成；一个栈同时只有一份未了结的申请。
func TestIntegration_DriftAdopt(t *testing.T) {
	e := newProvEnv(t)
	ctx := context.Background()
	approver := itID(t)
	s := e.driftedStack("drift-adopt", approver)

	r, err := e.drifts.Request(ctx, e.creator, biz.ResolveInput{StackID: s.ID, Kind: pc.ResolveAdopt, Reason: "实际值是对的"})
	if err != nil || r.Status != pc.ResolutionPending || len(r.DriftIDs) != 2 {
		t.Fatalf("request: %+v %v", r, err)
	}
	if _, err := e.drifts.Request(ctx, approver, biz.ResolveInput{StackID: s.ID, Kind: pc.ResolveRevert, Reason: "x"}); !errors.Is(err, biz.ErrDriftState) {
		t.Fatalf("second open resolution: %v, want ErrDriftState", err)
	}
	if _, err := e.drifts.Approve(ctx, e.creator, r.ID, ""); !errors.Is(err, biz.ErrApprovalForbidden) {
		t.Fatalf("self approval: %v, want ErrApprovalForbidden", err)
	}
	if r, err = e.drifts.Approve(ctx, approver, r.ID, "ok"); err != nil || r.Status != pc.ResolutionRunning || r.RunID == "" {
		t.Fatalf("approve: %+v %v", r, err)
	}
	if _, err := e.drifts.Approve(ctx, approver, r.ID, ""); !errors.Is(err, biz.ErrDriftState) {
		t.Fatalf("approve twice: %v, want ErrDriftState", err)
	}
	run, err := e.runs.Get(ctx, e.creator, r.RunID)
	if err != nil || run.Kind != pc.RunSync || run.Trigger != pc.TriggerResolution || run.Creator != e.creator {
		t.Fatalf("sync run: %+v %v", run, err)
	}
	e.engineState(s.ID, run.ID, 2)
	e.engineFinish(run.ID, pc.RunSucceeded, pc.OutcomeOK, false, nil)
	e.settleAll()
	if got := e.resolution(r.ID); got.Status != pc.ResolutionDone {
		t.Fatalf("resolution: %+v", got)
	}
	if st := e.stack(s.ID); st.Status != pc.StackPartial || len(e.openDrifts(s.ID)) != 0 {
		t.Fatalf("after adopt: %s, %d open", st.Status, len(e.openDrifts(s.ID)))
	}
	if got := e.count(`SELECT count(*) FROM provision_drift WHERE stack_id = $1 AND status = 'resolved' AND resolution = 'adopt' AND resolution_id = $2`, s.ID, r.ID); got != 2 {
		t.Fatalf("resolved by adopt = %d, want 2", got)
	}
}

// 采纳的同步失败：申请失败并写明原因，漂移项仍待处理，可以重新申请；驳回与取消。
func TestIntegration_DriftAdoptFailsAndReject(t *testing.T) {
	e := newProvEnv(t)
	ctx := context.Background()
	approver := itID(t)
	s := e.driftedStack("drift-adopt-fail", approver)
	r, err := e.drifts.Request(ctx, e.creator, biz.ResolveInput{StackID: s.ID, Kind: pc.ResolveAdopt, Reason: "it"})
	if err != nil {
		t.Fatal(err)
	}
	// 别人不能用「取消」结束它；本人可以。
	if _, err := e.drifts.Reject(ctx, approver, r.ID, "", true); !errors.Is(err, biz.ErrApprovalForbidden) {
		t.Fatalf("cancel someone else's: %v", err)
	}
	if got, err := e.drifts.Reject(ctx, e.creator, r.ID, "", true); err != nil || got.Status != pc.ResolutionRejected {
		t.Fatalf("cancel own: %+v %v", got, err)
	}
	if r, err = e.drifts.Request(ctx, e.creator, biz.ResolveInput{StackID: s.ID, Kind: pc.ResolveAdopt, Reason: "it"}); err != nil {
		t.Fatal(err)
	}
	if r, err = e.drifts.Approve(ctx, approver, r.ID, ""); err != nil {
		t.Fatal(err)
	}
	e.exec(`UPDATE provision_run SET status = 'failed', error = 'boom', start_time = now(), finish_time = now() WHERE id = $1`, r.RunID)
	e.settleAll()
	if got := e.resolution(r.ID); got.Status != pc.ResolutionFailed || got.FailReason == "" {
		t.Fatalf("resolution after failed sync: %+v", got)
	}
	if st := e.stack(s.ID); st.Status != pc.StackDrifted || len(e.openDrifts(s.ID)) != 2 {
		t.Fatalf("after failed adopt: %s, %d open", st.Status, len(e.openDrifts(s.ID)))
	}
	if _, err := e.drifts.Request(ctx, e.creator, biz.ResolveInput{StackID: s.ID, Kind: pc.ResolveAdopt, Reason: "again"}); err != nil {
		t.Fatalf("request again after failure: %v", err)
	}
}

// 豁免：只有根模块资源的属性改动可以；批准后登记豁免并核对，核对通过 → 漂移项已豁免；节点报豁免没生效 → 申请失败、豁免撤回。
func TestIntegration_DriftWaive(t *testing.T) {
	e := newProvEnv(t)
	ctx := context.Background()
	approver := itID(t)
	s := e.driftedStack("drift-waive", approver)
	var attr, deleted string
	for _, d := range e.openDrifts(s.ID) {
		if d.Action == pc.ActionUpdate {
			attr = d.ID
		} else {
			deleted = d.ID
		}
	}
	if _, err := e.drifts.Request(ctx, e.creator, biz.ResolveInput{StackID: s.ID, Kind: pc.ResolveWaive, Reason: "it", DriftIDs: []string{deleted}}); !errors.Is(err, biz.ErrDriftState) {
		t.Fatalf("waive a deleted resource: %v, want ErrDriftState", err)
	}
	if _, err := e.drifts.Request(ctx, e.creator, biz.ResolveInput{StackID: s.ID, Kind: pc.ResolveWaive, Reason: "it"}); !errors.Is(err, biz.ErrInvalid) {
		t.Fatalf("waive nothing: %v, want ErrInvalid", err)
	}
	r, err := e.drifts.Request(ctx, e.creator, biz.ResolveInput{StackID: s.ID, Kind: pc.ResolveWaive, Reason: "标签由运维平台维护", DriftIDs: []string{attr}})
	if err != nil || len(r.Waivers) != 1 || r.Waivers[0].Address != "x_vm.a" || r.Waivers[0].Attributes[0] != "tags" {
		t.Fatalf("request: %+v %v", r, err)
	}
	if r, err = e.drifts.Approve(ctx, approver, r.ID, ""); err != nil || r.Status != pc.ResolutionRunning {
		t.Fatalf("approve: %+v %v", r, err)
	}
	ws, err := e.drifts.ListWaivers(ctx, e.creator, s.ID)
	if err != nil || len(ws) != 1 || ws[0].Address != "x_vm.a" || ws[0].Attribute != "tags" {
		t.Fatalf("waivers: %+v %v", ws, err)
	}
	// 节点报豁免没有生效：申请失败，这份申请登记的豁免撤回。
	e.exec(`UPDATE provision_run SET result = '{"waivers_dropped":"x_vm.a: no such attribute"}' WHERE id = $1`, r.RunID)
	e.finishCheck(r.RunID, attrDrift())
	if got := e.resolution(r.ID); got.Status != pc.ResolutionFailed {
		t.Fatalf("resolution with dropped waivers: %+v", got)
	}
	if ws, _ := e.drifts.ListWaivers(ctx, e.creator, s.ID); len(ws) != 0 {
		t.Fatalf("waivers left after a failed waive: %+v", ws)
	}

	// 再申请一次，这回核对里不再有 tags 的差异（节点已忽略），只剩被删除的那个资源。
	if r, err = e.drifts.Request(ctx, e.creator, biz.ResolveInput{StackID: s.ID, Kind: pc.ResolveWaive, Reason: "again", DriftIDs: []string{attr}}); err != nil {
		t.Fatal(err)
	}
	if r, err = e.drifts.Approve(ctx, approver, r.ID, ""); err != nil {
		t.Fatal(err)
	}
	rest := attrDrift()
	rest.Resources = rest.Resources[1:]
	e.finishCheck(r.RunID, rest)
	if got := e.resolution(r.ID); got.Status != pc.ResolutionDone {
		t.Fatalf("resolution: %+v", got)
	}
	if got := e.count(`SELECT count(*) FROM provision_drift WHERE id = $1 AND status = 'waived' AND resolution_id = $2`, attr, r.ID); got != 1 {
		t.Fatal("the waived drift item is not marked waived")
	}
	if st := e.stack(s.ID); st.Status != pc.StackDrifted || len(e.openDrifts(s.ID)) != 1 {
		t.Fatalf("after waive: %s, %d open (the deleted resource is still a drift)", st.Status, len(e.openDrifts(s.ID)))
	}
	// 删除豁免：收紧不用审批，并请求一次核对。
	if err := e.drifts.RemoveWaiver(ctx, e.creator, s.ID, "x_vm.a", "tags"); err != nil {
		t.Fatal(err)
	}
	if err := e.drifts.RemoveWaiver(ctx, e.creator, s.ID, "x_vm.a", "tags"); !errors.Is(err, biz.ErrNotFound) {
		t.Fatalf("remove twice: %v", err)
	}
	if st := e.stack(s.ID); st.CheckRequestTime == nil {
		t.Fatal("removing a waiver must request a check")
	}
}

// 回滚：申请即提交回滚计划；计划走正常审批与执行；执行成功后漂移项已处理、栈回到已同步。
func TestIntegration_DriftRevert(t *testing.T) {
	e := newProvEnv(t)
	ctx := context.Background()
	approver := itID(t)
	s := e.driftedStack("drift-revert", approver)
	if _, err := e.runs.SubmitPlan(ctx, e.creator, s.ID, ""); !errors.Is(err, biz.ErrStackState) {
		t.Fatalf("ordinary plan on drifted: %v", err)
	}
	r, err := e.drifts.Request(ctx, e.creator, biz.ResolveInput{StackID: s.ID, Kind: pc.ResolveRevert, Reason: "改回去"})
	if err != nil || r.Status != pc.ResolutionRunning || r.RunID == "" {
		t.Fatalf("request: %+v %v", r, err)
	}
	run, err := e.runs.Get(ctx, e.creator, r.RunID)
	if err != nil || run.Kind != pc.RunPlan || !run.Revert || run.Trigger != pc.TriggerResolution {
		t.Fatalf("revert run: %+v %v", run, err)
	}
	// 节点生成的计划：把 tags 改回去、重建被删的资源；同时带回读到的差异。
	fix := &pc.ChangeSet{Resources: []pc.ResourceChange{
		{
			Address: "x_vm.a", Type: "x_vm", Provider: "registry.opentofu.org/hashicorp/x", Action: pc.ActionUpdate, ExternalID: "i-a",
			Before: json.RawMessage(`{"id":"i-a","size":"m"}`), After: json.RawMessage(`{"id":"i-a","size":"s"}`),
		},
		{Address: "x_vm.b", Type: "x_vm", Provider: "registry.opentofu.org/hashicorp/x", Action: pc.ActionCreate, After: json.RawMessage(`{}`), Unknown: []string{"id"}},
	}}
	e.engineDrift(run.ID, attrDrift())
	e.engineFinish(run.ID, pc.RunSucceeded, pc.OutcomeOK, false, fix)
	e.settleAll()
	got := e.resolution(r.ID)
	if got.Status != pc.ResolutionRunning || got.PlanID == "" {
		t.Fatalf("resolution after plan: %+v", got)
	}
	plan, err := e.plans.Get(ctx, e.creator, got.PlanID)
	if err != nil || !plan.Revert || plan.Status != pc.PlanPending || plan.Drift == nil || len(plan.Drift.Resources) != 2 || plan.DriftDigest == "" {
		t.Fatalf("revert plan: %+v %v", plan, err)
	}
	if _, err := e.plans.Approve(ctx, approver, plan.ID, false, "", e.confirm(plan.ID)); err != nil {
		t.Fatal(err)
	}
	// 回滚计划在漂移待处理的栈上也能派发。
	if n, err := e.launch.Run(ctx); err != nil || n != 1 {
		t.Fatalf("launch = %d, %v", n, err)
	}
	plan, _ = e.plans.Get(ctx, e.creator, plan.ID)
	if plan.Status != pc.PlanApplying {
		t.Fatalf("plan after launch: %s", plan.Status)
	}
	e.engineState(s.ID, plan.ApplyRunID, 2)
	e.engineFinish(plan.ApplyRunID, pc.RunSucceeded, pc.OutcomeOK, true, nil)
	e.settleAll()
	if got := e.resolution(r.ID); got.Status != pc.ResolutionDone {
		t.Fatalf("resolution: %+v", got)
	}
	if st := e.stack(s.ID); st.Status != pc.StackSynced || len(e.openDrifts(s.ID)) != 0 {
		t.Fatalf("after revert: %s, %d open", st.Status, len(e.openDrifts(s.ID)))
	}
	if got := e.count(`SELECT count(*) FROM provision_drift WHERE stack_id = $1 AND status = 'resolved' AND resolution = 'revert'`, s.ID); got != 2 {
		t.Fatalf("resolved by revert = %d", got)
	}
}

// 回滚的计划被撤回：申请随之失败，栈保持漂移待处理，可以改走别的处理方式。
func TestIntegration_DriftRevertWithdrawn(t *testing.T) {
	e := newProvEnv(t)
	ctx := context.Background()
	approver := itID(t)
	s := e.driftedStack("drift-revert-withdrawn", approver)
	r, err := e.drifts.Request(ctx, e.creator, biz.ResolveInput{StackID: s.ID, Kind: pc.ResolveRevert, Reason: "it"})
	if err != nil {
		t.Fatal(err)
	}
	e.engineDrift(r.RunID, attrDrift())
	e.engineFinish(r.RunID, pc.RunSucceeded, pc.OutcomeOK, false, creates(1))
	e.settleAll()
	got := e.resolution(r.ID)
	if _, err := e.plans.Withdraw(ctx, e.creator, got.PlanID, false); err != nil {
		t.Fatalf("withdraw: %v", err)
	}
	if got = e.resolution(r.ID); got.Status != pc.ResolutionFailed {
		t.Fatalf("resolution after withdraw: %+v", got)
	}
	if st := e.stack(s.ID); st.Status != pc.StackDrifted || len(e.openDrifts(s.ID)) != 2 {
		t.Fatalf("stack after withdraw: %s", st.Status)
	}
	if _, err := e.drifts.Request(ctx, e.creator, biz.ResolveInput{StackID: s.ID, Kind: pc.ResolveAdopt, Reason: "换个办法"}); err != nil {
		t.Fatalf("adopt after a withdrawn revert: %v", err)
	}
}

// auditEvent 模拟引擎入库一条审计事件（事件时间是现在）；返回事件行的主键。age 是入库距今多久。
func (e *provEnv) auditEvent(stackID, runID, actorKind, eventName, resourceID string, age time.Duration) string {
	e.t.Helper()
	id := itID(e.t)
	e.exec(`INSERT INTO provision_audit_event (id, account_id, region, event_id, event_time, event_name, service, resource_type, resource_id,
			actor_kind, actor_id, actor_name, access_key, source_ip, stack_id, run_id, create_time)
		VALUES ($1::uuid, $2, 'cn-test', $1::text, now(), $3, 'ecs', 'ACS::ECS::Instance', $4, $5, 'u-1', 'alice',
			'TEST****0001', '203.0.113.7', NULLIF($6, '')::uuid, NULLIF($7, '')::uuid, now() - make_interval(secs => $8::float8))`,
		id, e.accountID, eventName, resourceID, actorKind, stackID, runID, age.Seconds())
	return id
}

func (e *provEnv) auditAll() {
	e.t.Helper()
	for {
		n, err := e.audits.Run(context.Background())
		if err != nil {
			e.t.Fatalf("audits.Run() error = %v", err)
		}
		if n == 0 {
			return
		}
	}
}

func (e *provEnv) verdict(eventID string) string {
	e.t.Helper()
	var v string
	e.scalar(&v, `SELECT verdict FROM provision_audit_event WHERE id = $1`, eventID)
	return v
}

// 审计日志里的外部写操作：人工身份 → 漂移项 + 栈锁定 + 严格档降级 + 请求核对；服务 / 自动化身份只请求核对；
// 同一资源再次被改并进同一条；关闭要另一个人批准，关闭后没有别的确认项时由核对把栈带回已同步。
func TestIntegration_AuditExternalWrite(t *testing.T) {
	e := newProvEnv(t)
	ctx := context.Background()
	approver := itID(t)
	s := e.syncedStack("audit-write", approver)
	e.exec(`UPDATE provision_stack SET tier = 'strict' WHERE id = $1`, s.ID)

	svc := e.auditEvent(s.ID, "", pc.ActorService, "RenewInstance", "i-a", 0)
	e.auditAll()
	st := e.stack(s.ID)
	if e.verdict(svc) != pc.AuditChecked || st.Status != pc.StackSynced || st.CheckRequestTime == nil || st.Tier != pc.TierStrict {
		t.Fatalf("service write: verdict %s stack %+v", e.verdict(svc), st)
	}

	h1 := e.auditEvent(s.ID, "", pc.ActorHuman, "ModifyInstanceAttribute", "i-a", 0)
	h2 := e.auditEvent(s.ID, "", pc.ActorHuman, "ModifyInstanceSpec", "i-a", 0)
	e.auditAll()
	st = e.stack(s.ID)
	if e.verdict(h1) != pc.AuditDrift || e.verdict(h2) != pc.AuditDrift || st.Status != pc.StackDrifted || st.Tier != pc.TierStandard {
		t.Fatalf("human write: %s %s stack status %s tier %s", e.verdict(h1), e.verdict(h2), st.Status, st.Tier)
	}
	items := e.openDrifts(s.ID)
	if len(items) != 1 || items[0].Kind != pc.DriftExternalWrite || items[0].ExternalID != "i-a" || items[0].SeenCount != 2 || items[0].Source != pc.DriftFromAudit {
		t.Fatalf("external write items: %+v", items)
	}
	if got := e.count(`SELECT count(*) FROM audit_event WHERE module = 'provision' AND object_id = $1 AND action = 'tier_downgrade'`, s.ID); got != 1 {
		t.Fatalf("tier downgrade audit rows = %d", got)
	}
	// 核对没有读到差异：外部写操作这条确认项还在，栈保持漂移待处理。
	e.checkWith(s.ID, nil)
	if st = e.stack(s.ID); st.Status != pc.StackDrifted {
		t.Fatalf("clean check with an open external write: %s, want drifted", st.Status)
	}
	// 外部写操作不能采纳 / 豁免，只能关闭；确认项的关闭要别人批准。
	if _, err := e.drifts.Request(ctx, e.creator, biz.ResolveInput{StackID: s.ID, Kind: pc.ResolveWaive, Reason: "x", DriftIDs: []string{items[0].ID}}); !errors.Is(err, biz.ErrDriftState) {
		t.Fatalf("waive an external write: %v", err)
	}
	r, err := e.drifts.Request(ctx, e.creator, biz.ResolveInput{StackID: s.ID, Kind: pc.ResolveClose, Reason: "已与操作人确认", DriftIDs: []string{items[0].ID}})
	if err != nil || r.Status != pc.ResolutionPending {
		t.Fatalf("close request: %+v %v", r, err)
	}
	if r, err = e.drifts.Approve(ctx, approver, r.ID, ""); err != nil || r.Status != pc.ResolutionDone {
		t.Fatalf("close approve: %+v %v", r, err)
	}
	if len(e.openDrifts(s.ID)) != 0 || e.stack(s.ID).CheckRequestTime == nil {
		t.Fatal("closing must close the item and request a check")
	}
	// 事件触发的核对由定时循环提交；无差异 → 回到已同步。
	if n, err := e.checks.Run(ctx); err != nil || n != 1 {
		t.Fatalf("checks.Run() = %d, %v", n, err)
	}
	st = e.stack(s.ID)
	run, err := e.runs.Get(ctx, e.creator, st.ActiveRunID)
	if err != nil || run.Kind != pc.RunCheck || run.Trigger != pc.TriggerEvent || run.Creator != "" || st.CheckRequestTime != nil {
		t.Fatalf("event check: %+v %v", run, err)
	}
	e.finishCheck(run.ID, nil)
	if st = e.stack(s.ID); st.Status != pc.StackSynced {
		t.Fatalf("after close + clean check: %s", st.Status)
	}
}

// 孤儿资源：平台创建、所属执行失败、过了宽限期仍不在状态里 → 确认的孤儿，栈锁定；资源后来进了状态 / 所属执行成功 /
// 对不上运行的，都不登记；宽限期内与所属运行未落账的先不处理。
func TestIntegration_AuditOrphan(t *testing.T) {
	e := newProvEnv(t)
	ctx := context.Background()
	approver := itID(t)
	s := e.syncedStack("audit-orphan", approver)
	// 一次失败的执行。
	plan := e.planned(s.ID, creates(1))
	if _, err := e.plans.Approve(ctx, approver, plan.ID, false, "", e.confirm(plan.ID)); err != nil {
		t.Fatal(err)
	}
	if _, err := e.launch.Run(ctx); err != nil {
		t.Fatal(err)
	}
	plan, _ = e.plans.Get(ctx, e.creator, plan.ID)
	failed := plan.ApplyRunID
	hour := time.Hour

	// 运行还没落账：即使过了宽限期也先不处理。
	early := e.auditEvent("", failed, pc.ActorPlatform, "RunInstances", "i-orphan", hour)
	e.auditAll()
	if e.verdict(early) != pc.AuditPending {
		t.Fatalf("event of an unsettled run: %s, want pending", e.verdict(early))
	}
	e.exec(`UPDATE provision_run SET status = 'failed', applied = true, error = 'boom', start_time = now(), finish_time = now() WHERE id = $1`, failed)
	e.settleAll()
	st := e.stack(s.ID)

	fresh := e.auditEvent("", failed, pc.ActorPlatform, "RunInstances", "i-fresh", 0)         // 宽限期内
	inState := e.auditEvent("", failed, pc.ActorPlatform, "RunInstances", "i-in-state", hour) // 已在状态里
	noRun := e.auditEvent("", "", pc.ActorPlatform, "RunInstances", "i-no-run", hour)         // 对不上运行
	e.exec(`INSERT INTO provision_stack_resource (stack_id, address, type, provider, external_id) VALUES ($1, 'x_vm.z', 'x_vm', 'p', 'i-in-state')`, s.ID)
	e.auditAll()
	for id, want := range map[string]string{early: pc.AuditOrphan, fresh: pc.AuditPending, inState: pc.AuditObserved, noRun: pc.AuditIgnored} {
		if got := e.verdict(id); got != want {
			t.Errorf("verdict = %s, want %s", got, want)
		}
	}
	items := e.openDrifts(s.ID)
	var orphan *biz.Drift
	for _, d := range items {
		if d.Kind == pc.DriftOrphan {
			orphan = d
		}
	}
	if orphan == nil || orphan.ExternalID != "i-orphan" || orphan.Certainty != pc.CertaintyConfirmed {
		t.Fatalf("orphan item: %+v (stack was %s)", items, st.Status)
	}
	var owner string
	e.scalar(&owner, `SELECT stack_id::text FROM provision_audit_event WHERE id = $1`, early)
	if owner != s.ID {
		t.Fatalf("orphan event stack = %s", owner)
	}
}

// 定时核对：到期的栈各提交一次系统核对；有在途运行的、未到期的不提交；系统排队数到上限即停；关掉定时后只处理事件请求。
func TestIntegration_ScheduledChecks(t *testing.T) {
	e := newProvEnv(t)
	ctx := context.Background()
	approver := itID(t)
	a := e.syncedStack("sched-a", approver)
	b := e.syncedStack("sched-b", approver)
	fresh := e.syncedStack("sched-fresh", approver)
	empty := e.newStack("sched-empty", false) // 没有资源的空栈不核对
	e.exec(`UPDATE provision_stack SET last_check_time = now() - interval '2 hours', create_time = now() - interval '3 hours' WHERE id = ANY($1::uuid[])`,
		[]string{a.ID, b.ID})

	if n, err := e.checks.Run(ctx); err != nil || n != 2 {
		t.Fatalf("checks.Run() = %d, %v; want 2", n, err)
	}
	for _, id := range []string{a.ID, b.ID} {
		st := e.stack(id)
		run, err := e.runs.Get(ctx, e.creator, st.ActiveRunID)
		if err != nil || run.Kind != pc.RunCheck || run.Trigger != pc.TriggerSchedule || run.Creator != "" {
			t.Fatalf("scheduled check on %s: %+v %v", id, run, err)
		}
	}
	if e.stack(fresh.ID).ActiveRunID != "" || e.stack(empty.ID).ActiveRunID != "" {
		t.Fatal("stacks that are not due must not be checked")
	}
	// 再跑一轮：没有新的可提交。
	if n, err := e.checks.Run(ctx); err != nil || n != 0 {
		t.Fatalf("second round = %d, %v", n, err)
	}
	// 系统排队的核对达到上限：事件请求也先等着。
	e.k.Config.CheckMaxQueued = 2
	e.exec(`UPDATE provision_stack SET check_request_time = now(), check_request_cause = 'audit' WHERE id = $1`, fresh.ID)
	if n, err := e.checks.Run(ctx); err != nil || n != 0 || e.stack(fresh.ID).ActiveRunID != "" {
		t.Fatalf("over the queue cap = %d, %v", n, err)
	}
	e.k.Config.CheckMaxQueued = 20
	e.k.Config.CheckOff = true
	if n, err := e.checks.Run(ctx); err != nil || n != 1 || e.stack(fresh.ID).ActiveRunID == "" {
		t.Fatalf("event request with scheduling off = %d, %v", n, err)
	}
}

// 严格档要求云账号已接入审计日志；仍有严格档的栈时不能关掉审计。
func TestIntegration_StrictTierNeedsAudit(t *testing.T) {
	e := newProvEnv(t)
	ctx := context.Background()
	s := e.newStack("strict", false)
	up := biz.StackUpdate{Description: s.Description, OwnerUser: s.OwnerUser, Env: s.Env, Tier: pc.TierStrict, DestroyProtect: s.DestroyProtect}
	if _, err := e.stacks.Update(ctx, e.creator, s.ID, up, s.Version); !errors.Is(err, biz.ErrInvalid) {
		t.Fatalf("strict without audit: %v, want ErrInvalid", err)
	}
	acct, err := e.accounts.Get(ctx, e.accountID)
	if err != nil {
		t.Fatal(err)
	}
	in := biz.AccountInput{
		Name: acct.Name, Provider: acct.Provider, AllowProduction: acct.AllowProduction, MaxConcurrency: acct.MaxConcurrency,
		AuditEnabled: true, AuditIdentities: []pc.AuditIdentity{{Match: pc.IdentityName, Value: "backup-bot"}},
	}
	if acct, err = e.accounts.Update(ctx, e.creator, e.accountID, in, acct.Version); err != nil || !acct.AuditEnabled || len(acct.AuditIdentities) != 1 {
		t.Fatalf("enable audit: %+v %v", acct, err)
	}
	if s, err = e.stacks.Update(ctx, e.creator, s.ID, up, e.stack(s.ID).Version); err != nil || s.Tier != pc.TierStrict {
		t.Fatalf("strict with audit: %+v %v", s, err)
	}
	in.AuditEnabled = false
	if _, err := e.accounts.Update(ctx, e.creator, e.accountID, in, acct.Version); !errors.Is(err, biz.ErrInUse) {
		t.Fatalf("disable audit with a strict stack: %v, want ErrInUse", err)
	}
	if got, _ := e.accounts.Get(ctx, e.accountID); !got.AuditEnabled {
		t.Fatal("audit was disabled despite the strict stack")
	}
}

// 受管标记：按云上标识找到所属的栈；看不到栈的人只知道「受管」；关联了别的采集源的云账号下的同名标识不算。
func TestIntegration_ManagedMarker(t *testing.T) {
	const (
		outsider = "018f3e1a-0f00-7000-8000-0000000000f1"
		project  = "018f3e1a-0f00-7000-8000-0000000000f2"
		source   = "018f3e1a-0f00-7000-8000-0000000000f3"
		other    = "018f3e1a-0f00-7000-8000-0000000000f4"
	)
	projects := itProjects{scopes: map[string]biz.Scope{outsider: {Levels: map[string]int32{}}}, names: map[string]string{project: "项目"}}
	e := newProvEnvWith(t, projects)
	ctx := context.Background()
	s := e.newStackIn("managed", project, false)
	e.exec(`INSERT INTO provision_stack_resource (stack_id, address, type, provider, external_id) VALUES ($1, 'x_vm.a', 'x_vm', 'p', 'i-managed')`, s.ID)
	uc := biz.NewManagedUsecase(NewStackRepo(e.d), projects)

	got, err := uc.Find(ctx, e.creator, "i-managed", "")
	if err != nil || got == nil || got.StackID != s.ID || got.StackName != "managed" || got.Address != "x_vm.a" {
		t.Fatalf("Find(visible) = %+v, %v", got, err)
	}
	if got, err = uc.Find(ctx, outsider, "i-managed", ""); err != nil || got == nil || got.StackID != "" || got.StackName != "" {
		t.Fatalf("Find(outsider) = %+v, %v; want managed without the stack's identity", got, err)
	}
	if got, err = uc.Find(ctx, "", "i-managed", ""); err != nil || got == nil {
		t.Fatalf("Find(no user) = %+v, %v", got, err)
	}
	for _, id := range []string{"i-unknown", ""} {
		if got, err = uc.Find(ctx, e.creator, id, ""); err != nil || got != nil {
			t.Fatalf("Find(%q) = %+v, %v", id, got, err)
		}
	}
	// 云账号关联了采集源：只认这个采集源采到的资源；不是 UUID 的来源标识当作没给。
	e.exec(`UPDATE provision_account SET cmdb_source_id = $2 WHERE id = $1`, e.accountID, source)
	if got, err = uc.Find(ctx, e.creator, "i-managed", source); err != nil || got == nil {
		t.Fatalf("Find(same source) = %+v, %v", got, err)
	}
	if got, err = uc.Find(ctx, e.creator, "i-managed", other); err != nil || got != nil {
		t.Fatalf("Find(other source) = %+v, %v", got, err)
	}
	if got, err = uc.Find(ctx, e.creator, "i-managed", "not-a-uuid"); err != nil || got == nil {
		t.Fatalf("Find(malformed source) = %+v, %v", got, err)
	}
	// 栈删除之后不再受管。
	e.exec(`UPDATE provision_stack SET delete_time = now() WHERE id = $1`, s.ID)
	if got, err = uc.Find(ctx, e.creator, "i-managed", ""); err != nil || got != nil {
		t.Fatalf("Find(deleted stack) = %+v, %v", got, err)
	}
}
