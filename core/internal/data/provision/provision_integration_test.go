//go:build integration

package data

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx/dbtest"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/secretbox"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

const itTagsVar = "variable \"platform_tags\" {\n  type = map(string)\n}\nvariable \"platform_region\" {\n  type = string\n}\n"

func itID(t *testing.T) string {
	t.Helper()
	id, err := idgen.NewID()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// provEnv 用真实仓储装起来的全部用例；引擎的动作（领取、结束运行、写状态）用直接的 SQL 模拟。
type provEnv struct {
	t *testing.T
	d *basedata.Data

	accounts  *biz.AccountUsecase
	templates *biz.TemplateUsecase
	stacks    *biz.StackUsecase
	runs      *biz.RunUsecase
	plans     *biz.PlanUsecase
	permits   *biz.PermitUsecase
	control   *biz.ControlUsecase
	settle    *biz.SettleUsecase
	launch    *biz.LaunchUsecase
	expire    *biz.ExpireUsecase
	restores  *biz.StateRestoreUsecase
	k         *biz.Kernel
	drifts    *biz.DriftUsecase
	checks    *biz.CheckUsecase
	audits    *biz.AuditUsecase
	inv       *itInventory
	inventory *biz.InventoryUsecase
	orphans   *biz.OrphanScanUsecase

	creator, accountID, templateID, versionID string
}

func newProvEnv(t *testing.T) *provEnv {
	t.Helper()
	return newProvEnvWith(t, itProjects{})
}

// newProvEnvWith 用给定的交付项目端口装起用例（数据范围用例给部分用户受限的档位）。
func newProvEnvWith(t *testing.T, projects itProjects) *provEnv {
	t.Helper()
	d, cleanup, err := basedata.NewData(&conf.Data{Database: &kitconf.Database{Source: dbtest.DSN(t)}})
	if err != nil {
		t.Fatalf("NewData() error = %v", err)
	}
	t.Cleanup(cleanup)
	ctx := context.Background()
	// 清空本域的表（CASCADE 带走栈、修订、运行、计划等全部下游）并复位全局控制。
	if _, err := d.Pool.Exec(ctx, `TRUNCATE provision_account, provision_template, provision_runner, provision_approval CASCADE`); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	if _, err := d.Pool.Exec(ctx, `UPDATE provision_control SET paused = false, pause_reason = '', recovery_epoch = 0 WHERE id = 1`); err != nil {
		t.Fatalf("reset control: %v", err)
	}
	if _, err := d.Pool.Exec(ctx, `DELETE FROM audit_event WHERE module = 'provision'`); err != nil {
		t.Fatalf("clear audit: %v", err)
	}
	box, err := secretbox.New("provision-integration-test-master-key")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := biz.NewConfig(biz.Config{})
	if err != nil {
		t.Fatal(err)
	}
	runRepo := NewRunRepo(d)
	inv := &itInventory{registered: map[string]string{}}
	k, err := biz.NewKernel(biz.Deps{
		Accounts: NewAccountRepo(d), Templates: NewTemplateRepo(d), Versions: NewTemplateVersionRepo(d), Stacks: NewStackRepo(d),
		Revisions: NewRevisionRepo(d), References: NewReferenceRepo(d), States: NewStateRepo(d), Runs: runRepo, RunLogs: runRepo,
		Plans: NewPlanRepo(d), Approvals: NewApprovalRepo(d), Permits: NewPermitRepo(d), Controls: NewControlRepo(d),
		PendingStates: NewPendingStateRepo(d), Restores: NewStateRestoreRepo(d), Runners: NewRunnerRepo(d), Sealer: NewSealer(box), Txs: basedata.NewTxManager(d),
		Projects: projects, Directory: projects,
		Drifts: NewDriftRepo(d), Resolutions: NewResolutionRepo(d), Waivers: NewWaiverRepo(d), AuditEvents: NewAuditEventRepo(d),
		Inventories: NewAccountRepo(d), Inventory: inv, Managed: inv, Index: inv,
		Config: cfg, Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewKernel() error = %v", err)
	}
	e := &provEnv{
		t: t, d: d, accounts: biz.NewAccountUsecase(k), templates: biz.NewTemplateUsecase(k), stacks: biz.NewStackUsecase(k),
		runs: biz.NewRunUsecase(k), plans: biz.NewPlanUsecase(k), permits: biz.NewPermitUsecase(k), control: biz.NewControlUsecase(k),
		settle: biz.NewSettleUsecase(k), launch: biz.NewLaunchUsecase(k), expire: biz.NewExpireUsecase(k), restores: biz.NewStateRestoreUsecase(k), creator: itID(t),
		k: k, drifts: biz.NewDriftUsecase(k), checks: biz.NewCheckUsecase(k), audits: biz.NewAuditUsecase(k),
		inv: inv, inventory: biz.NewInventoryUsecase(k), orphans: biz.NewOrphanScanUsecase(k),
	}
	env := map[string]string{"X_ACCESS_KEY": "it-plaintext-credential"}
	// 允许用于生产：夹具里的生产栈都挂这个账号（不合格的账号建栈时就会被拒绝）。
	acct, err := e.accounts.Create(ctx, e.creator, biz.AccountInput{
		Name: "it-account", Provider: "alicloud", ReadEnv: env, WriteEnv: env, AllowProduction: true,
	})
	if err != nil {
		t.Fatalf("create account: %v", err)
	}
	tpl, err := e.templates.Create(ctx, e.creator, biz.TemplateInput{Name: "it-template", Layer: "compute", Enabled: true})
	if err != nil {
		t.Fatalf("create template: %v", err)
	}
	ver, _, err := e.templates.CreateVersion(ctx, e.creator, tpl.ID, biz.TemplateVersionInput{
		Label: "v1", Files: map[string]string{"main.tf": itTagsVar + "resource \"x_vm\" \"a\" {}\n"},
		Variables: []pc.Variable{{Name: "name", Type: pc.VarString, Required: true}, {Name: "password", Type: pc.VarString, Sensitive: true}},
		Providers: []string{"registry.opentofu.org/hashicorp/x"}, ProtectedTypes: []string{"x_db"},
	})
	if err != nil {
		t.Fatalf("create template version: %v", err)
	}
	e.accountID, e.templateID, e.versionID = acct.ID, tpl.ID, ver.ID
	return e
}

// itProjects 交付项目端口的桩。scopes 里登记了的用户按给定的档位，其余谁都不限（测试夹具自己建栈用）；
// names 是项目名称；Lock 恒成功（项目行的锁由 cicd 域的仓储负责，另有集成测试）。
type itProjects struct {
	scopes map[string]biz.Scope
	names  map[string]string
}

func (p itProjects) Resolve(_ context.Context, userID string) (biz.Scope, error) {
	if sc, ok := p.scopes[userID]; ok {
		return sc, nil
	}
	return biz.Scope{All: true}, nil
}
func (p itProjects) Lock(context.Context, txrun.Tx, string) error { return nil }
func (p itProjects) List(context.Context, string, string) ([]biz.ProjectOption, error) {
	return nil, nil
}

func (p itProjects) Names(_ context.Context, ids []string) ([]biz.ProjectOption, error) {
	out := make([]biz.ProjectOption, 0, len(ids))
	for _, id := range ids {
		if name, ok := p.names[id]; ok {
			out = append(out, biz.ProjectOption{ID: id, Name: name})
		}
	}
	return out, nil
}

// confirm 批准计划时的栈名确认：计划含销毁或替换时须等于栈名（不含时随意，统一给栈名）。
func (e *provEnv) confirm(planID string) string {
	e.t.Helper()
	p, err := e.plans.Get(context.Background(), e.creator, planID)
	if err != nil {
		e.t.Fatalf("get plan %s: %v", planID, err)
	}
	return e.stack(p.StackID).Name
}

// permitConfirm 批准销毁许可时的栈名确认（恒须等于栈名）。
func (e *provEnv) permitConfirm(permitID string) string {
	e.t.Helper()
	p, err := e.permits.Get(context.Background(), e.creator, permitID)
	if err != nil {
		e.t.Fatalf("get permit %s: %v", permitID, err)
	}
	return p.StackName
}

func (e *provEnv) exec(sql string, args ...any) {
	e.t.Helper()
	if _, err := e.d.Pool.Exec(context.Background(), sql, args...); err != nil {
		e.t.Fatalf("exec %q: %v", sql, err)
	}
}

func (e *provEnv) scalar(dst any, sql string, args ...any) {
	e.t.Helper()
	if err := e.d.Pool.QueryRow(context.Background(), sql, args...).Scan(dst); err != nil {
		e.t.Fatalf("query %q: %v", sql, err)
	}
}

func (e *provEnv) count(sql string, args ...any) int {
	e.t.Helper()
	var n int
	e.scalar(&n, sql, args...)
	return n
}

func (e *provEnv) newStack(name string, production bool) *biz.Stack {
	e.t.Helper()
	s, _, err := e.stacks.Create(context.Background(), e.creator, biz.StackCreate{
		Name: name, TemplateID: e.templateID, TemplateVersionID: e.versionID, AccountID: e.accountID, Region: "cn-test",
		Production: production, OwnerUser: e.creator,
		Variables: map[string]json.RawMessage{"name": json.RawMessage(`"a"`)},
		Secrets:   map[string]json.RawMessage{"password": json.RawMessage(`"it-plaintext-secret"`)},
	})
	if err != nil {
		e.t.Fatalf("create stack %s: %v", name, err)
	}
	return s
}

// newStackIn 建一个归属在交付项目 projectID 下的栈。
func (e *provEnv) newStackIn(name, projectID string, production bool) *biz.Stack {
	e.t.Helper()
	s, _, err := e.stacks.Create(context.Background(), e.creator, biz.StackCreate{
		Name: name, TemplateID: e.templateID, TemplateVersionID: e.versionID, AccountID: e.accountID, Region: "cn-test",
		Production: production, OwnerUser: e.creator, ProjectID: projectID,
		Variables: map[string]json.RawMessage{"name": json.RawMessage(`"a"`)},
		Secrets:   map[string]json.RawMessage{"password": json.RawMessage(`"it-plaintext-secret"`)},
	})
	if err != nil {
		e.t.Fatalf("create stack %s: %v", name, err)
	}
	return s
}

func (e *provEnv) stack(id string) *biz.Stack {
	e.t.Helper()
	d, err := e.stacks.Get(context.Background(), e.creator, id)
	if err != nil {
		e.t.Fatalf("get stack: %v", err)
	}
	return d.Stack
}

// engineFinish 模拟引擎结束一次运行（core 的角色无权写这些列，这里用测试库的超级用户）。
func (e *provEnv) engineFinish(runID, status, outcome string, applied bool, cs *pc.ChangeSet) {
	e.t.Helper()
	var raw, digest any
	if cs != nil {
		if err := cs.Normalize(); err != nil {
			e.t.Fatal(err)
		}
		d, err := cs.Digest()
		if err != nil {
			e.t.Fatal(err)
		}
		b, err := json.Marshal(cs)
		if err != nil {
			e.t.Fatal(err)
		}
		raw, digest = b, d
	}
	e.exec(`UPDATE provision_run SET status = $2, outcome = $3, applied = $4, changeset = $5, changeset_digest = $6,
		start_time = now(), finish_time = now() WHERE id = $1`, runID, status, outcome, applied, raw, digest)
}

// engineState 模拟引擎采纳一份状态：序号加一并追加一个状态版本。
func (e *provEnv) engineState(stackID, runID string, resources int) int64 {
	e.t.Helper()
	var serial int64
	e.scalar(&serial, `UPDATE provision_stack SET state_serial = state_serial + 1, resource_count = $2, state_lineage = 'it'
		WHERE id = $1 RETURNING state_serial`, stackID, resources)
	e.exec(`INSERT INTO provision_state_version (id, stack_id, serial, executor_serial, lineage, sha256, size, resource_count, content, run_id)
		VALUES ($1, $2, $3, $3, 'it', repeat('a', 64), 1, $4, '\x00', NULLIF($5, '')::uuid)`, itID(e.t), stackID, serial, resources, runID)
	return serial
}

func (e *provEnv) settleAll() {
	e.t.Helper()
	for {
		n, err := e.settle.Run(context.Background())
		if err != nil {
			e.t.Fatalf("settle.Run() error = %v", err)
		}
		if n == 0 {
			return
		}
	}
}

func creates(n int) *pc.ChangeSet {
	cs := &pc.ChangeSet{}
	for i := range n {
		cs.Resources = append(cs.Resources, pc.ResourceChange{
			Address: fmt.Sprintf("x_vm.a[%d]", i), Type: "x_vm", Provider: "registry.opentofu.org/hashicorp/x",
			Action: pc.ActionCreate, After: json.RawMessage(`{"name":"a"}`),
		})
	}
	return cs
}

func deletes(n int) *pc.ChangeSet {
	cs := creates(n)
	for i := range cs.Resources {
		cs.Resources[i].Action, cs.Resources[i].After = pc.ActionDelete, nil
	}
	return cs
}

// planned 提交计划 → 引擎结束 → 落账，返回生成的计划。
func (e *provEnv) planned(stackID string, cs *pc.ChangeSet) *biz.Plan {
	e.t.Helper()
	ctx := context.Background()
	run, err := e.runs.SubmitPlan(ctx, e.creator, stackID, "")
	if err != nil {
		e.t.Fatalf("SubmitPlan() error = %v", err)
	}
	e.engineFinish(run.ID, pc.RunSucceeded, pc.OutcomeOK, false, cs)
	e.settleAll()
	items, _, err := e.plans.List(ctx, e.creator, biz.PlanFilter{StackID: stackID, Page: 1, PageSize: 1})
	if err != nil || len(items) == 0 {
		e.t.Fatalf("plan not created: %v", err)
	}
	p, err := e.plans.Get(ctx, e.creator, items[0].ID)
	if err != nil {
		e.t.Fatal(err)
	}
	return p
}

// 凭据与敏感变量落库的是密文；列表与详情不带出任何取值。
func TestIntegration_SecretsSealed(t *testing.T) {
	e := newProvEnv(t)
	s := e.newStack("sealed", false)
	var readEnv, secrets []byte
	e.scalar(&readEnv, `SELECT read_env FROM provision_account WHERE id = $1`, e.accountID)
	e.scalar(&secrets, `SELECT secret_variables FROM provision_revision WHERE stack_id = $1`, s.ID)
	if len(readEnv) == 0 || bytes.Contains(readEnv, []byte("it-plaintext-credential")) {
		t.Fatal("account credential stored in plaintext")
	}
	if len(secrets) == 0 || bytes.Contains(secrets, []byte("it-plaintext-secret")) {
		t.Fatal("sensitive variable stored in plaintext")
	}
	d, err := e.stacks.Get(context.Background(), e.creator, s.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(d.Latest.SecretNames) != 1 || d.Latest.SecretNames[0] != "password" {
		t.Fatalf("secret names = %v", d.Latest.SecretNames)
	}
	if _, ok := d.Latest.Variables["password"]; ok {
		t.Fatal("sensitive variable leaked into plain variables")
	}
	// 沿用：不重新填写敏感变量保存新修订，密文原样带过去。
	rev, err := e.stacks.SaveRevision(context.Background(), e.creator, s.ID, biz.RevisionInput{
		Variables: map[string]json.RawMessage{"name": json.RawMessage(`"b"`)},
	})
	if err != nil {
		t.Fatalf("SaveRevision() error = %v", err)
	}
	var carried []byte
	e.scalar(&carried, `SELECT secret_variables FROM provision_revision WHERE id = $1`, rev.ID)
	if rev.Seq != 2 || !bytes.Equal(carried, secrets) || len(rev.SecretNames) != 1 {
		t.Fatalf("carry-over: seq=%d names=%v same=%v", rev.Seq, rev.SecretNames, bytes.Equal(carried, secrets))
	}
}

// N 个实例同时对同一个栈提交：恰好一个建单，其余得到 STACK_BUSY。
func TestIntegration_RacingSubmissions(t *testing.T) {
	e := newProvEnv(t)
	s := e.newStack("race", false)
	const n = 12
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		ok   int
		busy int
		errs []error
	)
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			var err error
			if i%2 == 0 {
				_, err = e.runs.SubmitPlan(context.Background(), e.creator, s.ID, "")
			} else {
				_, err = e.runs.SubmitCheck(context.Background(), e.creator, s.ID)
			}
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				ok++
			case errors.Is(err, biz.ErrStackBusy):
				busy++
			default:
				errs = append(errs, err)
			}
		}()
	}
	close(start)
	wg.Wait()
	if ok != 1 || busy != n-1 || len(errs) != 0 {
		t.Fatalf("ok=%d busy=%d errs=%v, want exactly one success", ok, busy, errs)
	}
	if got := e.count(`SELECT count(*) FROM provision_run WHERE stack_id = $1`, s.ID); got != 1 {
		t.Fatalf("runs = %d, want 1", got)
	}
	var status string
	e.scalar(&status, `SELECT status FROM provision_run WHERE stack_id = $1`, s.ID)
	if status != pc.RunQueued || e.stack(s.ID).ActiveRunID == "" {
		t.Fatalf("run status = %s, active run = %q", status, e.stack(s.ID).ActiveRunID)
	}
}

// 落账：计划 → 审批 → 派发 → 执行成功的整条链路上的状态迁移，以及并发落账只生效一次。
func TestIntegration_SettleTransitions(t *testing.T) {
	e := newProvEnv(t)
	ctx := context.Background()
	s := e.newStack("settle", false)

	// 计划类运行成功：建 pending 计划、占「当前计划」位、让出「在途运行」位。并发跑落账只建一个计划。
	run, err := e.runs.SubmitPlan(ctx, e.creator, s.ID, "")
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := e.settle.Run(ctx); n != 0 {
		t.Fatalf("settled %d runs before the run finished", n)
	}
	e.engineFinish(run.ID, pc.RunSucceeded, pc.OutcomeOK, false, creates(2))
	var wg sync.WaitGroup
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := e.settle.Run(ctx); err != nil {
				t.Errorf("settle.Run() error = %v", err)
			}
		}()
	}
	wg.Wait()
	if got := e.count(`SELECT count(*) FROM provision_plan WHERE stack_id = $1`, s.ID); got != 1 {
		t.Fatalf("plans = %d, want 1", got)
	}
	st := e.stack(s.ID)
	items, _, _ := e.plans.List(ctx, e.creator, biz.PlanFilter{StackID: s.ID, Page: 1, PageSize: 10})
	plan := items[0]
	if plan.Status != pc.PlanPending || plan.Counts.Create != 2 || st.ActivePlanID != plan.ID || st.ActiveRunID != "" || st.Status != pc.StackEmpty {
		t.Fatalf("after plan settle: plan=%s counts=%+v stack=%+v", plan.Status, plan.Counts, st)
	}
	// 有待审批的计划时不能再出计划，只读核对可以。
	if _, err := e.runs.SubmitPlan(ctx, e.creator, s.ID, ""); !errors.Is(err, biz.ErrStackBusy) {
		t.Fatalf("second plan: %v, want ErrStackBusy", err)
	}

	// 批准（非申请人）→ 派发：建 queued 的执行类运行，计划 applying。并发派发只建一个。
	approver := itID(t)
	if _, err := e.plans.Approve(ctx, e.creator, plan.ID, false, "", e.confirm(plan.ID)); !errors.Is(err, biz.ErrApprovalForbidden) {
		t.Fatalf("self approval: %v, want ErrApprovalForbidden", err)
	}
	if _, err := e.plans.Approve(ctx, approver, plan.ID, false, "ok", e.confirm(plan.ID)); err != nil {
		t.Fatalf("Approve() error = %v", err)
	}
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := e.launch.Run(ctx); err != nil {
				t.Errorf("launch.Run() error = %v", err)
			}
		}()
	}
	wg.Wait()
	if got := e.count(`SELECT count(*) FROM provision_run WHERE stack_id = $1 AND kind = 'apply'`, s.ID); got != 1 {
		t.Fatalf("apply runs = %d, want 1", got)
	}
	p, _ := e.plans.Get(ctx, e.creator, plan.ID)
	apply, err := e.runs.Get(ctx, e.creator, p.ApplyRunID)
	if err != nil || p.Status != pc.PlanApplying || apply.Status != pc.RunQueued || apply.PlanID != plan.ID || e.stack(s.ID).ActiveRunID != apply.ID {
		t.Fatalf("after launch: plan=%s apply=%+v err=%v", p.Status, apply, err)
	}

	// 执行成功：引擎写了两份状态（中间快照 + 最终），落账后只留最终那份并标 final；栈 synced、采纳修订。
	e.engineState(s.ID, apply.ID, 1)
	serial := e.engineState(s.ID, apply.ID, 2)
	e.engineFinish(apply.ID, pc.RunSucceeded, pc.OutcomeOK, true, nil)
	e.settleAll()
	st = e.stack(s.ID)
	p, _ = e.plans.Get(ctx, e.creator, plan.ID)
	if st.Status != pc.StackSynced || st.ActiveRunID != "" || st.ActivePlanID != "" || st.CurrentRevisionID != plan.RevisionID || p.Status != pc.PlanApplied {
		t.Fatalf("after apply settle: stack=%+v plan=%s", st, p.Status)
	}
	if got := e.count(`SELECT count(*) FROM provision_state_version WHERE stack_id = $1`, s.ID); got != 1 {
		t.Fatalf("state versions = %d, want 1 (intermediate pruned)", got)
	}
	if got := e.count(`SELECT count(*) FROM provision_state_version WHERE stack_id = $1 AND serial = $2 AND final`, s.ID, serial); got != 1 {
		t.Fatal("final state version not kept / not marked")
	}

	// 只读核对发现漂移 → drifted；计划被拒，状态同步可以；同步成功 → partial。
	check, err := e.runs.SubmitCheck(ctx, e.creator, s.ID)
	if err != nil {
		t.Fatal(err)
	}
	e.engineFinish(check.ID, pc.RunSucceeded, pc.OutcomeDrifted, false, nil)
	e.settleAll()
	if st = e.stack(s.ID); st.Status != pc.StackDrifted || st.LastCheckTime == nil {
		t.Fatalf("after drifted check: %+v", st)
	}
	if _, err := e.runs.SubmitPlan(ctx, e.creator, s.ID, ""); !errors.Is(err, biz.ErrStackState) {
		t.Fatalf("plan on drifted: %v, want ErrStackState", err)
	}
	// 「状态跟随实际」不再能直接提交：要走采纳申请，由另一个人批准。
	if _, err := e.runs.SubmitSync(ctx, e.creator, s.ID); !errors.Is(err, biz.ErrStackState) {
		t.Fatalf("direct sync: %v, want ErrStackState", err)
	}
	adopt, err := e.drifts.Request(ctx, e.creator, biz.ResolveInput{StackID: s.ID, Kind: pc.ResolveAdopt, Reason: "it"})
	if err != nil {
		t.Fatal(err)
	}
	if adopt, err = e.drifts.Approve(ctx, approver, adopt.ID, ""); err != nil {
		t.Fatal(err)
	}
	sync1, err := e.runs.Get(ctx, e.creator, adopt.RunID)
	if err != nil || sync1.Kind != pc.RunSync {
		t.Fatalf("adopt run: %+v %v", sync1, err)
	}
	e.engineState(s.ID, sync1.ID, 2)
	e.engineFinish(sync1.ID, pc.RunSucceeded, pc.OutcomeOK, false, nil)
	e.settleAll()
	if st = e.stack(s.ID); st.Status != pc.StackPartial {
		t.Fatalf("after sync: %s, want partial", st.Status)
	}

	// 执行类运行节点失联（unknown）：计划 failed、栈 needs_check、记下结果未知的运行；绝不重派。
	plan2 := e.planned(s.ID, creates(1))
	if _, err := e.plans.Approve(ctx, approver, plan2.ID, false, "", e.confirm(plan2.ID)); err != nil {
		t.Fatal(err)
	}
	if _, err := e.launch.Run(ctx); err != nil {
		t.Fatal(err)
	}
	p2, _ := e.plans.Get(ctx, e.creator, plan2.ID)
	e.engineFinish(p2.ApplyRunID, pc.RunUnknown, "", true, nil)
	e.settleAll()
	st = e.stack(s.ID)
	p2, _ = e.plans.Get(ctx, e.creator, plan2.ID)
	if st.Status != pc.StackNeedsCheck || st.UnknownRunID != p2.ApplyRunID || st.ActivePlanID != "" || p2.Status != pc.PlanFailed {
		t.Fatalf("after unknown apply: stack=%+v plan=%s", st, p2.Status)
	}
	if n, _ := e.launch.Run(ctx); n != 0 {
		t.Fatalf("launcher acted on a failed plan (%d)", n)
	}
	if got := e.count(`SELECT count(*) FROM provision_run WHERE stack_id = $1 AND kind = 'apply'`, s.ID); got != 2 {
		t.Fatalf("apply runs = %d, want 2 (no retry)", got)
	}
	// 每次栈状态变化都有一条留痕。
	if got := e.count(`SELECT count(*) FROM audit_event WHERE module = 'provision' AND object_type = 'stack' AND action = 'status' AND object_id = $1`, s.ID); got != 4 {
		t.Fatalf("stack status audit rows = %d, want 4 (synced, drifted, partial, needs_check)", got)
	}
	if got := e.count(`SELECT count(*) FROM provision_run WHERE stack_id = $1 AND settle_time IS NULL`, s.ID); got != 0 {
		t.Fatalf("%d runs left unsettled", got)
	}
}

// 守卫拦截的计划不占「当前计划」位，也不能审批；受保护资源的销毁要靠许可放行并升级审批。
func TestIntegration_GuardAndPermit(t *testing.T) {
	e := newProvEnv(t)
	ctx := context.Background()
	s := e.newStack("guard", false)
	e.engineState(s.ID, "", 0) // 占位：下面直接把栈摆成已同步、有一个数据库资源
	e.exec(`UPDATE provision_stack SET status = 'synced', resource_count = 1 WHERE id = $1`, s.ID)
	e.exec(`INSERT INTO provision_stack_resource (stack_id, address, type, external_id) VALUES ($1, 'x_db.main', 'x_db', 'db-1')`, s.ID)
	destroy := func() *pc.ChangeSet {
		return &pc.ChangeSet{Resources: []pc.ResourceChange{{Address: "x_db.main", Type: "x_db", Action: pc.ActionDelete, ExternalID: "db-1"}}}
	}

	blocked := e.planned(s.ID, destroy())
	if blocked.Status != pc.PlanBlocked || e.stack(s.ID).ActivePlanID != "" {
		t.Fatalf("plan without permit: %s, active plan %q", blocked.Status, e.stack(s.ID).ActivePlanID)
	}
	if _, err := e.plans.Approve(ctx, itID(t), blocked.ID, true, "", e.confirm(blocked.ID)); !errors.Is(err, biz.ErrPlanState) {
		t.Fatalf("approve blocked plan: %v, want ErrPlanState", err)
	}

	permit, err := e.permits.Create(ctx, e.creator, biz.PermitInput{StackID: s.ID, Addresses: []string{"x_db.main"}, Reason: "retire", BackupNote: "snap-1"})
	if err != nil {
		t.Fatalf("create permit: %v", err)
	}
	if len(permit.Targets) != 1 || permit.Targets[0].ExternalID != "db-1" {
		t.Fatalf("permit targets = %+v", permit.Targets)
	}
	if _, err := e.permits.Approve(ctx, e.creator, permit.ID, true, "", e.permitConfirm(permit.ID)); !errors.Is(err, biz.ErrApprovalForbidden) {
		t.Fatalf("self-approve permit: %v", err)
	}
	if _, err := e.permits.Create(ctx, e.creator, biz.PermitInput{StackID: s.ID, Addresses: []string{"x_db.nope"}, Reason: "r", BackupNote: "b"}); !errors.Is(err, biz.ErrInvalid) {
		t.Fatalf("permit for unknown address: %v", err)
	}
	if permit, err = e.permits.Approve(ctx, itID(t), permit.ID, false, "", e.permitConfirm(permit.ID)); err != nil || permit.Status != pc.PermitApproved {
		t.Fatalf("approve permit: %v %+v", err, permit)
	}

	allowed := e.planned(s.ID, destroy())
	if allowed.Status != pc.PlanPending || !allowed.Elevated || allowed.PermitID != permit.ID {
		t.Fatalf("plan with permit: %+v", allowed)
	}
	if permit, _ = e.permits.Get(ctx, e.creator, permit.ID); permit.Status != pc.PermitUsed || permit.UsedPlanID != allowed.ID {
		t.Fatalf("permit after use: %+v", permit)
	}
	// 许可单次有效：撤回这个计划后再出同样的计划，又被拦截。
	if _, err := e.plans.Withdraw(ctx, e.creator, allowed.ID, false); err != nil {
		t.Fatal(err)
	}
	if again := e.planned(s.ID, destroy()); again.Status != pc.PlanBlocked {
		t.Fatalf("permit reused: plan is %s", again.Status)
	}
}

// 审批门槛在并发下不被越过、不重复计数。
func TestIntegration_ApprovalThresholds(t *testing.T) {
	e := newProvEnv(t)
	ctx := context.Background()

	// 普通计划：5 个人同时批准，恰好一人生效，其余发现计划已不是待审批。
	normal := e.planned(e.newStack("approve-normal", false).ID, creates(1))
	approveAll := func(planID string, users []string, elevated func(i int) bool) (ok, state int, other []error) {
		var (
			wg sync.WaitGroup
			mu sync.Mutex
		)
		start := make(chan struct{})
		for i, u := range users {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				_, err := e.plans.Approve(ctx, u, planID, elevated(i), "", e.confirm(planID))
				mu.Lock()
				defer mu.Unlock()
				switch {
				case err == nil:
					ok++
				case errors.Is(err, biz.ErrPlanState):
					state++
				default:
					other = append(other, err)
				}
			}()
		}
		close(start)
		wg.Wait()
		return ok, state, other
	}
	users := []string{itID(t), itID(t), itID(t), itID(t), itID(t)}
	ok, state, other := approveAll(normal.ID, users, func(int) bool { return false })
	if ok != 1 || state != 4 || len(other) != 0 {
		t.Fatalf("normal plan: ok=%d state=%d other=%v", ok, state, other)
	}
	if got := e.count(`SELECT count(*) FROM provision_approval WHERE target_id = $1`, normal.ID); got != 1 {
		t.Fatalf("approval rows = %d, want 1", got)
	}

	// 升级审批的计划（销毁 6 个资源）：再多普通批准也不够。
	elevated := e.planned(e.newStack("approve-elevated", false).ID, deletes(6))
	if !elevated.Elevated || elevated.Status != pc.PlanPending {
		t.Fatalf("elevated plan = %+v", elevated)
	}
	ok, state, other = approveAll(elevated.ID, users[:4], func(int) bool { return false })
	if ok != 4 || state != 0 || len(other) != 0 {
		t.Fatalf("normal approvals on elevated plan: ok=%d state=%d other=%v", ok, state, other)
	}
	if p, _ := e.plans.Get(ctx, e.creator, elevated.ID); p.Status != pc.PlanPending {
		t.Fatalf("elevated plan approved by normal approvers only: %s", p.Status)
	}
	// 同一个人同时点两次升级批准：只算一次。
	same := itID(t)
	ok, state, other = approveAll(elevated.ID, []string{same, same}, func(int) bool { return true })
	if ok != 1 || len(other)+state != 1 {
		t.Fatalf("double click: ok=%d state=%d other=%v", ok, state, other)
	}
	if len(other) == 1 && !errors.Is(other[0], biz.ErrAlreadyVoted) {
		t.Fatalf("double click error = %v, want ErrAlreadyVoted", other[0])
	}
	p, _ := e.plans.Get(ctx, e.creator, elevated.ID)
	if p.Status != pc.PlanApproved || len(p.Approvals) != 5 {
		t.Fatalf("elevated plan: %s with %d approvals", p.Status, len(p.Approvals))
	}

	// 升级审批的计划只有一个升级批准人：不够（需要两个不同的人）。
	lone := e.planned(e.newStack("approve-lone", false).ID, deletes(6))
	if p, err := e.plans.Approve(ctx, itID(t), lone.ID, true, "", e.confirm(lone.ID)); err != nil || p.Status != pc.PlanPending {
		t.Fatalf("lone elevated approval: %v %s", err, p.Status)
	}
	// 拒绝：计划未通过并让出「当前计划」位。
	if p, err := e.plans.Reject(ctx, itID(t), lone.ID, "no"); err != nil || p.Status != pc.PlanRejected || e.stack(lone.StackID).ActivePlanID != "" {
		t.Fatalf("reject: %v %+v", err, p)
	}

	// 生产环境栈的销毁许可：两个不同的人且至少一人升级批准；关掉「禁止销毁」的人不能批。
	prod := e.newStack("approve-permit", true)
	e.engineState(prod.ID, "", 1)
	e.exec(`UPDATE provision_stack SET status = 'synced' WHERE id = $1`, prod.ID)
	off := itID(t)
	cur := e.stack(prod.ID)
	if !cur.DestroyProtect {
		t.Fatal("production stack must have destroy protection on")
	}
	if _, err := e.stacks.Update(ctx, off, prod.ID, biz.StackUpdate{OwnerUser: cur.OwnerUser, Tier: cur.Tier, DestroyProtect: false}, cur.Version); err != nil {
		t.Fatalf("turn protection off: %v", err)
	}
	permit, err := e.permits.Create(ctx, e.creator, biz.PermitInput{StackID: prod.ID, WholeStack: true, Reason: "retire", BackupNote: "none needed: test"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.permits.Approve(ctx, off, permit.ID, true, "", e.permitConfirm(permit.ID)); !errors.Is(err, biz.ErrApprovalForbidden) {
		t.Fatalf("protect-off user approving: %v, want ErrApprovalForbidden", err)
	}
	if got, err := e.permits.Approve(ctx, users[0], permit.ID, false, "", e.permitConfirm(permit.ID)); err != nil || got.Status != pc.PermitPending {
		t.Fatalf("first permit approval: %v %s", err, got.Status)
	}
	if got, err := e.permits.Approve(ctx, users[1], permit.ID, false, "", e.permitConfirm(permit.ID)); err != nil || got.Status != pc.PermitPending {
		t.Fatalf("second normal permit approval: %v %s", err, got.Status)
	}
	if got, err := e.permits.Approve(ctx, users[2], permit.ID, true, "", e.permitConfirm(permit.ID)); err != nil || got.Status != pc.PermitApproved {
		t.Fatalf("elevated permit approval: %v %s", err, got.Status)
	}
}

// 派发前复核：状态序号在计划之后变过 → 作废，不建执行类运行；全局暂停 → 留着，解除后派发。
func TestIntegration_LauncherVoidsOnSerialChange(t *testing.T) {
	e := newProvEnv(t)
	ctx := context.Background()
	approver := itID(t)

	s := e.newStack("launch-void", false)
	plan := e.planned(s.ID, creates(1))
	if _, err := e.plans.Approve(ctx, approver, plan.ID, false, "", e.confirm(plan.ID)); err != nil {
		t.Fatal(err)
	}
	e.exec(`UPDATE provision_stack SET state_serial = state_serial + 1 WHERE id = $1`, s.ID)
	n, err := e.launch.Run(ctx)
	if err != nil || n != 1 {
		t.Fatalf("launch.Run() = %d, %v", n, err)
	}
	p, _ := e.plans.Get(ctx, e.creator, plan.ID)
	if p.Status != pc.PlanVoid || p.VoidReason != "状态在计划之后变过" || e.stack(s.ID).ActivePlanID != "" {
		t.Fatalf("plan = %s (%q), active plan %q", p.Status, p.VoidReason, e.stack(s.ID).ActivePlanID)
	}
	if got := e.count(`SELECT count(*) FROM provision_run WHERE kind = 'apply'`); got != 0 {
		t.Fatalf("apply runs = %d, want 0", got)
	}

	s2 := e.newStack("launch-paused", false)
	plan2 := e.planned(s2.ID, creates(1))
	if _, err := e.plans.Approve(ctx, approver, plan2.ID, false, "", e.confirm(plan2.ID)); err != nil {
		t.Fatal(err)
	}
	if _, err := e.control.Pause(ctx, approver, "incident"); err != nil {
		t.Fatal(err)
	}
	if n, err := e.launch.Run(ctx); err != nil || n != 0 {
		t.Fatalf("launch while paused = %d, %v", n, err)
	}
	if p, _ := e.plans.Get(ctx, e.creator, plan2.ID); p.Status != pc.PlanApproved {
		t.Fatalf("paused plan = %s, want approved", p.Status)
	}
	if _, err := e.control.Resume(ctx, approver); err != nil {
		t.Fatal(err)
	}
	if n, err := e.launch.Run(ctx); err != nil || n != 1 {
		t.Fatalf("launch after resume = %d, %v", n, err)
	}
	if p, _ := e.plans.Get(ctx, e.creator, plan2.ID); p.Status != pc.PlanApplying {
		t.Fatalf("resumed plan = %s, want applying", p.Status)
	}
	// 排队中的执行可以撤销：落账后计划作废。
	p2, _ := e.plans.Get(ctx, e.creator, plan2.ID)
	if err := e.runs.Cancel(ctx, approver, p2.ApplyRunID); err != nil {
		t.Fatalf("Cancel() error = %v", err)
	}
	e.settleAll()
	if p, _ := e.plans.Get(ctx, e.creator, plan2.ID); p.Status != pc.PlanVoid || e.stack(s2.ID).ActiveRunID != "" {
		t.Fatalf("after cancel: plan %s", p.Status)
	}
}

// 过期：积压超过一批时循环持续推进，直到清空。
func TestIntegration_ExpireProgressesPastOneBatch(t *testing.T) {
	e := newProvEnv(t)
	ctx := context.Background()
	s := e.newStack("expire", false)
	var rev string
	e.scalar(&rev, `SELECT id::text FROM provision_revision WHERE stack_id = $1`, s.ID)
	const n = 57
	e.exec(`INSERT INTO provision_run (id, stack_id, account_id, revision_id, kind, status, timeout_s, finish_time, settle_time)
		SELECT gen_random_uuid(), $1, $2, $3, 'plan', 'succeeded', 600, now(), now() FROM generate_series(1, $4)`, s.ID, e.accountID, rev, n)
	e.exec(`INSERT INTO provision_plan (id, stack_id, revision_id, run_id, status, base_serial, changeset, changeset_digest, expire_time)
		SELECT gen_random_uuid(), stack_id, revision_id, id, 'pending', 0, '{"resources":[]}', repeat('0', 64), now() - interval '1 minute'
		  FROM provision_run WHERE stack_id = $1`, s.ID)
	live := e.planned(e.newStack("expire-live", false).ID, creates(1))
	total := 0
	for round := 0; ; round++ {
		got, err := e.expire.Run(ctx)
		if err != nil {
			t.Fatalf("expire.Run() error = %v", err)
		}
		if got == 0 {
			break
		}
		total += got
		if round > 5 {
			t.Fatal("expire loop does not converge")
		}
	}
	if total != n || e.count(`SELECT count(*) FROM provision_plan WHERE status = 'expired'`) != n {
		t.Fatalf("expired %d plans, want %d", total, n)
	}
	if p, _ := e.plans.Get(ctx, e.creator, live.ID); p.Status != pc.PlanPending {
		t.Fatalf("unexpired plan touched: %s", p.Status)
	}
}

// 声明恢复：纪元加一，开着的计划作废、许可撤销、排队的运行撤销，有状态的栈进入需要核对；之后只有核对通过才能再出计划。
func TestIntegration_DeclareRecovery(t *testing.T) {
	e := newProvEnv(t)
	ctx := context.Background()
	admin := itID(t)

	withPlan := e.newStack("rec-plan", false)
	e.engineState(withPlan.ID, "", 1)
	e.exec(`UPDATE provision_stack SET status = 'synced' WHERE id = $1`, withPlan.ID)
	e.exec(`INSERT INTO provision_stack_resource (stack_id, address, type) VALUES ($1, 'x_vm.a', 'x_vm')`, withPlan.ID)
	plan := e.planned(withPlan.ID, creates(1))
	permit, err := e.permits.Create(ctx, e.creator, biz.PermitInput{StackID: withPlan.ID, Addresses: []string{"x_vm.a"}, Reason: "r", BackupNote: "b"})
	if err != nil {
		t.Fatal(err)
	}
	queued := e.newStack("rec-queued", false)
	run, err := e.runs.SubmitPlan(ctx, e.creator, queued.ID, "")
	if err != nil {
		t.Fatal(err)
	}

	if _, err := e.control.DeclareRecovery(ctx, admin, "recover", 0); !errors.Is(err, biz.ErrConfirmMismatch) {
		t.Fatalf("wrong confirmation: %v", err)
	}
	if _, err := e.control.DeclareRecovery(ctx, admin, biz.RecoveryConfirmText, 7); !errors.Is(err, biz.ErrVersionConflict) {
		t.Fatalf("wrong epoch: %v", err)
	}
	ctl, err := e.control.DeclareRecovery(ctx, admin, biz.RecoveryConfirmText, 0)
	if err != nil || ctl.RecoveryEpoch != 1 || ctl.RecoveryUser != admin {
		t.Fatalf("DeclareRecovery() = %+v, %v", ctl, err)
	}
	// 重复点击（仍带旧纪元）不会再加一次。
	if _, err := e.control.DeclareRecovery(ctx, admin, biz.RecoveryConfirmText, 0); !errors.Is(err, biz.ErrVersionConflict) {
		t.Fatalf("repeat: %v", err)
	}

	if p, _ := e.plans.Get(ctx, e.creator, plan.ID); p.Status != pc.PlanVoid {
		t.Fatalf("plan = %s, want void", p.Status)
	}
	if p, _ := e.permits.Get(ctx, e.creator, permit.ID); p.Status != pc.PermitRevoked {
		t.Fatalf("permit = %s, want revoked", p.Status)
	}
	if r, _ := e.runs.Get(ctx, e.creator, run.ID); r.Status != pc.RunCanceled {
		t.Fatalf("queued run = %s, want canceled", r.Status)
	}
	st := e.stack(withPlan.ID)
	if st.Status != pc.StackNeedsCheck || st.ActivePlanID != "" || !st.RecoveryPending {
		t.Fatalf("stateful stack after recovery: %+v", st)
	}
	if got := e.count(`SELECT count(*) FROM audit_event WHERE module = 'provision' AND object_type = 'stack' AND action = 'status' AND object_id = $1`, withPlan.ID); got != 1 {
		t.Fatalf("stack status audit rows = %d, want 1", got)
	}
	if got := e.count(`SELECT count(*) FROM audit_event WHERE module = 'provision' AND object_type = 'control' AND action = 'declare_recovery'`); got != 1 {
		t.Fatalf("declare_recovery audit rows = %d, want 1", got)
	}
	// 被撤销的排队运行由落账循环让出「在途运行」位。
	e.settleAll()
	if st := e.stack(queued.ID); st.ActiveRunID != "" || st.Status != pc.StackEmpty || !st.RecoveryPending {
		t.Fatalf("empty stack after recovery: %+v", st)
	}

	// 核对之前不能出计划、不能批准旧纪元的东西；核对通过后恢复。
	for _, id := range []string{withPlan.ID, queued.ID} {
		if _, err := e.runs.SubmitPlan(ctx, e.creator, id, ""); !errors.Is(err, biz.ErrStackState) {
			t.Fatalf("plan before check: %v, want ErrStackState", err)
		}
	}
	check, err := e.runs.SubmitCheck(ctx, e.creator, withPlan.ID)
	if err != nil {
		t.Fatalf("check after recovery: %v", err)
	}
	e.engineFinish(check.ID, pc.RunSucceeded, pc.OutcomeOK, false, nil)
	e.settleAll()
	st = e.stack(withPlan.ID)
	if st.Status != pc.StackSynced || st.RecoveryPending {
		t.Fatalf("after check: %+v", st)
	}
	if _, err := e.runs.SubmitPlan(ctx, e.creator, withPlan.ID, ""); err != nil {
		t.Fatalf("plan after check: %v", err)
	}
}

// 数据范围：归属了交付项目的栈只对该项目里有档位的用户可见，改要开发档、生产环境的栈要发布档；没有归属项目的
// 栈谁都能看、能改。计划、运行的入口与列表同样只认可见的栈。
func TestIntegration_DataScope(t *testing.T) {
	const (
		dev   = "018f3e1a-0f00-7000-8000-0000000000d1" // 两个项目里都只有开发档
		rel   = "018f3e1a-0f00-7000-8000-0000000000d2" // 生产项目里有发布档
		pDev  = "018f3e1a-0f00-7000-8000-0000000000e1"
		pProd = "018f3e1a-0f00-7000-8000-0000000000e2"
		pNone = "018f3e1a-0f00-7000-8000-0000000000e3"
	)
	e := newProvEnvWith(t, itProjects{
		scopes: map[string]biz.Scope{
			dev: {Levels: map[string]int32{pDev: biz.LevelWrite, pProd: biz.LevelWrite}},
			rel: {Levels: map[string]int32{pProd: biz.LevelWriteProduction}},
		},
		names: map[string]string{pDev: "开发项目", pProd: "生产项目", pNone: "别的项目"},
	})
	ctx := context.Background()
	inDev := e.newStackIn("scope-dev", pDev, false)
	inProd := e.newStackIn("scope-prod", pProd, true)
	inNone := e.newStackIn("scope-none", pNone, false)
	noProject := e.newStack("scope-free", false)

	// 可见性：看得到自己有档位的项目的栈与没有归属的栈；别的项目里的栈按不存在返回。
	if _, err := e.stacks.Get(ctx, dev, inDev.ID); err != nil {
		t.Fatalf("get a stack in a visible project: %v", err)
	}
	if _, err := e.stacks.Get(ctx, dev, inNone.ID); !errors.Is(err, biz.ErrNotFound) {
		t.Fatalf("get a stack in an invisible project: %v, want ErrNotFound", err)
	}
	items, total, err := e.stacks.List(ctx, dev, biz.StackFilter{Page: 1, PageSize: 50})
	if err != nil || total != 3 || len(items) != 3 {
		t.Fatalf("list for a scoped user: total = %d, items = %d, err = %v, want 3", total, len(items), err)
	}
	for _, s := range items {
		if s.ID == inDev.ID && s.ProjectName != "开发项目" {
			t.Errorf("project name = %q, want 开发项目", s.ProjectName)
		}
		if s.ID == inNone.ID {
			t.Errorf("list must not return a stack in an invisible project")
		}
	}
	if _, total, err = e.stacks.List(ctx, dev, biz.StackFilter{ProjectID: pDev, Page: 1, PageSize: 50}); err != nil || total != 1 {
		t.Fatalf("filter by project: total = %d, err = %v, want 1", total, err)
	}
	if _, total, err = e.stacks.List(ctx, dev, biz.StackFilter{NoProject: true, Page: 1, PageSize: 50}); err != nil || total != 1 {
		t.Fatalf("filter by no project: total = %d, err = %v, want 1", total, err)
	}

	// 改动：开发档够改非生产环境的栈，不够改生产环境的栈；生产环境的栈要发布档。
	if _, err := e.stacks.Update(ctx, dev, inDev.ID, biz.StackUpdate{Tier: pc.TierStandard, OwnerUser: e.creator}, e.stack(inDev.ID).Version); err != nil {
		t.Fatalf("update a non-production stack with a develop level: %v", err)
	}
	if _, err := e.stacks.Update(ctx, dev, inProd.ID, biz.StackUpdate{Tier: pc.TierStandard, OwnerUser: e.creator}, e.stack(inProd.ID).Version); !errors.Is(err, biz.ErrForbidden) {
		t.Fatalf("update a production stack with a develop level: %v, want ErrForbidden", err)
	}
	if _, err := e.stacks.Update(ctx, dev, inNone.ID, biz.StackUpdate{Tier: pc.TierStandard, OwnerUser: e.creator}, e.stack(inNone.ID).Version); !errors.Is(err, biz.ErrNotFound) {
		t.Fatalf("update an invisible stack: %v, want ErrNotFound", err)
	}
	if _, err := e.stacks.Update(ctx, rel, inProd.ID, biz.StackUpdate{Tier: pc.TierStandard, OwnerUser: e.creator}, e.stack(inProd.ID).Version); err != nil {
		t.Fatalf("update a production stack with a release level: %v", err)
	}
	// 归属不能改到自己没有档位的项目；没有归属的栈改到有档位的项目可以。
	bad := pNone
	if _, err := e.stacks.Update(ctx, dev, noProject.ID, biz.StackUpdate{Tier: pc.TierStandard, OwnerUser: e.creator, ProjectID: &bad}, e.stack(noProject.ID).Version); !errors.Is(err, biz.ErrForbidden) {
		t.Fatalf("move a stack into a project without a level: %v, want ErrForbidden", err)
	}
	good := pDev
	if _, err := e.stacks.Update(ctx, dev, noProject.ID, biz.StackUpdate{Tier: pc.TierStandard, OwnerUser: e.creator, ProjectID: &good}, e.stack(noProject.ID).Version); err != nil {
		t.Fatalf("move a stack into a visible project: %v", err)
	}

	// 提交运行：看不到的栈提交不了；计划、运行的列表只列可见的栈的。
	if _, err := e.runs.SubmitPlan(ctx, dev, inNone.ID, ""); !errors.Is(err, biz.ErrNotFound) {
		t.Fatalf("submit on an invisible stack: %v, want ErrNotFound", err)
	}
	e.planned(inDev.ID, creates(1))
	e.planned(inProd.ID, creates(1))
	e.planned(inNone.ID, creates(1))
	if _, total, err = e.plans.List(ctx, dev, biz.PlanFilter{Page: 1, PageSize: 50}); err != nil || total != 2 {
		t.Fatalf("plans for a scoped user: total = %d, err = %v, want 2", total, err)
	}
	// 三次计划各产生一个运行，看不见的那个栈的运行不在列表里。
	if _, total, err = e.runs.List(ctx, dev, biz.RunFilter{Page: 1, PageSize: 50}); err != nil || total != 2 {
		t.Fatalf("runs for a scoped user: total = %d, err = %v, want 2", total, err)
	}
}

// 恢复后的一致性检查：声明恢复之后一次给全部待核对的栈提交只读核对（已销毁的除外）；栈上已有在途运行时跳过。
func TestIntegration_RecoveryChecks(t *testing.T) {
	e := newProvEnv(t)
	ctx := context.Background()
	admin := itID(t)
	stateful := make([]*biz.Stack, 0, 2)
	for _, name := range []string{"rc-a", "rc-b"} {
		s := e.newStack(name, false)
		e.engineState(s.ID, "", 1)
		e.exec(`UPDATE provision_stack SET status = 'synced' WHERE id = $1`, s.ID)
		stateful = append(stateful, s)
	}
	empty := e.newStack("rc-empty", false)
	gone := e.newStack("rc-gone", false)
	e.exec(`UPDATE provision_stack SET status = 'destroyed' WHERE id = $1`, gone.ID)

	if _, err := e.control.DeclareRecovery(ctx, admin, biz.RecoveryConfirmText, 0); err != nil {
		t.Fatalf("declare recovery: %v", err)
	}
	submitted, skipped, err := e.control.RecoveryChecks(ctx, admin)
	if err != nil || submitted != 3 || skipped != 0 {
		t.Fatalf("RecoveryChecks() = %d submitted, %d skipped, %v; want 3, 0", submitted, skipped, err)
	}
	for _, s := range append(stateful, empty) {
		if st := e.stack(s.ID); st.ActiveRunID == "" {
			t.Errorf("stack %s has no check run after RecoveryChecks", s.Name)
		}
	}
	if st := e.stack(gone.ID); st.ActiveRunID != "" {
		t.Errorf("a destroyed stack must not get a check run")
	}
	// 栈上都有在途运行了：再发起一次不取它们（不占一批的名额），不报错。
	if submitted, skipped, err = e.control.RecoveryChecks(ctx, admin); err != nil || submitted != 0 || skipped != 0 {
		t.Fatalf("second RecoveryChecks() = %d submitted, %d skipped, %v; want 0, 0", submitted, skipped, err)
	}
	// 执行节点概况随全局控制一起返回：测试库里没有启用的节点。
	ctl, runners, err := e.control.Get(ctx)
	if err != nil || ctl.RecoveryEpoch != 1 || runners.Registered != 0 || runners.Online != 0 {
		t.Fatalf("Get() = %+v, %+v, %v", ctl, runners, err)
	}
}

// 恢复到旧的状态版本：申请（一个栈至多一份未了结的）→ 另一人批准（申请人不能批准、须输入栈名称、栈不能有在途
// 运行）→ 批准时当前计划作废、栈进入「需要核对」，恢复完成之前不接受新的运行 → 引擎恢复后可以核对。
func TestIntegration_StateRestore(t *testing.T) {
	e := newProvEnv(t)
	ctx := context.Background()
	reviewer := itID(t)
	s := e.newStack("restore-a", false)
	e.engineState(s.ID, "", 1)
	e.engineState(s.ID, "", 2)
	e.exec(`UPDATE provision_stack SET status = 'synced' WHERE id = $1`, s.ID)

	for name, serial := range map[string]int64{"current version": 2, "future version": 3, "zero": 0} {
		if _, err := e.restores.Request(ctx, e.creator, s.ID, serial, "roll back"); !errors.Is(err, biz.ErrInvalid) {
			t.Errorf("%s: Request() error = %v, want invalid", name, err)
		}
	}
	r, err := e.restores.Request(ctx, e.creator, s.ID, 1, " roll back ")
	if err != nil {
		t.Fatalf("Request() error = %v", err)
	}
	if r.Status != pc.StateRestorePending || r.Serial != 1 || r.Reason != "roll back" || r.RequestUser != e.creator || r.SHA256 == "" {
		t.Fatalf("restore = %+v", r)
	}
	if _, err := e.restores.Request(ctx, reviewer, s.ID, 1, "again"); !errors.Is(err, biz.ErrStateRestoreState) {
		t.Fatalf("second open request error = %v, want state conflict", err)
	}
	if items, total, err := e.restores.List(ctx, e.creator, s.ID, 1, 10); err != nil || total != 1 || items[0].ID != r.ID {
		t.Fatalf("List() = %d, %v", total, err)
	}

	// 有一份待审批的计划占着「当前计划」位。
	plan := e.planned(s.ID, creates(1))
	if plan.Status != pc.PlanPending {
		t.Fatalf("plan status = %s", plan.Status)
	}

	if _, err := e.restores.Approve(ctx, e.creator, r.ID, "ok", s.Name); !errors.Is(err, biz.ErrApprovalForbidden) {
		t.Fatalf("self approval error = %v", err)
	}
	if _, err := e.restores.Approve(ctx, reviewer, r.ID, "ok", "wrong-name"); !errors.Is(err, biz.ErrConfirmMismatch) {
		t.Fatalf("wrong confirm name error = %v", err)
	}
	// 栈有在途运行时不能批准。
	check, err := e.runs.SubmitCheck(ctx, e.creator, s.ID)
	if err != nil {
		t.Fatalf("SubmitCheck() error = %v", err)
	}
	if _, err := e.restores.Approve(ctx, reviewer, r.ID, "ok", s.Name); !errors.Is(err, biz.ErrStackBusy) {
		t.Fatalf("approval while a run is in progress error = %v", err)
	}
	e.engineFinish(check.ID, pc.RunSucceeded, pc.OutcomeOK, false, nil)
	e.settleAll()

	out, err := e.restores.Approve(ctx, reviewer, r.ID, "verified with the owner", s.Name)
	if err != nil {
		t.Fatalf("Approve() error = %v", err)
	}
	if out.Status != pc.StateRestoreApproved || out.ReviewUser != reviewer || out.ReviewTime == nil {
		t.Fatalf("approved restore = %+v", out)
	}
	st := e.stack(s.ID)
	if st.Status != pc.StackNeedsCheck || st.ActivePlanID != "" {
		t.Fatalf("stack after approval: status %s, active plan %q", st.Status, st.ActivePlanID)
	}
	if p, err := e.plans.Get(ctx, e.creator, plan.ID); err != nil || p.Status != pc.PlanVoid {
		t.Fatalf("plan after approval = %v, %v", p, err)
	}
	if _, err := e.restores.Approve(ctx, reviewer, r.ID, "again", s.Name); !errors.Is(err, biz.ErrStateRestoreState) {
		t.Fatalf("second approval error = %v", err)
	}
	// 已批准、尚未恢复完：不接受新的运行。
	if _, err := e.runs.SubmitCheck(ctx, e.creator, s.ID); !errors.Is(err, biz.ErrStackBusy) {
		t.Fatalf("submit while a restore is being applied error = %v", err)
	}

	// 引擎恢复完成（这里用测试库的超级用户模拟）：可以核对了，申请也可以再提。
	serial := e.engineState(s.ID, "", 1)
	e.exec(`UPDATE provision_state_restore SET status = 'restored', result_serial = $2, done_time = now() WHERE id = $1`, r.ID, serial)
	if _, err := e.runs.SubmitCheck(ctx, e.creator, s.ID); err != nil {
		t.Fatalf("SubmitCheck() after the restore error = %v", err)
	}
	if n := e.count(`SELECT count(*) FROM audit_event WHERE module = 'provision' AND object_type = 'state_restore' AND object_id = $1`, r.ID); n != 2 {
		t.Fatalf("audit rows for the restore = %d, want create + approve", n)
	}

	// 驳回：待审批与已批准的都可以；了结之后不能再动。
	r2, err := e.restores.Request(ctx, e.creator, s.ID, 2, "second")
	if err != nil {
		t.Fatalf("second Request() error = %v", err)
	}
	if out, err := e.restores.Reject(ctx, reviewer, r2.ID, "not needed"); err != nil || out.Status != pc.StateRestoreRejected {
		t.Fatalf("Reject() = %v, %v", out, err)
	}
	if _, err := e.restores.Reject(ctx, reviewer, r2.ID, "again"); !errors.Is(err, biz.ErrStateRestoreState) {
		t.Fatalf("second reject error = %v", err)
	}
}
