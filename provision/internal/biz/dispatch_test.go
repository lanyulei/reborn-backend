package biz_test

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"
	"github.com/lanyulei/reborn/backend/provision/internal/biztest"
)

func TestAdmit(t *testing.T) {
	d := biz.NewDispatcher(biztest.NewCipher(), time.Minute, 5*time.Minute, 0)
	base := func() *biz.Candidate {
		return &biz.Candidate{
			Run:     biz.QueuedRun{ID: runID(1), StackID: stackID, Kind: provisioncontract.RunApply, BaseSerial: 4, RecoveryEpoch: 2},
			Control: biz.Control{RecoveryEpoch: 2},
			Account: biz.Account{MaxConcurrency: 2, Running: 1},
			Stack:   &biz.StackGate{ActiveRunID: runID(1), StateSerial: 4},
		}
	}
	cases := []struct {
		name    string
		mut     func(c *biz.Candidate)
		skip    bool
		outcome string
	}{
		{name: "ok", mut: func(*biz.Candidate) {}},
		{name: "epoch", mut: func(c *biz.Candidate) { c.Control.RecoveryEpoch = 3 }, skip: true},
		{name: "global pause blocks apply", mut: func(c *biz.Candidate) { c.Control.Paused = true }, skip: true},
		{name: "account pause blocks apply", mut: func(c *biz.Candidate) { c.Account.Paused = true }, skip: true},
		{name: "pause does not block check", mut: func(c *biz.Candidate) {
			c.Control.Paused, c.Account.Paused, c.Run.Kind = true, true, provisioncontract.RunCheck
		}},
		{name: "pause does not block sync", mut: func(c *biz.Candidate) { c.Control.Paused, c.Run.Kind = true, provisioncontract.RunSync }},
		{name: "account full", mut: func(c *biz.Candidate) { c.Account.Running = 2 }, skip: true},
		{name: "stack row busy", mut: func(c *biz.Candidate) { c.Stack = nil }, skip: true},
		{name: "stack deleted", mut: func(c *biz.Candidate) { c.Stack.Deleted = true }, skip: true},
		{name: "stack locked", mut: func(c *biz.Candidate) { c.Stack.LockRunID = runID(9) }, skip: true},
		{name: "not the active run", mut: func(c *biz.Candidate) { c.Stack.ActiveRunID = runID(9) }, skip: true},
		{name: "fenced apply", mut: func(c *biz.Candidate) { c.Stack.Fenced = true }, skip: true},
		{name: "fenced sync", mut: func(c *biz.Candidate) { c.Stack.Fenced, c.Run.Kind = true, provisioncontract.RunSync }, skip: true},
		{name: "fence does not block check", mut: func(c *biz.Candidate) { c.Stack.Fenced, c.Run.Kind = true, provisioncontract.RunCheck }},
		{name: "fence does not block plan", mut: func(c *biz.Candidate) { c.Stack.Fenced, c.Run.Kind = true, provisioncontract.RunPlan }},
		{name: "state moved", mut: func(c *biz.Candidate) { c.Stack.StateSerial = 5 }, outcome: provisioncontract.OutcomeStale},
		{name: "production without permit", mut: func(c *biz.Candidate) { c.Stack.Production = true }, outcome: provisioncontract.OutcomeError},
		{name: "production allowed", mut: func(c *biz.Candidate) { c.Stack.Production, c.Account.AllowProduction = true, true }},
		{name: "production fenceable", mut: func(c *biz.Candidate) { c.Stack.Production, c.Account.WriteFenceable = true, true }},
		{name: "production plan needs no permit", mut: func(c *biz.Candidate) { c.Stack.Production, c.Run.Kind = true, provisioncontract.RunPlan }},
		// 跳过优先于失败：暂停期间不把「状态已变」的执行判为失败之外的任何东西也无妨，但顺序要稳定。
		{name: "skip wins over fail", mut: func(c *biz.Candidate) { c.Control.Paused, c.Stack.StateSerial = true, 9 }, skip: true},
	}
	for _, tc := range cases {
		c := base()
		tc.mut(c)
		adm := d.Admit(c)
		switch {
		case tc.skip:
			if adm.Skip == "" || adm.Fail != nil {
				t.Errorf("%s: admission = %+v, want skip", tc.name, adm)
			}
		case tc.outcome != "":
			if adm.Skip != "" || adm.Fail == nil || adm.Fail.Outcome != tc.outcome || adm.Fail.Reason == "" {
				t.Errorf("%s: admission = %+v, want fail %s", tc.name, adm, tc.outcome)
			}
		default:
			if adm.Skip != "" || adm.Fail != nil {
				t.Errorf("%s: admission = %+v, want proceed", tc.name, adm)
			}
		}
	}
}

func TestClaimBuildsTask(t *testing.T) {
	e := newEnv(t)
	id := e.queue(1, provisioncontract.RunPlan, func(r *biztest.RunRow) { r.Destroy = true })
	task := e.claim(id)

	if task.Kind != provisioncontract.RunPlan || !task.Destroy || task.StackID != stackID || task.Plan != nil {
		t.Fatalf("task = %+v", task)
	}
	if len(task.LeaseToken) != 64 || task.LeaseSeconds != 60 || task.DeadlineSeconds != 3600 || task.FenceToken != 1 {
		t.Fatalf("lease = %q %d %d fence %d", task.LeaseToken, task.LeaseSeconds, task.DeadlineSeconds, task.FenceToken)
	}
	if task.FilesSHA256 != provisioncontract.FilesDigest(task.Files) || len(task.Files) != 2 {
		t.Fatalf("files digest mismatch")
	}
	wantVars := map[string]string{
		"region": `"cn-hangzhou"`, "count": `3`, "db_password": `"p@ss"`,
		provisioncontract.VarPlatformTags:   `{"` + provisioncontract.TagStack + `":"` + stackID + `"}`,
		provisioncontract.VarPlatformRegion: `"cn-test-1"`,
	}
	if len(task.Variables) != len(wantVars) {
		t.Fatalf("variables = %v", task.Variables)
	}
	for k, v := range wantVars {
		if string(task.Variables[k]) != v {
			t.Errorf("variable %s = %s, want %s", k, task.Variables[k], v)
		}
	}
	if !reflect.DeepEqual(task.SensitiveVariables, []string{"db_password"}) {
		t.Fatalf("sensitive = %v", task.SensitiveVariables)
	}
	if !reflect.DeepEqual(task.AllowedProviders, []string{"terraform.io/builtin/terraform"}) {
		t.Fatalf("providers = %v", task.AllowedProviders)
	}
	// 计划类运行只拿只读凭据。
	if !reflect.DeepEqual(task.Env, map[string]string{"CLOUD_KEY": "read-key"}) {
		t.Fatalf("env = %v", task.Env)
	}

	run, stack := e.store.Run(id), e.store.Stack(stackID)
	if run.Status != provisioncontract.RunRunning || run.RunnerID != runnerID || run.LeaseToken != task.LeaseToken || run.FenceToken != 1 {
		t.Fatalf("run = %+v", run)
	}
	if want := e.store.Now().Add(time.Hour + 5*time.Minute); !run.Deadline.Equal(want) {
		t.Fatalf("deadline = %v, want start + timeout + stop grace = %v", run.Deadline, want)
	}
	if stack.LockRunID != id || stack.LockToken != 1 || !stack.LockUntil.Equal(e.store.Now().Add(time.Minute)) {
		t.Fatalf("stack lock = %+v", stack)
	}
	if e.obs.Runs(biz.EventDispatched) != 1 || e.obs.Calls("claim/ok") != 1 {
		t.Fatal("metrics not recorded")
	}
	// 一次请求至多一个任务；栈已被锁，后面没有可领取的。
	e.claimNone()
}

func TestClaimApplyUsesWriteEnvAndPlan(t *testing.T) {
	e := newEnv(t)
	id := e.queue(1, provisioncontract.RunApply)
	e.addPlan(id, changeSet(addr("a"), provisioncontract.ActionCreate))
	task := e.claim(id)
	if !reflect.DeepEqual(task.Env, map[string]string{"CLOUD_KEY": "write-key"}) {
		t.Fatalf("apply must get the write credentials: %v", task.Env)
	}
	if task.Plan == nil || task.Plan.PlanID != planID || string(task.Plan.File) != "PLANFILE-BINARY-\x00\x01\x02" ||
		task.Plan.FileSHA256 != sha(task.Plan.File) || len(task.Plan.ChangeSetDigest) != 64 {
		t.Fatalf("plan = %+v", task.Plan)
	}
}

// 回滚标记、豁免、回滚计划的差异摘要都要带到任务里；不合法的豁免整组不下发（多报差异，不让任务失败）。
func TestClaimCarriesRevertWaiversAndDriftDigest(t *testing.T) {
	e := newEnv(t)
	e.store.SetWaivers(stackID, []provisioncontract.Waiver{
		{Address: "x.b", Attributes: []string{"tags", "description"}}, {Address: "x.a", Attributes: []string{"tags"}},
	})
	id := e.queue(1, provisioncontract.RunPlan, func(r *biztest.RunRow) { r.Revert = true })
	task := e.claim(id)
	if !task.Revert || len(task.Waivers) != 2 || task.Waivers[0].Address != "x.a" ||
		!reflect.DeepEqual(task.Waivers[1].Attributes, []string{"description", "tags"}) {
		t.Fatalf("task revert = %v waivers = %+v", task.Revert, task.Waivers)
	}
	e.finish(task, provisioncontract.OutcomeDrifted)

	// 只有计划类运行认回滚标记。
	e = newEnv(t)
	e.store.SetWaivers(stackID, []provisioncontract.Waiver{{Address: "module.m.x.a", Attributes: []string{"tags"}}})
	id = e.queue(1, provisioncontract.RunCheck, func(r *biztest.RunRow) { r.Revert = true })
	if task = e.claim(id); task.Revert || task.Waivers != nil {
		t.Fatalf("check task revert = %v waivers = %+v", task.Revert, task.Waivers)
	}

	e = newEnv(t)
	id = e.queue(1, provisioncontract.RunApply)
	digest := strings.Repeat("ab", 32)
	e.addPlan(id, changeSet(addr("a"), provisioncontract.ActionCreate), func(p *biztest.PlanRow, _ *biz.Blob) { p.DriftDigest = digest + "  " })
	if task = e.claim(id); task.Plan == nil || task.Plan.DriftDigest != digest {
		t.Fatalf("plan = %+v", task.Plan)
	}
}

func TestClaimRunnerGates(t *testing.T) {
	e := newEnv(t)
	id := e.queue(1, provisioncontract.RunCheck)

	if _, err := e.uc.Claim(ctx, &biz.Runner{ID: runnerID, Enabled: false, Contract: 1}); !errors.Is(err, biz.ErrRunnerDisabled) {
		t.Fatalf("disabled runner: %v", err)
	}
	for name, r := range map[string]*biz.Runner{
		"draining":          {ID: runnerID, Enabled: true, Draining: true, Contract: provisioncontract.ContractVersion},
		"draining old":      {ID: runnerID, Enabled: true, Draining: true, Contract: provisioncontract.ContractVersion2},
		"obsolete contract": {ID: runnerID, Enabled: true, Contract: provisioncontract.ContractVersion2 - 1},
	} {
		if task, err := e.uc.Claim(ctx, r); err != nil || task != nil {
			t.Fatalf("%s: claim = %v, %v; want nothing", name, task, err)
		}
	}
	if got := e.store.Run(id).Status; got != provisioncontract.RunQueued {
		t.Fatalf("run must stay queued (not failed) when the runner cannot take it: %s", got)
	}
	// 还没升级到最新契约的节点照常领取不依赖新能力的运行：滚动升级期间它不会被饿死。
	old := &biz.Runner{ID: runnerID, Enabled: true, Contract: provisioncontract.ContractVersion2}
	if task, err := e.uc.Claim(ctx, old); err != nil || task == nil || task.RunID != id {
		t.Fatalf("claim by a contract-2 runner = %v, %v", task, err)
	}
}

// 模板校验运行不属于栈：任务里只有模板文件与 provider 清单（没有变量、凭据与状态后端），不锁栈、不占云账号名额。
// 它需要契约 3：没升级的节点领不到，运行留在队列里。模板版本不存在则永远无法派发，置为失败。
func TestClaimValidationRun(t *testing.T) {
	e := newEnv(t)
	e.store.AddRun(biztest.RunRow{QueuedRun: biz.QueuedRun{
		ID: runID(7), Kind: provisioncontract.RunValidate, TemplateVersionID: tplVerID, TimeoutS: 600,
		RecoveryEpoch: e.store.Control().RecoveryEpoch, Contract: provisioncontract.ContractVersion,
	}})
	e.runner.Contract = provisioncontract.ContractVersion2
	e.claimNone()
	if got := e.store.Run(runID(7)).Status; got != provisioncontract.RunQueued {
		t.Fatalf("an unclaimed validation run must stay queued: %s", got)
	}
	e.runner.Contract = provisioncontract.ContractVersion
	task := e.claim(runID(7))
	if task.Kind != provisioncontract.RunValidate || task.StackID != "" || task.FenceToken != 0 ||
		len(task.Variables) != 0 || len(task.Env) != 0 || task.FilesSHA256 != provisioncontract.FilesDigest(task.Files) ||
		len(task.AllowedProviders) != 1 || task.Plan != nil {
		t.Fatalf("task = %+v", task)
	}
	if st := e.store.Stack(stackID); st.LockRunID != "" || st.LockToken != 0 {
		t.Fatalf("a validation run must not lock the stack: %+v", st)
	}
	if run := e.store.Run(runID(7)); run.Status != provisioncontract.RunRunning || run.FenceToken != 0 {
		t.Fatalf("run = %+v", run)
	}
	// 模板版本不存在：置为失败，这一次领取没有任务。
	e.store.AddRun(biztest.RunRow{QueuedRun: biz.QueuedRun{
		ID: runID(8), Kind: provisioncontract.RunValidate, TemplateVersionID: "missing", TimeoutS: 600, Contract: provisioncontract.ContractVersion,
	}})
	if task, err := e.uc.Claim(ctx, e.runner); err != nil || task != nil {
		t.Fatalf("claim = %v, %v; want no task", task, err)
	}
	if run := e.store.Run(runID(8)); run.Status != provisioncontract.RunFailed || run.Outcome != provisioncontract.OutcomeError || run.Error == "" {
		t.Fatalf("run = %+v", run)
	}
	// 暂停派发不影响模板校验；恢复纪元变了的留在队列里（由 core 撤销）。
	ctl := e.store.Control()
	ctl.Paused = true
	e.store.SetControl(ctl)
	e.store.AddRun(biztest.RunRow{QueuedRun: biz.QueuedRun{
		ID: runID(9), Kind: provisioncontract.RunValidate, TemplateVersionID: tplVerID, TimeoutS: 600, Contract: provisioncontract.ContractVersion,
	}})
	e.claim(runID(9))
	e.store.AddRun(biztest.RunRow{QueuedRun: biz.QueuedRun{
		ID: runID(10), Kind: provisioncontract.RunValidate, TemplateVersionID: tplVerID, TimeoutS: 600,
		RecoveryEpoch: e.store.Control().RecoveryEpoch + 1, Contract: provisioncontract.ContractVersion,
	}})
	e.claimNone()
	if got := e.store.Run(runID(10)).Status; got != provisioncontract.RunQueued {
		t.Fatalf("a run from another recovery epoch must stay queued: %s", got)
	}
}

// 状态操作清单随任务下发：计划类运行带栈上待处理的清单，执行类运行带计划生成时的快照；一份只动状态的计划
// （导入、移出）由执行类运行来执行时也只给只读凭据。清单不合法时整组不下发。
func TestClaimCarriesStateOps(t *testing.T) {
	ops := []provisioncontract.StateOp{
		{Kind: provisioncontract.OpImport, Address: addr("a"), ExternalID: "i-1"},
		{Kind: provisioncontract.OpForget, Address: addr("b")},
	}
	e := newEnv(t)
	e.store.SetStateOps(stackID, ops)
	task := e.claim(e.queue(1, provisioncontract.RunPlan))
	if len(task.Imports) != 1 || task.Imports[0] != (provisioncontract.ImportSpec{Address: addr("a"), ID: "i-1"}) ||
		len(task.Forgets) != 1 || task.Forgets[0] != addr("b") {
		t.Fatalf("state operations = %+v %v", task.Imports, task.Forgets)
	}
	if task.Env["CLOUD_KEY"] != "read-key" {
		t.Fatalf("a plan run must carry the read credential: %v", task.Env)
	}
	// 清单不合法：整组不下发（换一个栈空闲的环境）。
	e = newEnv(t)
	e.store.SetStateOps(stackID, []provisioncontract.StateOp{{Kind: provisioncontract.OpImport, Address: "data.x.y", ExternalID: "i"}})
	if task = e.claim(e.queue(2, provisioncontract.RunPlan)); task.Imports != nil || task.Forgets != nil {
		t.Fatalf("an invalid list must not be sent: %+v %v", task.Imports, task.Forgets)
	}

	// 执行类运行：用计划生成时的快照（栈上此刻的清单已清空），只动状态 → 只读凭据。
	e.store.SetStateOps(stackID, nil)
	snapshot := func(p *biztest.PlanRow, _ *biz.Blob) {
		p.StateOps, p.StateOnly = provisioncontract.EncodeStateOps(ops), true
	}
	e = newEnv(t)
	id := e.queue(3, provisioncontract.RunApply)
	e.addPlan(id, changeSet(addr("a"), provisioncontract.ActionImport, addr("b"), provisioncontract.ActionForget), snapshot)
	task = e.claim(id)
	if len(task.Imports) != 1 || len(task.Forgets) != 1 || task.Env["CLOUD_KEY"] != "read-key" {
		t.Fatalf("apply of a state-only plan: imports = %+v forgets = %v env = %v", task.Imports, task.Forgets, task.Env)
	}
	e = newEnv(t)
	id = e.queue(4, provisioncontract.RunApply)
	e.addPlan(id, changeSet(addr("a"), provisioncontract.ActionCreate), func(p *biztest.PlanRow, _ *biz.Blob) { p.StateOps = provisioncontract.EncodeStateOps(ops) })
	task = e.claim(id)
	if task.Env["CLOUD_KEY"] != "write-key" || len(task.Imports) != 1 {
		t.Fatalf("apply of a plan that changes the cloud needs the write credential: env = %v imports = %+v", task.Env, task.Imports)
	}
}

func TestClaimSkipsLeaveRunQueued(t *testing.T) {
	cases := map[string]func(e *env){
		"global pause":   func(e *env) { e.store.SetControl(biz.Control{Paused: true}) },
		"recovery epoch": func(e *env) { e.store.SetControl(biz.Control{RecoveryEpoch: 1}) },
		"stack locked":   func(e *env) { e.store.UpdateStack(stackID, func(st *biztest.StackRow) { st.LockRunID = runID(77) }) },
		"not active run": func(e *env) { e.store.UpdateStack(stackID, func(st *biztest.StackRow) { st.ActiveRunID = "" }) },
		"stack deleted":  func(e *env) { e.store.UpdateStack(stackID, func(st *biztest.StackRow) { st.Deleted = true }) },
		"fenced": func(e *env) {
			until := e.store.Now().Add(time.Minute)
			e.store.UpdateStack(stackID, func(st *biztest.StackRow) { st.FenceUntil = until })
		},
	}
	for name, setup := range cases {
		e := newEnv(t)
		id := e.queue(1, provisioncontract.RunApply)
		e.addPlan(id, changeSet(addr("a"), provisioncontract.ActionCreate))
		setup(e)
		e.claimNone()
		if run := e.store.Run(id); run.Status != provisioncontract.RunQueued || run.Error != "" {
			t.Errorf("%s: run = %s %q, want still queued", name, run.Status, run.Error)
		}
		if st := e.store.Stack(stackID); st.LockToken != 0 {
			t.Errorf("%s: fence token moved to %d", name, st.LockToken)
		}
	}
}

func TestClaimFenceExpires(t *testing.T) {
	e := newEnv(t)
	id := e.queue(1, provisioncontract.RunSync)
	until := e.store.Now().Add(time.Minute)
	e.store.UpdateStack(stackID, func(st *biztest.StackRow) { st.FenceUntil = until })
	e.claimNone()
	e.store.Advance(time.Minute)
	e.claim(id)
}

func TestClaimAccountConcurrency(t *testing.T) {
	e := newEnv(t)
	e.store.AddAccount(biztest.AccountRow{ID: accountID, Account: biz.Account{
		MaxConcurrency: 1, ReadEnv: e.seal(`{}`), WriteEnv: e.seal(`{}`),
	}})
	e.store.AddStack(biztest.StackRow{ID: stack2ID})
	first := e.queue(1, provisioncontract.RunCheck)
	second := e.queue(2, provisioncontract.RunCheck, func(r *biztest.RunRow) { r.StackID = stack2ID })

	task := e.claim(first)
	e.claimNone() // 名额已满：第二条留在队列里，不是失败
	if run := e.store.Run(second); run.Status != provisioncontract.RunQueued {
		t.Fatalf("second run = %s, want queued", run.Status)
	}
	e.finish(task, provisioncontract.OutcomeOK)
	e.claim(second)
}

func TestClaimOrderHumanFirst(t *testing.T) {
	e := newEnv(t)
	e.store.AddStack(biztest.StackRow{ID: stack2ID})
	system := e.queue(1, provisioncontract.RunCheck, func(r *biztest.RunRow) { r.System = true })
	human := e.queue(2, provisioncontract.RunPlan, func(r *biztest.RunRow) { r.StackID = stack2ID })
	e.claim(human)
	e.claim(system)
}

func TestClaimFailsStaleState(t *testing.T) {
	e := newEnv(t)
	e.store.AddStack(biztest.StackRow{ID: stack2ID})
	stale := e.queue(1, provisioncontract.RunPlan, func(r *biztest.RunRow) { r.BaseSerial = 3 })
	next := e.queue(2, provisioncontract.RunCheck, func(r *biztest.RunRow) { r.StackID = stack2ID })

	// 失败的那条在同一次请求里被跳过，后面的照常派发。
	e.claim(next)
	run := e.store.Run(stale)
	if run.Status != provisioncontract.RunFailed || run.Outcome != provisioncontract.OutcomeStale || run.Error != "状态在提交之后变过" {
		t.Fatalf("stale run = %s %s %q", run.Status, run.Outcome, run.Error)
	}
	if run.Finished.IsZero() || run.LeaseToken != "" || !run.Started.IsZero() {
		t.Fatalf("failed-at-claim run must be finished and never started: %+v", run)
	}
	if st := e.store.Stack(stackID); st.LockRunID != "" || st.LockToken != 0 {
		t.Fatalf("stack lock must be untouched: %+v", st)
	}
	if e.obs.Runs(biz.EventDispatchFailed) != 1 {
		t.Fatal("dispatch_failed not counted")
	}
}

func TestClaimFailures(t *testing.T) {
	cases := []struct {
		name    string
		kind    string
		setup   func(e *env, id string)
		outcome string
	}{
		{"revision missing", provisioncontract.RunPlan, func(e *env, id string) {
			e.store.UpdateRun(id, func(r *biztest.RunRow) { r.RevisionID = runID(555) })
		}, provisioncontract.OutcomeError},
		{"template missing", provisioncontract.RunPlan, func(e *env, _ string) {
			e.store.AddRevision(revID, biz.Revision{TemplateVersionID: runID(556), Variables: []byte(`{}`), Refs: []byte(`[]`)})
		}, provisioncontract.OutcomeError},
		{"files digest", provisioncontract.RunPlan, func(e *env, _ string) {
			e.store.AddTemplate(tplVerID, biz.TemplateVersion{Files: []byte(`{"main.tf":"x"}`), FilesSHA256: "00", Providers: []byte(`[]`)})
		}, provisioncontract.OutcomeError},
		{"files unparsable", provisioncontract.RunPlan, func(e *env, _ string) {
			e.store.AddTemplate(tplVerID, biz.TemplateVersion{Files: []byte(`[]`), FilesSHA256: "00", Providers: []byte(`[]`)})
		}, provisioncontract.OutcomeError},
		{"variables unparsable", provisioncontract.RunPlan, func(e *env, _ string) {
			e.store.AddRevision(revID, biz.Revision{TemplateVersionID: tplVerID, Variables: []byte(`[1]`), Refs: []byte(`[]`)})
		}, provisioncontract.OutcomeError},
		{"secret variables undecryptable", provisioncontract.RunPlan, func(e *env, _ string) {
			e.store.AddRevision(revID, biz.Revision{TemplateVersionID: tplVerID, Variables: []byte(`{}`), SecretVariables: []byte("garbage-not-sealed-by-us-000000000000"), Refs: []byte(`[]`)})
		}, provisioncontract.OutcomeError},
		{"env undecryptable", provisioncontract.RunPlan, func(e *env, _ string) {
			e.store.AddAccount(biztest.AccountRow{ID: accountID, Account: biz.Account{MaxConcurrency: 3, ReadEnv: []byte("garbage-not-sealed-by-us-000000000000")}})
		}, provisioncontract.OutcomeError},
		{"env not an object", provisioncontract.RunPlan, func(e *env, _ string) {
			e.store.AddAccount(biztest.AccountRow{ID: accountID, Account: biz.Account{MaxConcurrency: 3, ReadEnv: e.seal(`["a"]`)}})
		}, provisioncontract.OutcomeError},
		{"plan missing", provisioncontract.RunApply, func(*env, string) {}, provisioncontract.OutcomeStale},
		{"plan not applying", provisioncontract.RunApply, func(e *env, id string) {
			e.addPlan(id, changeSet(), func(p *biztest.PlanRow, _ *biz.Blob) { p.Status = provisioncontract.PlanApproved })
		}, provisioncontract.OutcomeStale},
		{"plan applied by another run", provisioncontract.RunApply, func(e *env, _ string) {
			e.addPlan(runID(42), changeSet())
		}, provisioncontract.OutcomeStale},
		{"plan from an older epoch", provisioncontract.RunApply, func(e *env, id string) {
			e.addPlan(id, changeSet(), func(p *biztest.PlanRow, _ *biz.Blob) { p.RecoveryEpoch = 7 })
		}, provisioncontract.OutcomeStale},
		{"plan file missing", provisioncontract.RunApply, func(e *env, id string) {
			e.store.AddPlan(biztest.PlanRow{PlanMaterial: biz.PlanMaterial{ID: planID, Status: provisioncontract.PlanApplying, ApplyRunID: id}, RunID: runID(900)}, nil)
		}, provisioncontract.OutcomeError},
		{"plan file digest", provisioncontract.RunApply, func(e *env, id string) {
			e.addPlan(id, changeSet(), func(_ *biztest.PlanRow, f *biz.Blob) { f.SHA256 = sha([]byte("other")) })
		}, provisioncontract.OutcomeError},
		{"plan file corrupt", provisioncontract.RunApply, func(e *env, id string) {
			e.addPlan(id, changeSet(), func(_ *biztest.PlanRow, f *biz.Blob) { f.Content[len(f.Content)-1] ^= 0xff })
		}, provisioncontract.OutcomeError},
		{"plan state operations undecodable", provisioncontract.RunApply, func(e *env, id string) {
			e.addPlan(id, changeSet(), func(p *biztest.PlanRow, _ *biz.Blob) { p.StateOps = []byte(`{"not":"a list"}`) })
		}, provisioncontract.OutcomeError},
		{"plan record corrupt", provisioncontract.RunApply, func(e *env, id string) {
			e.addPlan(id, changeSet(), func(p *biztest.PlanRow, _ *biz.Blob) { p.Corrupt = true })
		}, provisioncontract.OutcomeError},
		{"production account not permitted", provisioncontract.RunApply, func(e *env, id string) {
			e.addPlan(id, changeSet())
			e.store.UpdateStack(stackID, func(st *biztest.StackRow) { st.Production = true })
		}, provisioncontract.OutcomeError},
	}
	for _, tc := range cases {
		e := newEnv(t)
		id := e.queue(1, tc.kind)
		tc.setup(e, id)
		e.claimNone()
		run := e.store.Run(id)
		if run.Status != provisioncontract.RunFailed || run.Outcome != tc.outcome || run.Error == "" {
			t.Errorf("%s: run = %s / %s / %q, want failed / %s", tc.name, run.Status, run.Outcome, run.Error, tc.outcome)
		}
		if st := e.store.Stack(stackID); st.LockRunID != "" {
			t.Errorf("%s: stack stays locked by a failed run", tc.name)
		}
	}
}

// refEnv 让 stackID 引用 stack2ID 的输出 vpc_id，返回下层栈当前的输出值摘要。
func refEnv(t *testing.T) (*env, string) {
	t.Helper()
	e := newEnv(t)
	e.store.AddStack(biztest.StackRow{ID: stack2ID})
	// 给下层栈写一份状态（序号 1，输出 vpc_id = "vpc-1"）。
	v := biz.NewVersionForTest(e.cipher, stateJSON(lineage, 1, "net"))
	until := e.store.Now().Add(time.Hour)
	e.store.UpdateStack(stack2ID, func(st *biztest.StackRow) {
		st.LockRunID, st.LockToken, st.LockUntil = runID(800), 1, until
	})
	if err := e.store.Commit(ctx, biz.StateCommit{StackID: stack2ID, RunID: runID(800), Fence: 1, Version: *v}); err != nil {
		t.Fatal(err)
	}
	e.store.UpdateStack(stack2ID, func(st *biztest.StackRow) { st.LockRunID = "" })
	digest, err := provisioncontract.OutputDigest(json.RawMessage(`"vpc-1"`))
	if err != nil {
		t.Fatal(err)
	}
	return e, digest
}

func (e *env) setRefs(refs ...provisioncontract.ReferenceSnapshot) {
	raw, _ := json.Marshal(refs)
	e.store.AddRevision(revID, biz.Revision{TemplateVersionID: tplVerID, Variables: []byte(`{"vpc":"overridden"}`), Refs: raw})
}

func TestClaimInjectsReferenceValues(t *testing.T) {
	e, digest := refEnv(t)
	e.setRefs(provisioncontract.ReferenceSnapshot{Variable: "vpc", SourceStackID: stack2ID, Output: "vpc_id", StateSerial: 1, Digest: digest})
	task := e.claim(e.queue(1, provisioncontract.RunPlan))
	if got := string(task.Variables["vpc"]); got != `"vpc-1"` {
		t.Fatalf("reference value = %s (the reference must win over a plain variable of the same name)", got)
	}
}

func TestClaimFailsStaleReferences(t *testing.T) {
	cases := map[string]func(e *env, digest string) provisioncontract.ReferenceSnapshot{
		"serial moved": func(_ *env, d string) provisioncontract.ReferenceSnapshot {
			return provisioncontract.ReferenceSnapshot{Variable: "vpc", SourceStackID: stack2ID, Output: "vpc_id", StateSerial: 2, Digest: d}
		},
		"digest differs": func(*env, string) provisioncontract.ReferenceSnapshot {
			return provisioncontract.ReferenceSnapshot{Variable: "vpc", SourceStackID: stack2ID, Output: "vpc_id", StateSerial: 1, Digest: sha([]byte("x"))}
		},
		"output missing": func(_ *env, d string) provisioncontract.ReferenceSnapshot {
			return provisioncontract.ReferenceSnapshot{Variable: "vpc", SourceStackID: stack2ID, Output: "nope", StateSerial: 1, Digest: d}
		},
		"output sensitive": func(_ *env, d string) provisioncontract.ReferenceSnapshot {
			return provisioncontract.ReferenceSnapshot{Variable: "vpc", SourceStackID: stack2ID, Output: "secret", StateSerial: 1, Digest: d}
		},
		"source stack missing": func(_ *env, d string) provisioncontract.ReferenceSnapshot {
			return provisioncontract.ReferenceSnapshot{Variable: "vpc", SourceStackID: runID(321), Output: "vpc_id", StateSerial: 1, Digest: d}
		},
		"source stack deleted": func(e *env, d string) provisioncontract.ReferenceSnapshot {
			e.store.UpdateStack(stack2ID, func(st *biztest.StackRow) { st.Deleted = true })
			return provisioncontract.ReferenceSnapshot{Variable: "vpc", SourceStackID: stack2ID, Output: "vpc_id", StateSerial: 1, Digest: d}
		},
		"source version unreadable": func(e *env, d string) provisioncontract.ReferenceSnapshot {
			e.store.DropVersion(stack2ID, 1)
			return provisioncontract.ReferenceSnapshot{Variable: "vpc", SourceStackID: stack2ID, Output: "vpc_id", StateSerial: 1, Digest: d}
		},
	}
	for name, mk := range cases {
		e, digest := refEnv(t)
		e.setRefs(mk(e, digest))
		id := e.queue(1, provisioncontract.RunPlan)
		e.claimNone()
		run := e.store.Run(id)
		if run.Status != provisioncontract.RunFailed || run.Outcome != provisioncontract.OutcomeStale || run.Error != "引用的下层栈输出已变化" {
			t.Errorf("%s: run = %s / %s / %q", name, run.Status, run.Outcome, run.Error)
		}
	}
}

// movedEnv 让 stackID 引用 stack2ID 在状态序号 1 时的输出（vpc-1），然后让下层栈的输出变掉（序号 2，vpc-2）。
func movedEnv(t *testing.T) *env {
	t.Helper()
	e, digest := refEnv(t)
	e.setRefs(provisioncontract.ReferenceSnapshot{Variable: "vpc", SourceStackID: stack2ID, Output: "vpc_id", StateSerial: 1, Digest: digest})
	v := biz.NewVersionForTest(e.cipher, stateJSON(lineage, 2, "net"))
	until := e.store.Now().Add(time.Hour)
	e.store.UpdateStack(stack2ID, func(st *biztest.StackRow) {
		st.LockRunID, st.LockToken, st.LockUntil = runID(801), 1, until
	})
	if err := e.store.Commit(ctx, biz.StateCommit{StackID: stack2ID, RunID: runID(801), Fence: 1, ExpectSerial: 1, Version: *v}); err != nil {
		t.Fatal(err)
	}
	e.store.UpdateStack(stack2ID, func(st *biztest.StackRow) { st.LockRunID = "" })
	return e
}

// 只读核对 / 状态同步：下层栈的输出在固化之后变过，也用固化时那一版状态里的取值照样派发——它们对照的是「已创建的
// 资源」，本来就该用当初的取值；恢复之后只允许只读核对，不这样的话带着过期引用的栈永远核对通不过。
// 计划类运行照旧作废（重新保存配置取新值）；固化时那一版读不到或摘要不符时同样作废。
func TestClaimReadOnlyRunUsesFrozenReference(t *testing.T) {
	for _, kind := range []string{provisioncontract.RunCheck, provisioncontract.RunSync} {
		e := movedEnv(t)
		task := e.claim(e.queue(1, kind))
		if got := string(task.Variables["vpc"]); got != `"vpc-1"` {
			t.Errorf("%s: reference value = %s, want the frozen \"vpc-1\"", kind, got)
		}
	}
	stale := func(t *testing.T, e *env, kind string, name string) {
		t.Helper()
		id := e.queue(1, kind)
		e.claimNone()
		run := e.store.Run(id)
		if run.Status != provisioncontract.RunFailed || run.Outcome != provisioncontract.OutcomeStale || run.Error != "引用的下层栈输出已变化" {
			t.Errorf("%s: run = %s / %s / %q", name, run.Status, run.Outcome, run.Error)
		}
	}
	e := movedEnv(t)
	stale(t, e, provisioncontract.RunPlan, "plan run with a moved reference")
	e = movedEnv(t)
	e.store.DropVersion(stack2ID, 1)
	stale(t, e, provisioncontract.RunCheck, "frozen state version unreadable")
	e = movedEnv(t)
	e.setRefs(provisioncontract.ReferenceSnapshot{Variable: "vpc", SourceStackID: stack2ID, Output: "vpc_id", StateSerial: 1, Digest: sha([]byte("x"))})
	stale(t, e, provisioncontract.RunCheck, "frozen output digest differs")
}

func TestClaimBrokenRunDoesNotBlockQueue(t *testing.T) {
	e := newEnv(t)
	e.store.AddStack(biztest.StackRow{ID: stack2ID})
	broken := e.queue(1, provisioncontract.RunCheck)
	next := e.queue(2, provisioncontract.RunCheck, func(r *biztest.RunRow) { r.StackID = stack2ID })
	e.store.BreakRun(broken)

	e.claim(next)
	if run := e.store.Run(broken); run.Status != provisioncontract.RunQueued || run.Error != "" {
		t.Fatalf("a run the engine could not read must stay queued, never failed: %s %q", run.Status, run.Error)
	}
	// 只有它一条时：应答无任务，不报错，也不把它判为失败。
	e.claimNone()
	if run := e.store.Run(broken); run.Status != provisioncontract.RunQueued {
		t.Fatalf("run = %s", run.Status)
	}
}

func TestClaimStoreError(t *testing.T) {
	e := newEnv(t)
	e.queue(1, provisioncontract.RunCheck)
	e.store.SetErr(errors.New("db down"))
	if _, err := e.uc.Claim(ctx, e.runner); err == nil {
		t.Fatal("claim must surface a store failure")
	}
	if e.obs.Calls("claim/error") != 1 {
		t.Fatal("claim/error not recorded")
	}
}

func TestAuthenticateAndHeartbeat(t *testing.T) {
	e := newEnv(t)
	token, hash, err := provisioncontract.NewRunnerToken(runner2ID)
	if err != nil {
		t.Fatal(err)
	}
	e.store.AddRunner(biztest.RunnerRow{Runner: biz.Runner{ID: runner2ID, Enabled: true, TokenHash: hash}})

	r, err := e.uc.Authenticate(ctx, token)
	if err != nil || r.ID != runner2ID {
		t.Fatalf("authenticate: %v %v", r, err)
	}
	other, _, _ := provisioncontract.NewRunnerToken(runner2ID)
	unknown, _, _ := provisioncontract.NewRunnerToken(runID(999))
	for name, bad := range map[string]string{"empty": "", "garbage": "nope", "wrong secret": other, "unknown runner": unknown} {
		if _, err := e.uc.Authenticate(ctx, bad); !errors.Is(err, biz.ErrUnauthorized) {
			t.Errorf("%s: err = %v, want unauthorized", name, err)
		}
	}
	if !e.uc.KnownRunner(ctx, runner2ID) || e.uc.KnownRunner(ctx, runID(999)) || e.uc.KnownRunner(ctx, "x") {
		t.Fatal("KnownRunner")
	}

	resp, err := e.uc.Heartbeat(ctx, r, &provisioncontract.HeartbeatRequest{
		AgentVersion: "1.2.3\x00", Hostname: "node-1", Capacity: -4, Running: 1, Draining: true, ContractVersion: 1,
	})
	if err != nil || !resp.Enabled {
		t.Fatalf("heartbeat: %v %v", resp, err)
	}
	row := e.store.RunnerRow(runner2ID)
	if row.Heartbeat.AgentVersion != "1.2.3" || row.Heartbeat.Capacity != 0 || !row.Draining || row.Contract != 1 || row.Seen != 1 {
		t.Fatalf("heartbeat row = %+v", row)
	}
	// 心跳之后节点被删除。
	e.store.AddRunner(biztest.RunnerRow{Runner: biz.Runner{ID: runner2ID}, Deleted: true})
	if _, err := e.uc.Heartbeat(ctx, r, &provisioncontract.HeartbeatRequest{}); !errors.Is(err, biz.ErrUnauthorized) {
		t.Fatalf("heartbeat of a deleted runner: %v", err)
	}
}
