package runner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// 本文件用假执行器（shell 脚本，子进程沙箱）覆盖各类运行的流程、租约与停止、最终状态的安顿。

func planFiles(t *testing.T) map[string]string {
	t.Helper()
	return map[string]string{
		"main.tf":   `resource "terraform_data" "a" {}`,
		"show.json": string(readTestdata(t, "plan.json")),
	}
}

func assertGone(t *testing.T, g *testRig) {
	t.Helper()
	if exists(filepath.Join(g.work, testRunID)) {
		t.Fatal("session dir was not removed")
	}
}

func TestPlanFlow(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	fin := g.runSession(t, newTask(pc.RunPlan, planFiles(t)))
	if fin.Outcome != pc.OutcomeOK || fin.Applied || fin.Error != "" {
		t.Fatalf("finish = %+v", fin)
	}
	if fin.ChangeSet == nil || len(fin.ChangeSet.Resources) != 9 || fin.Result.Counts != (pc.Counts{Create: 3, Update: 3, Replace: 2, Delete: 1}) {
		t.Fatalf("change set = %+v counts = %+v", fin.ChangeSet, fin.Result.Counts)
	}
	digest, err := fin.ChangeSet.Digest()
	if err != nil || digest != fin.ChangeSetDigest {
		t.Fatalf("digest %q does not match the reported %q (%v)", digest, fin.ChangeSetDigest, err)
	}
	sum := sha256.Sum256([]byte("PLANFILE"))
	if string(fin.PlanFile) != "PLANFILE" || fin.PlanFileSHA256 != hex.EncodeToString(sum[:]) {
		t.Fatalf("plan file = %q sha = %q", fin.PlanFile, fin.PlanFileSHA256)
	}
	log := g.eng.logText()
	for _, want := range []string{
		"==> init -input=false -no-color",
		"==> plan -refresh-only -detailed-exitcode",
		"==> plan -detailed-exitcode -input=false -no-color -out=../tfplan",
		"==> show -json tfplan",
		"HOME=" + filepath.Join(g.work, testRunID, homeDirName),
		"secret=********", // 凭据经环境变量到了执行器，回显时被掩码
	} {
		if !strings.Contains(log, want) {
			t.Fatalf("log misses %q:\n%s", want, log)
		}
	}
	if strings.Contains(log, "cloud-secret-value-xyz") || strings.Contains(g.logs.String(), "cloud-secret-value-xyz") {
		t.Fatal("credential leaked into logs")
	}
	if strings.Contains(g.logs.String(), testLease) || strings.Contains(g.logs.String(), testSecret) {
		t.Fatal("token leaked into node logs")
	}
	assertGone(t, g)
}

func TestPlanDestroyFlag(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	task := newTask(pc.RunPlan, planFiles(t))
	task.Destroy = true
	if fin := g.runSession(t, task); fin.Outcome != pc.OutcomeOK {
		t.Fatalf("finish = %+v", fin)
	}
	if !strings.Contains(g.eng.logText(), "-out=../tfplan -destroy") {
		t.Fatalf("destroy plan must pass -destroy:\n%s", g.eng.logText())
	}
}

func TestPlanDriftedStopsBeforePlanning(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	files := planFiles(t)
	files["refresh_exit"] = "2"
	files["drift.json"] = string(readTestdata(t, "drift.json"))
	fin := g.runSession(t, newTask(pc.RunPlan, files))
	if fin.Outcome != pc.OutcomeDrifted || fin.Drift == nil || len(fin.Drift.Resources) != 2 || fin.ChangeSet != nil || fin.PlanFile != nil {
		t.Fatalf("finish = %+v", fin)
	}
	if strings.Contains(g.eng.logText(), "==> plan -detailed-exitcode -input=false -no-color -out=../tfplan") {
		t.Fatal("a drifted stack must not be planned")
	}
}

// 仅输出值不同：核对的退出码是 2，但不算差异，继续生成计划。
func TestPlanOutputOnlyDifferenceIsNotDrift(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	files := planFiles(t)
	files["refresh_exit"] = "2"
	files["drift.json"] = string(readTestdata(t, "drift_outputs_only.json"))
	if fin := g.runSession(t, newTask(pc.RunPlan, files)); fin.Outcome != pc.OutcomeOK || fin.Drift != nil {
		t.Fatalf("finish = %+v", fin)
	}
}

func TestPlanNoChangesAndErrors(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	files := planFiles(t)
	files["plan_exit"] = "0"
	if fin := g.runSession(t, newTask(pc.RunPlan, files)); fin.Outcome != pc.OutcomeNoChanges || fin.ChangeSet != nil {
		t.Fatalf("finish = %+v", fin)
	}

	g = newRig(t, writeFakeExecutor(t), nil)
	files["plan_exit"] = "1"
	fin := g.runSession(t, newTask(pc.RunPlan, files))
	if fin.Outcome != pc.OutcomeErrored || !strings.Contains(fin.Error, "plan failed (exit code 1): plan error detail") {
		t.Fatalf("finish = %+v", fin)
	}

	g = newRig(t, writeFakeExecutor(t), nil)
	files = planFiles(t)
	files["refresh_exit"] = "1"
	if fin := g.runSession(t, newTask(pc.RunPlan, files)); fin.Outcome != pc.OutcomeErrored || !strings.Contains(fin.Error, "refresh failed") {
		t.Fatalf("finish = %+v", fin)
	}
}

func TestPlanRejectedByStaticChecks(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	files := planFiles(t)
	files["show.json"] = string(readTestdata(t, "plan_provisioner.json"))
	fin := g.runSession(t, newTask(pc.RunPlan, files))
	if fin.Outcome != pc.OutcomeRejected || len(fin.Result.Violations) != 1 || fin.ChangeSet != nil || fin.PlanFile != nil {
		t.Fatalf("finish = %+v", fin)
	}
	// 白名单之外的 provider。
	g = newRig(t, writeFakeExecutor(t), nil)
	task := newTask(pc.RunPlan, planFiles(t))
	task.AllowedProviders = []string{"registry.opentofu.org/hashicorp/aws"}
	if fin := g.runSession(t, task); fin.Outcome != pc.OutcomeRejected || !strings.Contains(fin.Result.Violations[0], builtinProv) {
		t.Fatalf("finish = %+v", fin)
	}
}

func TestCheckFlow(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	if fin := g.runSession(t, newTask(pc.RunCheck, planFiles(t))); fin.Outcome != pc.OutcomeOK || fin.Drift != nil {
		t.Fatalf("finish = %+v", fin)
	}
	if strings.Contains(g.eng.logText(), "-out=../tfplan") {
		t.Fatal("a check run must not plan")
	}
	g = newRig(t, writeFakeExecutor(t), nil)
	files := planFiles(t)
	files["refresh_exit"] = "2"
	files["drift.json"] = string(readTestdata(t, "drift.json"))
	if fin := g.runSession(t, newTask(pc.RunCheck, files)); fin.Outcome != pc.OutcomeDrifted || fin.Drift.Empty() {
		t.Fatalf("finish = %+v", fin)
	}
}

func TestSyncFlow(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	fin := g.runSession(t, newTask(pc.RunSync, planFiles(t)))
	if fin.Outcome != pc.OutcomeOK || fin.Applied {
		t.Fatalf("finish = %+v", fin)
	}
	if !strings.Contains(g.eng.logText(), "==> apply -refresh-only -auto-approve -json -input=false") {
		t.Fatalf("log:\n%s", g.eng.logText())
	}
	// 状态同步期间出现任何资源动作都是计划外的。
	g = newRig(t, writeFakeExecutor(t), nil)
	files := planFiles(t)
	files["apply.jsonl"] = hookLine("apply_start", "terraform_data.a", "update") + "\n"
	files["apply_hang"] = "1"
	fin = g.runSession(t, newTask(pc.RunSync, files))
	if fin.Outcome != pc.OutcomeInterrupted || !strings.Contains(fin.Error, "unplanned action") {
		t.Fatalf("finish = %+v", fin)
	}
}

// applyTask 构造执行类任务：计划文件与摘要与假执行器的输出相符。
func applyTask(t *testing.T, g *testRig, files map[string]string) *pc.Task {
	t.Helper()
	task := newTask(pc.RunApply, files)
	// 执行用的是写凭据，与计划时的只读凭据不同；领取令牌也不同——摘要不受影响。
	task.Env = map[string]string{"CLOUD_SECRET": "write-credential-value"}
	s, _ := g.session(t, task)
	view, err := tofuParsePlan([]byte(files["show.json"]), task.AllowedProviders, s.ex.mask)
	if err != nil {
		t.Fatal(err)
	}
	digest, _, err := digestOf(view.changes)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte("APPROVED-PLAN"))
	task.Plan = &pc.TaskPlan{PlanID: "plan-1", File: []byte("APPROVED-PLAN"), FileSHA256: hex.EncodeToString(sum[:]), ChangeSetDigest: digest}
	return task
}

func TestApplyFlow(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	files := planFiles(t)
	files["apply.jsonl"] = string(readTestdata(t, "apply.jsonl"))
	fin := g.runSession(t, applyTask(t, g, files))
	if fin.Outcome != pc.OutcomeOK || !fin.Applied {
		t.Fatalf("finish = %+v", fin)
	}
	if fin.Result.Counts != (pc.Counts{Create: 3, Update: 3, Replace: 2, Delete: 1}) {
		t.Fatalf("counts = %+v", fin.Result.Counts)
	}
	events := g.eng.eventList()
	if len(events) != 22 {
		t.Fatalf("events = %d", len(events))
	}
	for i, ev := range events {
		if ev.Seq != int64(i+1) || ev.ElapsedMillis < 0 || !pc.ValidAction(ev.Action) {
			t.Fatalf("event %d = %+v", i, ev)
		}
	}
	log := g.eng.logText()
	// 顺序：导出变更集 → 核对 → 执行。
	iShow, iRefresh, iApply := strings.Index(log, "==> show -json tfplan"), strings.Index(log, "==> plan -refresh-only"), strings.Index(log, "==> apply -json -input=false ../tfplan")
	if iShow < 0 || iRefresh < iShow || iApply < iRefresh {
		t.Fatalf("order show=%d refresh=%d apply=%d:\n%s", iShow, iRefresh, iApply, log)
	}
	if strings.Contains(log, "-auto-approve") {
		t.Fatal("apply must not use -auto-approve")
	}
	assertGone(t, g)
}

// 执行前对不上的三种情况：一律不动手（没有执行命令、Applied 为假）。
func TestApplyRefusesBeforeTouchingAnything(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(task *pc.Task, files map[string]string)
		outcome string
	}{
		{"tampered change set digest", func(task *pc.Task, _ map[string]string) {
			task.Plan.ChangeSetDigest = strings.Repeat("0", 64)
		}, pc.OutcomeStale},
		{"plan file does not match its digest", func(task *pc.Task, _ map[string]string) {
			task.Plan.File = []byte("TAMPERED-PLAN")
		}, pc.OutcomeStale},
		{"no plan", func(task *pc.Task, _ map[string]string) { task.Plan = nil }, pc.OutcomeError},
		{"drift found by the pre-apply check", func(task *pc.Task, files map[string]string) {
			files["refresh_exit"] = "2"
			files["drift.json"] = string(readTestdata(t, "drift.json"))
			task.Files, task.FilesSHA256 = files, pc.FilesDigest(files)
		}, pc.OutcomeDrifted},
		{"provider no longer allowed", func(task *pc.Task, _ map[string]string) {
			task.AllowedProviders = []string{"registry.opentofu.org/hashicorp/aws"}
		}, pc.OutcomeRejected},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			g := newRig(t, writeFakeExecutor(t), nil)
			files := planFiles(t)
			files["apply.jsonl"] = string(readTestdata(t, "apply.jsonl"))
			task := applyTask(t, g, files)
			c.mutate(task, files)
			fin := g.runSession(t, task)
			if fin.Outcome != c.outcome || fin.Applied {
				t.Fatalf("finish = %+v", fin)
			}
			if strings.Contains(g.eng.logText(), "==> apply") || len(g.eng.eventList()) != 0 {
				t.Fatalf("the executor's apply command was run:\n%s", g.eng.logText())
			}
			if c.outcome == pc.OutcomeDrifted && (fin.Drift == nil || fin.Drift.Empty()) {
				t.Fatal("drifted outcome must carry the drift")
			}
		})
	}
}

// 执行器在动手之前认定计划过期：按过期上报，Applied 为假。
func TestApplyStaleReportedByExecutor(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	files := planFiles(t)
	files["apply.jsonl"] = string(readTestdata(t, "apply_stale.jsonl"))
	files["apply_exit"] = "1"
	fin := g.runSession(t, applyTask(t, g, files))
	if fin.Outcome != pc.OutcomeStale || fin.Applied || !strings.Contains(fin.Error, tofuStaleSummary) {
		t.Fatalf("finish = %+v", fin)
	}
}

func TestApplyErrored(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	files := planFiles(t)
	files["apply.jsonl"] = strings.Join([]string{
		hookLine("apply_start", "terraform_data.new", "create"),
		hookLine("apply_errored", "terraform_data.new", "create"),
		`{"@level":"error","@message":"Error: denied","type":"diagnostic","diagnostic":{"severity":"error","summary":"denied","detail":"key write-credential-value rejected","address":"terraform_data.new"}}`,
	}, "\n") + "\n"
	files["apply_exit"] = "1"
	fin := g.runSession(t, applyTask(t, g, files))
	if fin.Outcome != pc.OutcomeErrored || !fin.Applied {
		t.Fatalf("finish = %+v", fin)
	}
	if len(fin.Result.Failures) != 1 || fin.Result.Failures[0].Address != "terraform_data.new" ||
		fin.Result.Failures[0].Message != "denied: key ******** rejected" {
		t.Fatalf("failures = %+v", fin.Result.Failures)
	}
	if strings.Contains(fin.Error, "write-credential-value") || !strings.Contains(fin.Error, "terraform_data.new") {
		t.Fatalf("error = %q", fin.Error)
	}
	events := g.eng.eventList()
	if len(events) != 2 || events[1].Phase != pc.PhaseErrored {
		t.Fatalf("events = %+v", events)
	}
}

// 计划外的动作：事后发现，立即向执行器发中断（执行器收到的是 INT，不是被强杀），按已中断上报并写明原因。
func TestApplyUnplannedActionInterrupts(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	files := planFiles(t)
	files["apply.jsonl"] = hookLine("apply_start", "terraform_data.keep", "delete") + "\n" // keep 不在已批准的变更集里
	files["apply_hang"] = "1"
	started := time.Now()
	fin := g.runSession(t, applyTask(t, g, files))
	if fin.Outcome != pc.OutcomeInterrupted || !fin.Applied {
		t.Fatalf("finish = %+v", fin)
	}
	if !strings.Contains(fin.Error, "unplanned action: delete terraform_data.keep") {
		t.Fatalf("error = %q", fin.Error)
	}
	if !strings.Contains(g.eng.logText(), "executor got INT") {
		t.Fatalf("the executor was not interrupted gracefully:\n%s", g.eng.logText())
	}
	if d := time.Since(started); d > g.r.cfg.StopGrace {
		t.Fatalf("took %s: the interrupt was not immediate", d)
	}
}

// 中断后执行器不退出：等 StopGrace，到期强杀。
func TestInterruptThenKillAfterGrace(t *testing.T) {
	script := filepath.Join(t.TempDir(), "stubborn")
	body := "#!/bin/sh\ntrap '' INT\necho started > ../hanging\nwhile :; do sleep 0.05; done\n"
	if err := os.WriteFile(script, []byte(body), 0o700); err != nil { //nolint:gosec // 测试脚本需要可执行
		t.Fatal(err)
	}
	g := newRig(t, script, func(c *Config) { c.StopGrace = 300 * time.Millisecond })
	s, _ := g.session(t, newTask(pc.RunCheck, planFiles(t)))
	done := make(chan struct{})
	go func() { defer close(done); s.run(context.Background()) }()
	waitFor(t, 5*time.Second, "executor to start", func() bool { return exists(filepath.Join(s.dir, "hanging")) })
	at := time.Now()
	s.interrupt(causeStop, "")
	fin := g.eng.waitFinish(t, 5*time.Second)
	<-done
	if fin.Outcome != pc.OutcomeInterrupted || !strings.Contains(fin.Error, "emergency stop") {
		t.Fatalf("finish = %+v", fin)
	}
	if d := time.Since(at); d < 300*time.Millisecond {
		t.Fatalf("killed after %s, before the grace period", d)
	}
	if !strings.Contains(g.logs.String(), "did not stop within the grace period") {
		t.Fatal("the forced kill was not logged")
	}
}

// ---------------------------------------------------------------------------
// 准备阶段的拒绝
// ---------------------------------------------------------------------------

func TestPrepareRefusals(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(task *pc.Task)
		want   string
	}{
		{"files do not match digest", func(task *pc.Task) { task.Files["main.tf"] += "\n# tampered" }, "digest"},
		{"path escapes the module dir", func(task *pc.Task) {
			task.Files["../evil.tf"] = "x"
			task.FilesSHA256 = pc.FilesDigest(task.Files)
		}, "not allowed"},
		{"absolute path", func(task *pc.Task) {
			task.Files["/etc/evil.tf"] = "x"
			task.FilesSHA256 = pc.FilesDigest(task.Files)
		}, "not allowed"},
		{"unclean path", func(task *pc.Task) {
			task.Files["a/./b.tf"] = "x"
			task.FilesSHA256 = pc.FilesDigest(task.Files)
		}, "not allowed"},
		{"collides with the platform override file", func(task *pc.Task) {
			task.Files[tofuOverrideFile] = "x"
			task.FilesSHA256 = pc.FilesDigest(task.Files)
		}, "not allowed"},
		{"collides with the platform variables file", func(task *pc.Task) {
			task.Files[tofuVarsFile] = "{}"
			task.FilesSHA256 = pc.FilesDigest(task.Files)
		}, "not allowed"},
		{"module override file", func(task *pc.Task) {
			task.Files["backend_override.tf"] = "x"
			task.FilesSHA256 = pc.FilesDigest(task.Files)
		}, "not allowed"},
		{"reserved env", func(task *pc.Task) { task.Env["PATH"] = "/evil" }, "not allowed"},
		{"executor switch in env", func(task *pc.Task) { task.Env["TF_CLI_ARGS"] = "-auto-approve" }, "not allowed"},
		{"invalid env name", func(task *pc.Task) { task.Env["A=B"] = "x" }, "not allowed"},
		{"no files", func(task *pc.Task) { task.Files = map[string]string{}; task.FilesSHA256 = pc.FilesDigest(task.Files) }, "between 1 and"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			g := newRig(t, writeFakeExecutor(t), nil)
			task := newTask(pc.RunPlan, planFiles(t))
			c.mutate(task)
			fin := g.runSession(t, task)
			if fin.Outcome != pc.OutcomeError || !strings.Contains(fin.Error, c.want) {
				t.Fatalf("finish = %+v", fin)
			}
			if strings.Contains(g.eng.logText(), "==>") {
				t.Fatal("the executor was run for a refused task")
			}
			assertGone(t, g)
		})
	}
}

func TestSessionRejectsBadTask(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	for _, mutate := range []func(task *pc.Task){
		func(task *pc.Task) { task.RunID = "../../etc" },
		func(task *pc.Task) { task.RunID = "" },
		func(task *pc.Task) { task.LeaseToken = "" },
		func(task *pc.Task) { task.Kind = "import" },
	} {
		task := newTask(pc.RunPlan, planFiles(t))
		mutate(task)
		if _, err := newSession(g.r.deps, task, nil); err == nil {
			t.Fatalf("task %+v must be refused", task.RunID)
		}
	}
}

func TestSessionFilesArePrivate(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	files := planFiles(t)
	files["modules/net/main.tf"] = "# nested"
	s, _ := g.session(t, newTask(pc.RunPlan, files))
	if err := s.prepare(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.cleanup()
	for name, mode := range map[string]os.FileMode{
		"":                                     0o700,
		moduleDirName:                          0o700,
		moduleDirName + "/main.tf":             0o600,
		moduleDirName + "/modules":             0o700,
		moduleDirName + "/modules/net/main.tf": 0o600,
		moduleDirName + "/" + tofuVarsFile:     0o600,
		moduleDirName + "/" + tofuOverrideFile: 0o600,
	} {
		fi, err := os.Stat(filepath.Join(s.dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if fi.Mode().Perm() != mode {
			t.Errorf("%s: mode %o, want %o", name, fi.Mode().Perm(), mode)
		}
	}
	vars, err := os.ReadFile(filepath.Join(s.dir, moduleDirName, tofuVarsFile))
	if err != nil || string(vars) != `{"plain":"one"}` {
		t.Fatalf("vars = %s (%v)", vars, err)
	}
	if s.ex.env()["TF_HTTP_ADDRESS"] != s.proxy.address() || !strings.HasPrefix(s.proxy.address(), "http://127.0.0.1:") {
		t.Fatalf("state address = %q", s.ex.env()["TF_HTTP_ADDRESS"])
	}
}

// ---------------------------------------------------------------------------
// 租约与停止（假时钟）
// ---------------------------------------------------------------------------

// hangingSession 起一个会话：执行器在 init 里挂起，直到收到 INT。
func hangingSession(t *testing.T, g *testRig, clk *fakeClock, mutate func(task *pc.Task)) (*session, <-chan struct{}) {
	t.Helper()
	g.r.clk = clk
	files := planFiles(t)
	files["init_hang"] = "1"
	task := newTask(pc.RunCheck, files)
	if mutate != nil {
		mutate(task)
	}
	s, _ := g.session(t, task)
	done := make(chan struct{})
	go func() { defer close(done); s.run(context.Background()) }()
	waitFor(t, 5*time.Second, "executor to start", func() bool { return exists(filepath.Join(s.dir, "hanging")) })
	return s, done
}

// finishWithPump 拨着假时钟等会话结束。
func finishWithPump(t *testing.T, clk *fakeClock, done <-chan struct{}) {
	t.Helper()
	stop := make(chan struct{})
	go clk.pump(stop, 100*time.Millisecond)
	defer close(stop)
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("session did not end")
	}
}

func stillRunning(t *testing.T, s *session) {
	t.Helper()
	time.Sleep(60 * time.Millisecond)
	if s.interrupted() {
		c, _ := s.cause()
		t.Fatalf("interrupted too early: %s", c)
	}
}

// 续租一直失败：到租约的 3/4（45s）才中断，不早不晚。
func TestLeaseSelfStopAtThreeQuarters(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	g.eng.set(func(e *fakeEngine) { e.reportStatus = 500 })
	clk := newFakeClock()
	s, done := hangingSession(t, g, clk, nil)
	clk.Advance(44 * time.Second)
	stillRunning(t, s)
	clk.Advance(time.Second)
	waitFor(t, 2*time.Second, "self-stop", s.interrupted)
	if c, _ := s.cause(); c != causeLease {
		t.Fatalf("cause = %s", c)
	}
	g.eng.set(func(e *fakeEngine) { e.reportStatus = 0 }) // 引擎恢复：结果照常上报
	finishWithPump(t, clk, done)
	fin := g.eng.waitFinish(t, time.Second)
	if fin.Outcome != pc.OutcomeInterrupted || !strings.Contains(fin.Error, "lease could not be renewed") {
		t.Fatalf("finish = %+v", fin)
	}
	if !strings.Contains(g.eng.logText(), "executor got INT") {
		t.Fatal("the executor was not interrupted gracefully")
	}
}

// 续租成功就不自停：过了很多个 3/4 租约也照常运行。
func TestLeaseRenewalKeepsRunning(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	clk := newFakeClock()
	s, done := hangingSession(t, g, clk, nil)
	for i := 1; i <= 8; i++ { // 每 lease/4 = 15s 上报一次，共 120s
		clk.Advance(15 * time.Second)
		waitFor(t, 2*time.Second, "report "+itoa(i), func() bool { return g.eng.snapshot().reports >= i })
	}
	stillRunning(t, s)
	s.interrupt(causeStop, "")
	finishWithPump(t, clk, done)
}

// 引擎恢复后的一次成功续租把自停的计时重新起算。
func TestLeaseRenewalResetsSelfStop(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	g.eng.set(func(e *fakeEngine) { e.reportStatus = 500 })
	clk := newFakeClock()
	s, done := hangingSession(t, g, clk, nil)
	clk.Advance(30 * time.Second)
	stillRunning(t, s)
	g.eng.set(func(e *fakeEngine) { e.reportStatus = 0 })
	before := g.eng.snapshot().reports
	clk.Advance(10 * time.Second) // 40s：失败后的重试到期，这次成功
	waitFor(t, 2*time.Second, "renewal", func() bool { return g.eng.snapshot().reports > before && s.renewedAt().Equal(clk.Now()) })
	g.eng.set(func(e *fakeEngine) { e.reportStatus = 500 })
	clk.Advance(44 * time.Second) // 距上次续租 44s
	stillRunning(t, s)
	clk.Advance(time.Second)
	waitFor(t, 2*time.Second, "self-stop", s.interrupted)
	if c, _ := s.cause(); c != causeLease {
		t.Fatalf("cause = %s", c)
	}
	g.eng.set(func(e *fakeEngine) { e.reportStatus = 0 })
	finishWithPump(t, clk, done)
}

// 上报得到 409：立即中断，停止上报，不报结束。
func TestLeaseLostOnConflict(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	clk := newFakeClock()
	s, done := hangingSession(t, g, clk, nil)
	// 会话一开始就上报一次（续租）；等它过去之后再让引擎答 409。
	waitFor(t, 2*time.Second, "first report", func() bool { return g.eng.snapshot().reports == 1 })
	g.eng.set(func(e *fakeEngine) { e.reportStatus = 409 })
	stillRunning(t, s)
	clk.Advance(15 * time.Second)
	waitFor(t, 2*time.Second, "interrupt", s.interrupted)
	if c, _ := s.cause(); c != causeLost || !s.isLost() {
		t.Fatalf("cause = %s", c)
	}
	finishWithPump(t, clk, done)
	snap := g.eng.snapshot()
	if len(snap.finishes) != 0 {
		t.Fatalf("a lost run must not send a finish report: %+v", snap.finishes)
	}
	if snap.reports != 2 {
		t.Fatalf("reporting must stop after 409, got %d reports", snap.reports)
	}
	if exists(s.dir) {
		t.Fatal("session dir was not removed")
	}
}

// 引擎在上报应答里要求停止。
func TestEngineStop(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	clk := newFakeClock()
	s, done := hangingSession(t, g, clk, nil)
	clk.Advance(15 * time.Second)
	waitFor(t, 2*time.Second, "first report", func() bool { return g.eng.snapshot().reports >= 1 })
	stillRunning(t, s)
	g.eng.set(func(e *fakeEngine) { e.reportStop = true })
	clk.Advance(15 * time.Second)
	waitFor(t, 2*time.Second, "interrupt", s.interrupted)
	if c, _ := s.cause(); c != causeStop {
		t.Fatalf("cause = %s", c)
	}
	finishWithPump(t, clk, done)
	if fin := g.eng.waitFinish(t, time.Second); fin.Outcome != pc.OutcomeInterrupted || !strings.Contains(fin.Error, "emergency stop") {
		t.Fatalf("finish = %+v", fin)
	}
}

// 运行时限：到时发中断（续租一直正常）。
func TestDeadline(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	clk := newFakeClock()
	s, done := hangingSession(t, g, clk, func(task *pc.Task) { task.DeadlineSeconds = 100 })
	for i := 1; i <= 6; i++ { // 90s
		clk.Advance(15 * time.Second)
		waitFor(t, 2*time.Second, "report "+itoa(i), func() bool { return g.eng.snapshot().reports >= i })
	}
	clk.Advance(9 * time.Second) // 99s
	stillRunning(t, s)
	clk.Advance(time.Second)
	waitFor(t, 2*time.Second, "deadline", s.interrupted)
	if c, _ := s.cause(); c != causeDeadline {
		t.Fatalf("cause = %s", c)
	}
	finishWithPump(t, clk, done)
	if fin := g.eng.waitFinish(t, time.Second); fin.Outcome != pc.OutcomeInterrupted || !strings.Contains(fin.Error, "time limit") {
		t.Fatalf("finish = %+v", fin)
	}
}

// ---------------------------------------------------------------------------
// 最终状态的安顿
// ---------------------------------------------------------------------------

func erroredApplyTask(t *testing.T, g *testRig) *pc.Task {
	t.Helper()
	files := planFiles(t)
	files["apply.jsonl"] = hookLine("apply_start", "terraform_data.new", "create") + "\n" + hookLine("apply_complete", "terraform_data.new", "create") + "\n"
	files["apply_errored_state"] = `{"serial":5,"lineage":"abc"}`
	files["apply_exit"] = "1"
	return applyTask(t, g, files)
}

// 执行器把最终状态留在了工作目录：结束后上传为未采纳状态。
func TestPendingStateUploaded(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	fin := g.runSession(t, erroredApplyTask(t, g))
	if fin.Outcome != pc.OutcomeErrored || !fin.Applied {
		t.Fatalf("finish = %+v", fin)
	}
	snap := g.eng.snapshot()
	if len(snap.pending) != 1 || string(snap.pending[0]) != `{"serial":5,"lineage":"abc"}` || snap.badAuth != 0 {
		t.Fatalf("pending = %q badAuth = %d", snap.pending, snap.badAuth)
	}
	if exists(filepath.Join(g.work, quarantineDirName)) {
		t.Fatal("an uploaded state must not be quarantined")
	}
	assertGone(t, g)
}

// 上传一直失败（可重试的错误重试到时限；不可重试的立即放弃）：挪进隔离目录，0600，记 ERROR，绝不删除。
func TestPendingStateQuarantined(t *testing.T) {
	for _, status := range []int{500, 422, 409} {
		g := newRig(t, writeFakeExecutor(t), nil)
		g.eng.set(func(e *fakeEngine) { e.pendingStatus = status })
		if fin := g.runSession(t, erroredApplyTask(t, g)); fin.Outcome != pc.OutcomeErrored {
			t.Fatalf("finish = %+v", fin)
		}
		name := filepath.Join(g.work, quarantineDirName, testRunID+".tfstate")
		data, err := os.ReadFile(name)
		if err != nil || string(data) != `{"serial":5,"lineage":"abc"}` {
			t.Fatalf("status %d: quarantined state = %q (%v)", status, data, err)
		}
		if fi, _ := os.Stat(name); fi.Mode().Perm() != 0o600 {
			t.Fatalf("mode = %o", fi.Mode().Perm())
		}
		if !strings.Contains(g.logs.String(), "level=ERROR") || !strings.Contains(g.logs.String(), "final state quarantined") {
			t.Fatalf("status %d: quarantine was not logged as an error", status)
		}
		assertGone(t, g)
	}
}

// 没有 errored.tfstate 时取转发口记下的最后一次失败写入；同一运行已有隔离文件时不覆盖。
func TestUnsavedStateFromProxyQuarantined(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	g.eng.set(func(e *fakeEngine) { e.pendingStatus = 500 })
	s, _ := g.session(t, newTask(pc.RunSync, planFiles(t)))
	if err := s.prepare(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := quarantineWrite(g.work, testRunID, []byte("earlier")); err != nil {
		t.Fatal(err)
	}
	s.proxy.setUnsaved([]byte(`{"serial":9}`))
	s.settleState(context.Background())
	s.cleanup()
	first, _ := os.ReadFile(filepath.Join(g.work, quarantineDirName, testRunID+".tfstate"))
	second, _ := os.ReadFile(filepath.Join(g.work, quarantineDirName, testRunID+".1.tfstate"))
	if string(first) != "earlier" || string(second) != `{"serial":9}` {
		t.Fatalf("quarantine = %q / %q", first, second)
	}
	assertGone(t, g)
}

// 连隔离目录都写不进去：保留会话目录，状态留在里面。
func TestFinalStateNeverDeleted(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	g.eng.set(func(e *fakeEngine) { e.pendingStatus = 500 })
	// 隔离目录的位置被一个普通文件占着。
	if err := os.WriteFile(filepath.Join(g.work, quarantineDirName), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if fin := g.runSession(t, erroredApplyTask(t, g)); fin.Outcome != pc.OutcomeErrored {
		t.Fatalf("finish = %+v", fin)
	}
	kept, err := os.ReadFile(filepath.Join(g.work, testRunID, pendingStateName))
	if err != nil || string(kept) != `{"serial":5,"lineage":"abc"}` {
		t.Fatalf("kept state = %q (%v)", kept, err)
	}
	if !strings.Contains(g.logs.String(), "session dir kept") {
		t.Fatal("keeping the session dir was not logged")
	}
}

// ---------------------------------------------------------------------------
// 上报：重传与结束
// ---------------------------------------------------------------------------

// 结束上报在全部日志与事件被确认之后才发；引擎暂时不可用时重试。
func TestFinishAfterFlushWithRetries(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	g.eng.set(func(e *fakeEngine) { e.reportStatus = 503; e.finishStatus = 503 })
	files := planFiles(t)
	files["apply.jsonl"] = string(readTestdata(t, "apply.jsonl"))
	s, _ := g.session(t, applyTask(t, g, files))
	done := make(chan struct{})
	go func() { defer close(done); s.run(context.Background()) }()
	time.Sleep(300 * time.Millisecond)
	if n := len(g.eng.snapshot().finishes); n != 0 {
		t.Fatal("finish must wait")
	}
	g.eng.set(func(e *fakeEngine) { e.reportStatus = 0; e.finishStatus = 0 })
	fin := g.eng.waitFinish(t, 5*time.Second)
	<-done
	if fin.Outcome != pc.OutcomeOK || len(g.eng.eventList()) != 22 || !strings.Contains(g.eng.logText(), "==> apply") {
		t.Fatalf("finish = %+v events = %d", fin, len(g.eng.eventList()))
	}
}

// 回归：结束请求重试期间继续续租。周期上报在运行结束时已停；不续租的话，租约到期后引擎的清扫会把一次已经
// 做完的运行记成「结果未知」。
func TestFinishKeepsLeaseWhileRetrying(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	clk := newFakeClock()
	g.r.clk = clk
	g.r.tn.finishTimeout = 1000 * time.Hour // 夹具缺省 2s：这里要让重试跨过许多个续租周期
	g.eng.set(func(e *fakeEngine) { e.finishStatus = 503 })
	s, _ := g.session(t, newTask(pc.RunCheck, planFiles(t)))
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.finish(context.Background(), &pc.FinishRequest{RunID: s.task.RunID, LeaseToken: s.task.LeaseToken, Outcome: pc.OutcomeOK})
	}()
	// 租约 60s：每 15s 续租一次。结束请求一直 503，一边拨快时钟一边等，直到至少续租两次
	// （不假设续租请求在固定的休眠时间内走完）。
	waitFor(t, 5*time.Second, "lease renewals during finish retries", func() bool {
		clk.Advance(15 * time.Second)
		return g.eng.snapshot().reports >= 2
	})
	if n := len(g.eng.snapshot().finishes); n != 0 {
		t.Fatalf("finish must not have been accepted yet, got %d", n)
	}
	g.eng.set(func(e *fakeEngine) { e.finishStatus = 0 })
	finishWithPump(t, clk, done)
	if n := len(g.eng.snapshot().finishes); n != 1 {
		t.Fatalf("finishes = %d, want 1", n)
	}
	// 结束之后不再续租。
	after := g.eng.snapshot().reports
	clk.Advance(time.Minute)
	time.Sleep(60 * time.Millisecond)
	if n := g.eng.snapshot().reports; n != after {
		t.Fatalf("lease renewals continued after finish: %d -> %d", after, n)
	}
}

// 回归：引擎以 400 拒绝结束请求（内容不合法）时，改报一份不带大字段的失败结束，而不是原样重发到放弃、
// 让运行被清扫成「结果未知」。Applied 原样保留。
func TestFinishFallsBackToPlainFailureWhenRejected(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	g.eng.set(func(e *fakeEngine) { e.finishStatus = 400 })
	s, _ := g.session(t, newTask(pc.RunCheck, planFiles(t)))
	orig := &pc.FinishRequest{
		RunID: s.task.RunID, LeaseToken: s.task.LeaseToken, Outcome: pc.OutcomeDrifted, Applied: true,
		Drift: &pc.ChangeSet{Resources: []pc.ResourceChange{{Address: "x.a"}}},
	}
	got := plainFailure(orig, &statusError{code: 400})
	if got.Outcome != pc.OutcomeErrored || !got.Applied || got.Drift != nil || got.ChangeSet != nil || got.PlanFile != nil ||
		!strings.Contains(got.Error, "400") || !strings.Contains(got.Error, pc.OutcomeDrifted) {
		t.Fatalf("plainFailure() = %+v", got)
	}
	if !contentRejected(&statusError{code: 400}) || !contentRejected(errRejected) || contentRejected(errUnauthorized) ||
		contentRejected(&statusError{code: 404}) || contentRejected(errLeaseLost) {
		t.Fatal("contentRejected() classifies an error wrongly")
	}
	// 走一遍 finish：第一次被 400 拒绝之后，引擎恢复接受时收到的是改报的那一份。
	done := make(chan struct{})
	go func() { defer close(done); s.finish(context.Background(), orig) }()
	// 等引擎确实拒绝过一次，再让它恢复接受（不靠固定的休眠时间）。
	waitFor(t, 5*time.Second, "the first rejected finish", func() bool { return g.eng.snapshot().finishAttempts >= 1 })
	g.eng.set(func(e *fakeEngine) { e.finishStatus = 0 })
	fin := g.eng.waitFinish(t, 5*time.Second)
	<-done
	if fin.Outcome != pc.OutcomeErrored || !fin.Applied || fin.Drift != nil {
		t.Fatalf("finish = %+v", fin)
	}
}

func TestOutboxLimitsAndResend(t *testing.T) {
	b := newOutbox(8, 1<<20)
	for range 40 {
		if err := b.appendLog(nil, "0123456789\n"); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 450 {
		b.addEvent(pc.ProgressEvent{Address: "r" + itoa(i)})
	}
	chunks, events, more := b.pending()
	if len(chunks) != pc.MaxLogChunks || len(events) != pc.MaxEvents || !more {
		t.Fatalf("chunks = %d events = %d more = %v", len(chunks), len(events), more)
	}
	if chunks[0].Seq != 1 || events[0].Seq != 1 || events[199].Seq != 200 {
		t.Fatalf("seq: %d %d %d", chunks[0].Seq, events[0].Seq, events[199].Seq)
	}
	// 没确认的原样重传。
	again, eventsAgain, _ := b.pending()
	if again[0] != chunks[0] || eventsAgain[0] != events[0] {
		t.Fatal("unacked content must be resent")
	}
	b.ack(3, 150)
	chunks, events, _ = b.pending()
	if chunks[0].Seq != 4 || events[0].Seq != 151 || b.confirmed() != 153 {
		t.Fatalf("after ack: %d %d %d", chunks[0].Seq, events[0].Seq, b.confirmed())
	}
	b.ack(1_000_000, 1_000_000) // 确认了尚未产生的序号：按已产生的算
	if !b.drained() {
		t.Fatal("not drained")
	}
	b.discard()
	if err := b.appendLog(nil, "x"); err == nil {
		t.Fatal("append after discard must fail")
	}
}

// 缓冲满了阻塞写入方（背压），确认后放行；作废后立即放行。
func TestOutboxBackpressure(t *testing.T) {
	b := newOutbox(8, 16)
	if err := b.appendLog(nil, "0123456789abcdefXYZ\n"); err != nil {
		t.Fatal(err)
	}
	blocked := make(chan error, 1)
	go func() { blocked <- b.appendLog(nil, "more\n") }()
	select {
	case err := <-blocked:
		t.Fatalf("append must block while the buffer is full (err = %v)", err)
	case <-b.full():
	}
	chunks, _, _ := b.pending()
	b.ack(chunks[len(chunks)-1].Seq, 0)
	if err := <-blocked; err != nil {
		t.Fatal(err)
	}
	abort := make(chan struct{})
	go func() { blocked <- b.appendLog(abort, strings.Repeat("y", 64)) }()
	go func() { blocked <- b.appendLog(abort, "z") }()
	time.Sleep(20 * time.Millisecond)
	close(abort)
	for range 2 {
		if err := <-blocked; err != nil && !errors.Is(err, errDiscarded) {
			t.Fatal(err)
		}
	}
}
