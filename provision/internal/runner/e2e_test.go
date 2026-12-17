package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// 端到端测试：真实的 OpenTofu（环境变量 TOFU_BIN 指向可执行文件，未设置则跳过）+ 内存里的假引擎（含状态存储）
// + 子进程沙箱。只用内置的 terraform_data 资源：不碰云、不联网。
//
// terraform_data 造不出实际与状态的差异，差异的翻译在单元测试里覆盖（drift.json）。

const e2eModule = `
terraform {
  # 模块自己声明的后端被平台的覆盖文件整体替换：状态只经转发口进引擎。
  backend "local" {
    path = "should-never-exist.tfstate"
  }
}
variable "plain" { type = string }
variable "secret" {
  type      = string
  sensitive = true
}
variable "platform_tags" {
  type    = map(string)
  default = {}
}
resource "terraform_data" "a" { input = var.plain }
resource "terraform_data" "s" {
  input = { password = var.secret, note = "token is ${var.secret}", tags = var.platform_tags }
}
output "o" { value = terraform_data.a.output }
`

func tofuBin(t *testing.T) string {
	t.Helper()
	bin := os.Getenv("TOFU_BIN")
	if bin == "" {
		t.Skip("TOFU_BIN is not set: end-to-end tests with the real executor are skipped")
	}
	return bin
}

var e2eRun int

// e2eTask 一个任务：变量 plain 取给定值；每个任务的运行 ID、领取令牌之外的内容相同。
func e2eTask(kind, plain string, files map[string]string) *pc.Task {
	e2eRun++
	if files == nil {
		files = map[string]string{"main.tf": e2eModule}
	}
	task := newTask(kind, files)
	task.RunID = "0193a1b2-c3d4-7e5f-8a9b-0000000001" + itoa(10+e2eRun)
	task.Variables = map[string]json.RawMessage{
		"plain":         json.RawMessage(`"` + plain + `"`),
		"secret":        json.RawMessage(`"sensitive-variable-value"`),
		"platform_tags": json.RawMessage(`{"reborn_stack":"stack-1"}`),
	}
	task.SensitiveVariables = []string{"secret"}
	task.Env = map[string]string{"CLOUD_ACCESS_KEY": "read-only-credential"}
	return task
}

func (g *testRig) e2e(t *testing.T, task *pc.Task) pc.FinishRequest {
	t.Helper()
	s, _ := g.session(t, task)
	s.run(context.Background())
	fin := g.eng.waitFinish(t, 5*time.Second)
	if exists(s.dir) {
		t.Fatal("session dir was not removed")
	}
	return fin
}

// e2eApply 由一次计划的结果构造执行任务：写凭据、新的领取令牌之外的内容与计划时相同。
func e2eApply(plan *pc.Task, fin pc.FinishRequest) *pc.Task {
	var plain string
	_ = json.Unmarshal(plan.Variables["plain"], &plain)
	task := e2eTask(pc.RunApply, plain, plan.Files)
	task.Env = map[string]string{"CLOUD_ACCESS_KEY": "write-credential-is-different"}
	task.Plan = &pc.TaskPlan{PlanID: "plan-1", File: fin.PlanFile, FileSHA256: fin.PlanFileSHA256, ChangeSetDigest: fin.ChangeSetDigest}
	return task
}

func mustOutcome(t *testing.T, g *testRig, fin pc.FinishRequest, want string) {
	t.Helper()
	if fin.Outcome != want {
		t.Fatalf("outcome = %q (error %q), want %q; log:\n%s", fin.Outcome, fin.Error, want, g.eng.logText())
	}
}

// 计划 → 执行 → 再计划无变更 → 修改 → 执行 → 核对 → 状态同步。
func TestE2EPlanApplyLifecycle(t *testing.T) {
	g := newRig(t, tofuBin(t), nil)

	// 计划：全新的栈（引擎答 204 → 执行器看到没有状态 → 计划全部新建）。
	planTask := e2eTask(pc.RunPlan, "one", nil)
	fin := g.e2e(t, planTask)
	mustOutcome(t, g, fin, pc.OutcomeOK)
	if fin.Result.Counts != (pc.Counts{Create: 2}) || len(fin.PlanFile) == 0 || fin.Applied {
		t.Fatalf("finish = %+v", fin.Result)
	}
	digest, err := fin.ChangeSet.Digest()
	if err != nil || digest != fin.ChangeSetDigest {
		t.Fatalf("digest mismatch: %q vs %q (%v)", digest, fin.ChangeSetDigest, err)
	}
	cs, _ := json.Marshal(fin.ChangeSet)
	if bytes.Contains(cs, []byte("sensitive-variable-value")) || bytes.Contains(cs, []byte("read-only-credential")) {
		t.Fatalf("secret in the change set: %s", cs)
	}
	// 敏感标记的属性整个打码；嵌在别的字符串里的敏感变量取值按明文打码；非敏感的保留。
	s := resourceByAddr(t, fin.ChangeSet, "terraform_data.s")
	if !bytes.Contains(s.After, []byte(`"password":"(sensitive)"`)) || !bytes.Contains(s.After, []byte(`"reborn_stack":"stack-1"`)) {
		t.Fatalf("after = %s", s.After)
	}
	a := resourceByAddr(t, fin.ChangeSet, "terraform_data.a")
	if a.Action != pc.ActionCreate || !bytes.Contains(a.After, []byte(`"input":"one"`)) || len(a.Unknown) == 0 {
		t.Fatalf("a = %+v after = %s", a, a.After)
	}
	snap := g.eng.snapshot()
	if snap.stateGets == 0 || snap.statePosts != 0 || snap.state != nil || snap.badAuth != 0 {
		t.Fatalf("plan must read state and never write it: gets=%d posts=%d badAuth=%d", snap.stateGets, snap.statePosts, snap.badAuth)
	}

	// 执行那份计划：写凭据、领取令牌都与计划时不同，从计划文件重新导出的变更集摘要仍然一致。
	fin = g.e2e(t, e2eApply(planTask, fin))
	mustOutcome(t, g, fin, pc.OutcomeOK)
	if !fin.Applied || fin.Result.Counts != (pc.Counts{Create: 2}) {
		t.Fatalf("finish = %+v", fin)
	}
	snap = g.eng.snapshot()
	if !bytes.Contains(snap.state, []byte(`"terraform_data"`)) || !bytes.Contains(snap.state, []byte(`"lineage"`)) {
		t.Fatalf("state was not stored through the proxy: %s", snap.state)
	}
	events := g.eng.eventList()
	if len(events) != 4 {
		t.Fatalf("events = %+v", events)
	}
	for i, ev := range events {
		if ev.Seq != int64(i+1) || ev.Action != pc.ActionCreate || (ev.Phase != pc.PhaseStart && ev.Phase != pc.PhaseComplete) {
			t.Fatalf("event = %+v", ev)
		}
	}
	log := g.eng.logText()
	if strings.Contains(log, "sensitive-variable-value") || strings.Contains(log, "read-only-credential") || strings.Contains(log, "write-credential-is-different") {
		t.Fatal("secret in the run log")
	}
	if !strings.Contains(log, "terraform_data.a: Creation complete") {
		t.Fatalf("apply messages missing from the log:\n%s", log)
	}

	// 同样的声明再计划：没有变更。
	mustOutcome(t, g, g.e2e(t, e2eTask(pc.RunPlan, "one", nil)), pc.OutcomeNoChanges)

	// 改一个变量：原地修改；执行后状态前进。
	planTask = e2eTask(pc.RunPlan, "two", nil)
	fin = g.e2e(t, planTask)
	mustOutcome(t, g, fin, pc.OutcomeOK)
	if fin.Result.Counts != (pc.Counts{Update: 1}) || fin.ChangeSet.Resources[0].ExternalID == "" {
		t.Fatalf("finish = %+v", fin.ChangeSet)
	}
	before := g.eng.snapshot().state
	mustOutcome(t, g, g.e2e(t, e2eApply(planTask, fin)), pc.OutcomeOK)
	if bytes.Equal(before, g.eng.snapshot().state) {
		t.Fatal("state did not advance")
	}

	// 核对：无差异。状态同步：成功，Applied 为假。两者都没有资源事件。
	eventsBefore := len(g.eng.eventList())
	mustOutcome(t, g, g.e2e(t, e2eTask(pc.RunCheck, "two", nil)), pc.OutcomeOK)
	fin = g.e2e(t, e2eTask(pc.RunSync, "two", nil))
	mustOutcome(t, g, fin, pc.OutcomeOK)
	if fin.Applied || len(g.eng.eventList()) != eventsBefore {
		t.Fatalf("sync must not change resources: %+v", fin)
	}

	// 整栈销毁的计划。
	planTask = e2eTask(pc.RunPlan, "two", nil)
	planTask.Destroy = true
	fin = g.e2e(t, planTask)
	mustOutcome(t, g, fin, pc.OutcomeOK)
	if fin.Result.Counts != (pc.Counts{Delete: 2}) {
		t.Fatalf("destroy plan counts = %+v", fin.Result.Counts)
	}
	fin = g.e2e(t, e2eApply(planTask, fin))
	mustOutcome(t, g, fin, pc.OutcomeOK)
	if fin.Result.Counts != (pc.Counts{Delete: 2}) {
		t.Fatalf("destroy counts = %+v", fin.Result.Counts)
	}
}

// 打码是确定的：同一份真实的计划文件，在两次各不相同的运行里（领取令牌、云凭据都不同）重新导出，
// 变更集逐字节相同、摘要相同，且与计划时上报的一致。
func TestE2EMaskingIsDeterministicOnRealPlanFile(t *testing.T) {
	g := newRig(t, tofuBin(t), nil)
	planTask := e2eTask(pc.RunPlan, "one", nil)
	fin := g.e2e(t, planTask)
	mustOutcome(t, g, fin, pc.OutcomeOK)
	want, err := json.Marshal(fin.ChangeSet)
	if err != nil {
		t.Fatal(err)
	}
	for i, env := range []map[string]string{{"CLOUD_ACCESS_KEY": "write-credential-A"}, {"OTHER_NAME": "write-credential-B", "MORE": "another-value"}} {
		task := e2eApply(planTask, fin)
		task.Env, task.LeaseToken = env, testLease // 假引擎只认这个领取令牌；运行 ID 与凭据每次不同
		s, _ := g.session(t, task)
		if err := s.prepare(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := writePrivate(s.ex.planFilePath(s.dir), fin.PlanFile); err != nil {
			t.Fatal(err)
		}
		if err := s.ex.init(); err != nil {
			t.Fatal(err)
		}
		view, err := s.ex.inspectPlan(task.AllowedProviders)
		if err != nil {
			t.Fatal(err)
		}
		got, err := json.Marshal(view.changes)
		if err != nil {
			t.Fatal(err)
		}
		digest, _, err := digestOf(view.changes)
		if err != nil {
			t.Fatal(err)
		}
		s.cleanup()
		if !bytes.Equal(got, want) || digest != fin.ChangeSetDigest {
			t.Fatalf("run %d: change set derived from the plan file differs:\n got %s\nwant %s", i, got, want)
		}
	}
}

// 变更集摘要被改过：不执行，状态不动。
func TestE2ETamperedDigestIsStale(t *testing.T) {
	g := newRig(t, tofuBin(t), nil)
	planTask := e2eTask(pc.RunPlan, "one", nil)
	fin := g.e2e(t, planTask)
	mustOutcome(t, g, fin, pc.OutcomeOK)
	task := e2eApply(planTask, fin)
	task.Plan.ChangeSetDigest = strings.Repeat("ab", 32)
	fin = g.e2e(t, task)
	mustOutcome(t, g, fin, pc.OutcomeStale)
	snap := g.eng.snapshot()
	if fin.Applied || snap.statePosts != 0 || snap.state != nil || len(g.eng.eventList()) != 0 {
		t.Fatalf("something was applied: %+v posts=%d", fin, snap.statePosts)
	}
}

// 计划之后状态变过：执行器在动手之前拒绝，按过期上报，状态不动。
func TestE2EStateChangedAfterPlanIsStale(t *testing.T) {
	g := newRig(t, tofuBin(t), nil)
	oldPlan := e2eTask(pc.RunPlan, "one", nil)
	oldFin := g.e2e(t, oldPlan)
	mustOutcome(t, g, oldFin, pc.OutcomeOK)
	// 另一份计划先执行了。
	newPlan := e2eTask(pc.RunPlan, "other", nil)
	newFin := g.e2e(t, newPlan)
	mustOutcome(t, g, newFin, pc.OutcomeOK)
	mustOutcome(t, g, g.e2e(t, e2eApply(newPlan, newFin)), pc.OutcomeOK)
	snap := g.eng.snapshot()
	events := len(g.eng.eventList())

	fin := g.e2e(t, e2eApply(oldPlan, oldFin))
	mustOutcome(t, g, fin, pc.OutcomeStale)
	after := g.eng.snapshot()
	if fin.Applied || !bytes.Equal(snap.state, after.state) || after.statePosts != snap.statePosts || len(g.eng.eventList()) != events {
		t.Fatalf("a stale plan changed something: %+v", fin)
	}
}

// 引擎读状态报 500：运行失败。执行器绝不会把它当成「没有状态」——否则这里会得到一份「全部新建」的计划。
func TestE2EStateReadErrorFailsTheRun(t *testing.T) {
	g := newRig(t, tofuBin(t), nil)
	planTask := e2eTask(pc.RunPlan, "one", nil)
	fin := g.e2e(t, planTask)
	mustOutcome(t, g, fin, pc.OutcomeOK)
	mustOutcome(t, g, g.e2e(t, e2eApply(planTask, fin)), pc.OutcomeOK)

	g.eng.set(func(e *fakeEngine) { e.stateGetStatus = 500 })
	for _, kind := range []string{pc.RunPlan, pc.RunCheck, pc.RunSync} {
		fin = g.e2e(t, e2eTask(kind, "one", nil))
		mustOutcome(t, g, fin, pc.OutcomeErrored)
		if fin.ChangeSet != nil || fin.PlanFile != nil || fin.Error == "" {
			t.Fatalf("%s: finish = %+v", kind, fin)
		}
		// 执行器把状态后端的地址打进了报错：地址里的随机路径已掩码。
		if !strings.Contains(fin.Error+g.eng.logText(), "http://127.0.0.1:") || !strings.Contains(fin.Error+g.eng.logText(), "/********/state") {
			t.Fatalf("%s: proxy address not masked: %q", kind, fin.Error)
		}
	}
	if strings.Contains(g.eng.logText(), "to add") {
		t.Fatalf("the executor planned against an empty state:\n%s", g.eng.logText())
	}
}

// 引擎拒绝状态写入（422）：执行器把最终状态留在工作目录，节点取出它上传为未采纳状态。
func TestE2EStateWriteRejectedUploadsPendingState(t *testing.T) {
	g := newRig(t, tofuBin(t), nil)
	planTask := e2eTask(pc.RunPlan, "one", nil)
	fin := g.e2e(t, planTask)
	mustOutcome(t, g, fin, pc.OutcomeOK)
	g.eng.set(func(e *fakeEngine) { e.statePostStatus = 422 })
	fin = g.e2e(t, e2eApply(planTask, fin))
	mustOutcome(t, g, fin, pc.OutcomeErrored)
	if !fin.Applied {
		t.Fatalf("finish = %+v", fin)
	}
	snap := g.eng.snapshot()
	if snap.state != nil {
		t.Fatal("a rejected state was stored")
	}
	if len(snap.pending) != 1 || !bytes.Contains(snap.pending[0], []byte(`"terraform_data"`)) || !bytes.Contains(snap.pending[0], []byte(`"lineage"`)) {
		t.Fatalf("pending state = %q", snap.pending)
	}
	// 资源其实已经建好：未采纳状态里有它们。
	var st struct {
		Resources []struct {
			Type string `json:"type"`
			Name string `json:"name"`
		} `json:"resources"`
	}
	if err := json.Unmarshal(snap.pending[0], &st); err != nil || len(st.Resources) != 2 {
		t.Fatalf("pending state resources = %+v (%v)", st.Resources, err)
	}
	if exists(g.work + "/" + quarantineDirName) {
		t.Fatal("an uploaded state must not be quarantined")
	}
}

// 引擎一直不可用（状态写入与未采纳状态上传都失败）：最终状态进隔离目录。
func TestE2EStateUnreachableQuarantines(t *testing.T) {
	g := newRig(t, tofuBin(t), nil)
	planTask := e2eTask(pc.RunPlan, "one", nil)
	fin := g.e2e(t, planTask)
	mustOutcome(t, g, fin, pc.OutcomeOK)
	g.eng.set(func(e *fakeEngine) { e.statePostStatus = 503; e.pendingStatus = 503 })
	task := e2eApply(planTask, fin)
	fin = g.e2e(t, task)
	mustOutcome(t, g, fin, pc.OutcomeErrored)
	data, err := os.ReadFile(g.work + "/" + quarantineDirName + "/" + task.RunID + ".tfstate")
	if err != nil || !bytes.Contains(data, []byte(`"terraform_data"`)) {
		t.Fatalf("quarantined state = %q (%v)", data, err)
	}
}

// 本地执行类扩展点：计划阶段的静态检查拒绝，命令从未执行。
func TestE2EProvisionerRejected(t *testing.T) {
	g := newRig(t, tofuBin(t), nil)
	marker := g.work + "/provisioner-ran"
	files := map[string]string{
		"main.tf": `module "m" { source = "./m" }`,
		"m/main.tf": `resource "terraform_data" "x" {
  provisioner "local-exec" {
    command = "touch ` + marker + `"
  }
}`,
	}
	fin := g.e2e(t, e2eTaskNoVars(pc.RunPlan, files))
	mustOutcome(t, g, fin, pc.OutcomeRejected)
	if len(fin.Result.Violations) != 1 || !strings.Contains(fin.Result.Violations[0], "module.m.terraform_data.x") || fin.PlanFile != nil {
		t.Fatalf("finish = %+v", fin)
	}
	if exists(marker) {
		t.Fatal("the provisioner ran")
	}
}

func e2eTaskNoVars(kind string, files map[string]string) *pc.Task {
	task := e2eTask(kind, "x", files)
	task.Variables, task.SensitiveVariables = nil, nil
	return task
}

// 配置了 provider 镜像：安装配置生效（内置 provider 不受影响），流程照常。
func TestE2EProviderMirrorConfig(t *testing.T) {
	mirror := t.TempDir()
	g := newRig(t, tofuBin(t), func(c *Config) { c.ProviderMirror = mirror })
	fin := g.e2e(t, e2eTask(pc.RunPlan, "one", nil))
	mustOutcome(t, g, fin, pc.OutcomeOK)
	if strings.Contains(g.eng.logText(), "CLI configuration") {
		t.Fatalf("the executor complained about the CLI configuration:\n%s", g.eng.logText())
	}
}

// 真实执行器在执行期间收到中断（进程组 SIGINT）：它收尾、写状态后退出。执行本身很快，中断可能落在资源做完
// 之后——两种结果（成功 / 已中断）都必须如实上报，状态必须进了引擎，不留会话目录。
func TestE2EInterruptDuringApply(t *testing.T) {
	g := newRig(t, tofuBin(t), nil)
	planTask := e2eTask(pc.RunPlan, "one", nil)
	fin := g.e2e(t, planTask)
	mustOutcome(t, g, fin, pc.OutcomeOK)
	// 状态写入放慢：中断落在执行器等状态落库的时候。
	g.eng.set(func(e *fakeEngine) { e.statePostDelay = 1500 * time.Millisecond })
	s, _ := g.session(t, e2eApply(planTask, fin))
	done := make(chan struct{})
	go func() { defer close(done); s.run(context.Background()) }()
	waitFor(t, 30*time.Second, "the executor to start writing state", func() bool { return g.eng.snapshot().statePostsBegun > 0 })
	s.interrupt(causeStop, "")
	fin = g.eng.waitFinish(t, 30*time.Second)
	<-done
	if (fin.Outcome != pc.OutcomeOK && fin.Outcome != pc.OutcomeInterrupted) || !fin.Applied {
		t.Fatalf("finish = %+v\n%s", fin, g.eng.logText())
	}
	if !bytes.Contains(g.eng.snapshot().state, []byte(`"terraform_data"`)) {
		t.Fatal("the executor did not persist state after the interrupt")
	}
	if exists(s.dir) {
		t.Fatal("session dir was not removed")
	}
}

// e2eStateAddrs 状态文件里受管资源的地址（测试用的模块没有子模块与下标）。
func e2eStateAddrs(t *testing.T, state []byte) []string {
	t.Helper()
	var doc struct {
		Resources []struct {
			Mode, Type, Name string
		} `json:"resources"`
	}
	if err := json.Unmarshal(state, &doc); err != nil {
		t.Fatalf("state: %v", err)
	}
	var out []string
	for _, r := range doc.Resources {
		if r.Mode == "managed" {
			out = append(out, r.Type+"."+r.Name)
		}
	}
	return out
}

// 改地址（moved）：只改地址的资源在变更集里是「改名」，执行时不产生任何资源动作；改地址同时改了配置的是带
// 原地址的修改。执行后的状态能由变更集解释（引擎的第三条不变式），不带原地址的同一份变更集解释不了。
func TestE2EMovedAddresses(t *testing.T) {
	g := newRig(t, tofuBin(t), nil)
	planTask := e2eTask(pc.RunPlan, "one", nil)
	fin := g.e2e(t, planTask)
	mustOutcome(t, g, fin, pc.OutcomeOK)
	mustOutcome(t, g, g.e2e(t, e2eApply(planTask, fin)), pc.OutcomeOK)
	base := e2eStateAddrs(t, g.eng.snapshot().state)
	eventsBefore := len(g.eng.eventList())

	moved := strings.NewReplacer(
		`resource "terraform_data" "a"`, `resource "terraform_data" "renamed"`,
		`terraform_data.a.output`, `terraform_data.renamed.output`,
		`resource "terraform_data" "s"`, `resource "terraform_data" "s2"`,
		`note = "token`, `note = "changed token`,
	).Replace(e2eModule) + `
moved {
  from = terraform_data.a
  to   = terraform_data.renamed
}
moved {
  from = terraform_data.s
  to   = terraform_data.s2
}
`
	files := map[string]string{"main.tf": moved}
	planTask = e2eTask(pc.RunPlan, "one", files)
	fin = g.e2e(t, planTask)
	mustOutcome(t, g, fin, pc.OutcomeOK)
	if fin.Result.Counts != (pc.Counts{Update: 1}) || len(fin.ChangeSet.Resources) != 2 {
		t.Fatalf("change set = %+v", fin.ChangeSet.Resources)
	}
	r := resourceByAddr(t, fin.ChangeSet, "terraform_data.renamed")
	if r.Action != pc.ActionMove || r.PreviousAddress != "terraform_data.a" || r.ExternalID == "" || r.Before != nil || r.After != nil {
		t.Fatalf("renamed = %+v", r)
	}
	s2 := resourceByAddr(t, fin.ChangeSet, "terraform_data.s2")
	if s2.Action != pc.ActionUpdate || s2.PreviousAddress != "terraform_data.s" {
		t.Fatalf("s2 = %+v", s2)
	}
	approved := fin.ChangeSet

	fin = g.e2e(t, e2eApply(planTask, fin))
	mustOutcome(t, g, fin, pc.OutcomeOK)
	if !fin.Applied || fin.Result.Counts != (pc.Counts{Update: 1}) {
		t.Fatalf("finish = %+v", fin.Result)
	}
	for _, ev := range g.eng.eventList()[eventsBefore:] {
		if ev.Address != "terraform_data.s2" || ev.Action != pc.ActionUpdate {
			t.Fatalf("unexpected event %+v", ev)
		}
	}
	next := e2eStateAddrs(t, g.eng.snapshot().state)
	if !slices.Contains(next, "terraform_data.renamed") || !slices.Contains(next, "terraform_data.s2") || len(next) != 2 {
		t.Fatalf("state addresses = %v", next)
	}
	if err := pc.CheckStateDelta(pc.RunApply, base, next, approved); err != nil {
		t.Fatalf("the approved change set must explain the new state: %v", err)
	}
	stripped := &pc.ChangeSet{Resources: slices.Clone(approved.Resources)}
	for i := range stripped.Resources {
		stripped.Resources[i].PreviousAddress = ""
	}
	if err := pc.CheckStateDelta(pc.RunApply, base, next, stripped); !errors.Is(err, pc.ErrStateDelta) {
		t.Fatalf("without the previous addresses the move is unexplained, got %v", err)
	}

	// 改完之后：再计划没有变更，核对没有差异（待改的地址已经落进状态）。
	mustOutcome(t, g, g.e2e(t, e2eTask(pc.RunPlan, "one", files)), pc.OutcomeNoChanges)
	mustOutcome(t, g, g.e2e(t, e2eTask(pc.RunCheck, "one", files)), pc.OutcomeOK)
}

// 只改地址、别的都不变：仍然生成计划（要执行才会落进状态），执行不产生资源动作。
func TestE2EPureMoveStillPlans(t *testing.T) {
	g := newRig(t, tofuBin(t), nil)
	planTask := e2eTask(pc.RunPlan, "one", nil)
	fin := g.e2e(t, planTask)
	mustOutcome(t, g, fin, pc.OutcomeOK)
	mustOutcome(t, g, g.e2e(t, e2eApply(planTask, fin)), pc.OutcomeOK)
	eventsBefore := len(g.eng.eventList())

	files := map[string]string{"main.tf": strings.NewReplacer(
		`resource "terraform_data" "a"`, `resource "terraform_data" "renamed"`,
		`terraform_data.a.output`, `terraform_data.renamed.output`,
	).Replace(e2eModule) + `
moved {
  from = terraform_data.a
  to   = terraform_data.renamed
}
`}
	planTask = e2eTask(pc.RunPlan, "one", files)
	fin = g.e2e(t, planTask)
	mustOutcome(t, g, fin, pc.OutcomeOK)
	if fin.Result.Counts != (pc.Counts{}) || len(fin.ChangeSet.Resources) != 1 || fin.ChangeSet.Resources[0].Action != pc.ActionMove {
		t.Fatalf("change set = %+v", fin.ChangeSet.Resources)
	}
	fin = g.e2e(t, e2eApply(planTask, fin))
	mustOutcome(t, g, fin, pc.OutcomeOK)
	if len(g.eng.eventList()) != eventsBefore {
		t.Fatalf("a pure move must not act on any resource: %+v", g.eng.eventList()[eventsBefore:])
	}
	if next := e2eStateAddrs(t, g.eng.snapshot().state); !slices.Contains(next, "terraform_data.renamed") || slices.Contains(next, "terraform_data.a") {
		t.Fatalf("state addresses = %v", next)
	}
}
