package runner

import (
	"bytes"
	"strings"
	"testing"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// e2eStackless 一条不属于栈的任务：没有栈、变量与凭据。
func e2eStackless(kind string, files map[string]string) *pc.Task {
	task := e2eTask(kind, "", files)
	task.StackID, task.Variables, task.Env, task.SensitiveVariables = "", nil, nil, nil
	return task
}

// 模板校验：真实的 OpenTofu 做初始化与 validate。不读写状态（引擎不应看到任何状态请求）；配置有错时上报诊断
// （位置、摘要、详情），以 OutcomeRejected 结束；执行器起不来（provider 装不上）是另一种结束方式。
func TestE2EValidate(t *testing.T) {
	g := newRig(t, tofuBin(t), nil)

	// 通过。
	fin := g.e2e(t, e2eStackless(pc.RunValidate, map[string]string{"main.tf": `
variable "platform_region" { type = string }
resource "terraform_data" "a" { input = "x" }
`}))
	mustOutcome(t, g, fin, pc.OutcomeOK)
	if len(fin.Result.Diagnostics) != 0 || fin.Applied {
		t.Fatalf("finish = %+v", fin)
	}
	// 不通过：引用了不存在的变量、写了 provider 不认识的参数。
	fin = g.e2e(t, e2eStackless(pc.RunValidate, map[string]string{"broken.tf": `
resource "terraform_data" "a" { input = var.nope }
resource "terraform_data" "b" {
  input      = "x"
  not_a_real = 1
}
`}))
	mustOutcome(t, g, fin, pc.OutcomeRejected)
	diags := fin.Result.Diagnostics
	if len(diags) != 2 || !strings.Contains(fin.Error, "2 error") {
		t.Fatalf("diagnostics = %+v error = %q", diags, fin.Error)
	}
	bySummary := map[string]pc.Diagnostic{}
	for _, d := range diags {
		if d.Severity != "error" || d.File != "broken.tf" || d.Line == 0 || d.Column == 0 || d.Detail == "" {
			t.Fatalf("diagnostic = %+v", d)
		}
		bySummary[d.Summary] = d
	}
	// 文件以换行开头：引用不存在的变量在第 2 行，不认识的参数在第 5 行。
	if bySummary["Reference to undeclared input variable"].Line != 2 || bySummary["Unsupported argument"].Line != 5 {
		t.Fatalf("positions = %+v", bySummary)
	}
	// 两种运行都没有碰状态后端。
	snap := g.eng.snapshot()
	if snap.stateGets != 0 || snap.statePosts != 0 || snap.badAuth != 0 {
		t.Fatalf("validation must not touch the state backend: gets=%d posts=%d bad=%d", snap.stateGets, snap.statePosts, snap.badAuth)
	}

	// provider 装不上（清单里的 provider 在镜像目录里没有）：未能启动执行，不是配置错误。
	fin = g.e2e(t, e2eStackless(pc.RunValidate, map[string]string{"main.tf": `
terraform {
  required_providers {
    local = { source = "hashicorp/local", version = "9.9.9" }
  }
}
`}))
	mustOutcome(t, g, fin, pc.OutcomeErrored)
	if len(fin.Result.Diagnostics) != 0 || !strings.Contains(g.eng.logText(), "init") {
		t.Fatalf("finish = %+v", fin)
	}
}

// 存量资源导入：状态为空的栈，带上导入清单去计划，得到 import 动作；执行（只读凭据的任务）后状态里有这个资源。
// 声明与实际不一致的导入带上前后值并标出差异。移出：模板不再声明资源，带上移出清单计划得到 forget 动作，
// 执行后状态里没有了它。
func TestE2EImportAndForget(t *testing.T) {
	g := newRig(t, tofuBin(t), nil)
	declared := map[string]string{"main.tf": "resource \"terraform_data\" \"a\" {\n  input = null\n}\n"}

	planTask := e2eTask(pc.RunPlan, "", declared)
	planTask.Imports = []pc.ImportSpec{{Address: "terraform_data.a", ID: "x-123"}}
	fin := g.e2e(t, planTask)
	mustOutcome(t, g, fin, pc.OutcomeOK)
	a := resourceByAddr(t, fin.ChangeSet, "terraform_data.a")
	if a.Action != pc.ActionImport || a.ImportDrift || a.ExternalID != "x-123" || fin.Result.Counts != (pc.Counts{Import: 1}) {
		t.Fatalf("import plan: %+v counts = %+v", a, fin.Result.Counts)
	}
	apply := e2eApply(planTask, fin)
	apply.Imports = planTask.Imports
	fin = g.e2e(t, apply)
	mustOutcome(t, g, fin, pc.OutcomeOK)
	if !fin.Applied || fin.Result.Counts != (pc.Counts{Import: 1}) {
		t.Fatalf("import apply: %+v", fin.Result)
	}
	if state := g.eng.snapshot().state; !bytes.Contains(state, []byte(`"x-123"`)) {
		t.Fatalf("the imported resource is not in the state: %s", state)
	}
	// 导入之后的计划：声明与状态一致，没有变更。
	mustOutcome(t, g, g.e2e(t, e2eTask(pc.RunPlan, "", declared)), pc.OutcomeNoChanges)

	// 状态里已有的资源再写进导入清单：执行器当它没有变化（不报错，也不重复导入）。
	planTask = e2eTask(pc.RunPlan, "", declared)
	planTask.Imports = []pc.ImportSpec{{Address: "terraform_data.a", ID: "another-id"}}
	mustOutcome(t, g, g.e2e(t, planTask), pc.OutcomeNoChanges)

	// 声明与实际不一致：仍然是 import，但标出差异并带上前后值（前是云上的实际值，后是声明）。
	planTask = e2eTask(pc.RunPlan, "", map[string]string{"main.tf": declared["main.tf"] +
		"resource \"terraform_data\" \"b\" {\n  input = \"declared\"\n}\n"})
	planTask.Imports = []pc.ImportSpec{{Address: "terraform_data.b", ID: "y-456"}}
	fin = g.e2e(t, planTask)
	mustOutcome(t, g, fin, pc.OutcomeOK)
	b := resourceByAddr(t, fin.ChangeSet, "terraform_data.b")
	if b.Action != pc.ActionImport || !b.ImportDrift || !bytes.Contains(b.After, []byte("declared")) ||
		!bytes.Contains(b.Before, []byte(`"input":null`)) || b.ExternalID != "y-456" {
		t.Fatalf("mismatched import = %+v before = %s after = %s", b, b.Before, b.After)
	}

	// 移出：模板不再声明这个资源。
	empty := map[string]string{"main.tf": "# the resource was removed from this module\n"}
	planTask = e2eTask(pc.RunPlan, "", empty)
	planTask.Forgets = []string{"terraform_data.a"}
	fin = g.e2e(t, planTask)
	mustOutcome(t, g, fin, pc.OutcomeOK)
	a = resourceByAddr(t, fin.ChangeSet, "terraform_data.a")
	if a.Action != pc.ActionForget || a.ExternalID != "x-123" || a.After != nil || fin.Result.Counts != (pc.Counts{Forget: 1}) {
		t.Fatalf("forget plan = %+v counts = %+v", a, fin.Result.Counts)
	}
	apply = e2eApply(planTask, fin)
	apply.Forgets = planTask.Forgets
	fin = g.e2e(t, apply)
	mustOutcome(t, g, fin, pc.OutcomeOK)
	if fin.Result.Counts != (pc.Counts{Forget: 1}) || bytes.Contains(g.eng.snapshot().state, []byte(`"terraform_data"`)) {
		t.Fatalf("forget apply: %+v state = %s", fin.Result, g.eng.snapshot().state)
	}
	// 资源声明还在时不能移出：执行器自己就报错（Removed resource block still exists），计划类运行以出错结束。
	// （此时状态里已经没有 a，执行器不会走到这一步报错：先把它导回来。）
	planTask = e2eTask(pc.RunPlan, "", declared)
	planTask.Forgets = []string{"terraform_data.a"}
	if fin = g.e2e(t, planTask); fin.Outcome == pc.OutcomeOK {
		t.Fatalf("forgetting a resource that is still declared must not plan: %+v", fin)
	}
}

// 迁出平台：把状态里的全部资源移出状态而不销毁（tofu state rm），资源声明照旧留在模板里。
func TestE2EDetach(t *testing.T) {
	g := newRig(t, tofuBin(t), nil)
	planTask := e2eTask(pc.RunPlan, "one", nil)
	fin := g.e2e(t, planTask)
	mustOutcome(t, g, fin, pc.OutcomeOK)
	mustOutcome(t, g, g.e2e(t, e2eApply(planTask, fin)), pc.OutcomeOK)
	if state := g.eng.snapshot().state; bytes.Count(state, []byte(`"terraform_data"`)) < 2 {
		t.Fatalf("resources before detach = %d", bytes.Count(state, []byte(`"terraform_data"`)))
	}

	fin = g.e2e(t, e2eTask(pc.RunDetach, "one", nil))
	mustOutcome(t, g, fin, pc.OutcomeOK)
	if fin.Result.Detached != 2 || !fin.Applied {
		t.Fatalf("finish = %+v", fin.Result)
	}
	if state := g.eng.snapshot().state; bytes.Contains(state, []byte(`"terraform_data"`)) || !bytes.Contains(state, []byte(`"lineage"`)) {
		t.Fatalf("state after detach = %s", state)
	}
	if log := g.eng.logText(); strings.Contains(log, "sensitive-variable-value") || strings.Contains(log, "read-only-credential") {
		t.Fatal("secret in the run log")
	}
	// 空栈迁出：没有资源可移，照样成功。
	fin = g.e2e(t, e2eTask(pc.RunDetach, "one", nil))
	mustOutcome(t, g, fin, pc.OutcomeOK)
	if fin.Result.Detached != 0 || fin.Applied {
		t.Fatalf("detach of an empty stack = %+v", fin.Result)
	}
}
