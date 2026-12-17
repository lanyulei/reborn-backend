package runner

import (
	"encoding/json"
	"strings"
	"testing"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/secretmask"
)

// driftedFiles 实际与状态有差异的模块：只读核对读到 drift.json 里的两条差异。withDriftInPlan 为真时计划文件里
// 也带着同样的差异（真实的执行器在生成计划时会再刷新一次）。
func driftedFiles(t *testing.T, withDriftInPlan bool) map[string]string {
	t.Helper()
	files := planFiles(t)
	files["refresh_exit"] = "2"
	files["drift.json"] = string(readTestdata(t, "drift.json"))
	if withDriftInPlan {
		var plan, drift map[string]json.RawMessage
		if err := json.Unmarshal(readTestdata(t, "plan.json"), &plan); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(readTestdata(t, "drift.json"), &drift); err != nil {
			t.Fatal(err)
		}
		plan["resource_drift"] = drift["resource_drift"]
		merged, err := json.Marshal(plan)
		if err != nil {
			t.Fatal(err)
		}
		files["show.json"] = string(merged)
	}
	return files
}

// 回滚计划：有差异也照常生成计划，差异随结果上报。
func TestRevertPlanKeepsGoingWithDrift(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	task := newTask(pc.RunPlan, driftedFiles(t, true))
	task.Revert = true
	fin := g.runSession(t, task)
	if fin.Outcome != pc.OutcomeOK || fin.Drift == nil || len(fin.Drift.Resources) != 2 || fin.ChangeSet == nil || len(fin.PlanFile) == 0 {
		t.Fatalf("finish = %+v", fin)
	}
	// 不带回滚标记的同一个任务：有差异即放弃。
	g = newRig(t, writeFakeExecutor(t), nil)
	if fin := g.runSession(t, newTask(pc.RunPlan, driftedFiles(t, true))); fin.Outcome != pc.OutcomeDrifted || fin.ChangeSet != nil {
		t.Fatalf("finish = %+v", fin)
	}
}

// 回滚计划生成期间实际又变了（两次刷新读到的差异不同）：不生成计划。
func TestRevertPlanStopsWhenDriftChangesMeanwhile(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	task := newTask(pc.RunPlan, driftedFiles(t, false))
	task.Revert = true
	fin := g.runSession(t, task)
	if fin.Outcome != pc.OutcomeDrifted || fin.ChangeSet != nil || fin.PlanFile != nil {
		t.Fatalf("finish = %+v", fin)
	}
}

// 回滚计划的执行：执行前读到的差异必须与生成计划时的那一份完全相同。
func TestApplyRevertPlanChecksDriftDigest(t *testing.T) {
	files := driftedFiles(t, true)
	view, err := tofuParsePlan([]byte(files["drift.json"]), []string{builtinProv}, secretmask.New())
	if err != nil {
		t.Fatal(err)
	}
	digest, _, err := digestOf(view.drift)
	if err != nil {
		t.Fatal(err)
	}

	g := newRig(t, writeFakeExecutor(t), nil)
	task := applyTask(t, g, files)
	task.Plan.DriftDigest = digest
	if fin := g.runSession(t, task); fin.Outcome != pc.OutcomeOK || !fin.Applied {
		t.Fatalf("matching drift: finish = %+v", fin)
	}

	// 差异与审批时的不同：不执行。
	g = newRig(t, writeFakeExecutor(t), nil)
	task = applyTask(t, g, files)
	task.Plan.DriftDigest = strings.Repeat("0", 64)
	if fin := g.runSession(t, task); fin.Outcome != pc.OutcomeDrifted || fin.Applied || fin.Drift == nil {
		t.Fatalf("different drift: finish = %+v", fin)
	}

	// 普通计划：有任何差异都不执行（与此前一致）。
	g = newRig(t, writeFakeExecutor(t), nil)
	task = applyTask(t, g, files)
	if fin := g.runSession(t, task); fin.Outcome != pc.OutcomeDrifted || fin.Applied {
		t.Fatalf("plain plan with drift: finish = %+v", fin)
	}

	// 要回滚的差异已经没有了（有人在平台之外改回去了）：计划文件里的动作已经不对，不执行。
	g = newRig(t, writeFakeExecutor(t), nil)
	gone := planFiles(t)
	task = applyTask(t, g, gone)
	task.Plan.DriftDigest = digest
	if fin := g.runSession(t, task); fin.Outcome != pc.OutcomeStale || fin.Applied {
		t.Fatalf("drift gone: finish = %+v", fin)
	}
}

// 豁免：只涉及已豁免属性的差异不算差异；其余照报。
func TestWaiversFilterDrift(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	task := newTask(pc.RunCheck, driftedFiles(t, false))
	task.Waivers = []pc.Waiver{{Address: "terraform_data.sens", Attributes: []string{"input", "output"}}}
	fin := g.runSession(t, task)
	if fin.Outcome != pc.OutcomeDrifted || fin.Drift == nil || len(fin.Drift.Resources) != 1 || fin.Drift.Resources[0].Address != "terraform_data.del" {
		t.Fatalf("finish = %+v drift = %+v", fin, fin.Drift)
	}
	if fin.Result.WaiversDropped != "" || !strings.Contains(g.eng.logText(), "==> validate -no-color") {
		t.Fatalf("waivers must be validated and kept: dropped = %q\n%s", fin.Result.WaiversDropped, g.eng.logText())
	}

	// 只豁免了其中一个变化的属性：整条差异照报。
	g = newRig(t, writeFakeExecutor(t), nil)
	task = newTask(pc.RunCheck, driftedFiles(t, false))
	task.Waivers = []pc.Waiver{{Address: "terraform_data.sens", Attributes: []string{"input"}}}
	if fin := g.runSession(t, task); fin.Outcome != pc.OutcomeDrifted || len(fin.Drift.Resources) != 2 {
		t.Fatalf("partially waived: finish = %+v", fin)
	}

	// 没有豁免的任务不调用 validate。
	g = newRig(t, writeFakeExecutor(t), nil)
	g.runSession(t, newTask(pc.RunCheck, planFiles(t)))
	if strings.Contains(g.eng.logText(), "==> validate") {
		t.Fatal("validate must only run when the task carries waivers")
	}
}

// 豁免的覆盖文件让配置加载不了：丢弃全部豁免照常运行，并在结果里写明。
func TestWaiversDroppedWhenConfigDoesNotLoad(t *testing.T) {
	for name, marker := range map[string]string{"validate fails": "validate_exit", "init fails": "init_fail_with_waivers"} {
		t.Run(name, func(t *testing.T) {
			g := newRig(t, writeFakeExecutor(t), nil)
			files := driftedFiles(t, false)
			files[marker] = "1"
			task := newTask(pc.RunCheck, files)
			task.Waivers = []pc.Waiver{{Address: "terraform_data.sens", Attributes: []string{"input", "output"}}}
			fin := g.runSession(t, task)
			if fin.Outcome != pc.OutcomeDrifted || len(fin.Drift.Resources) != 2 || fin.Result.WaiversDropped == "" {
				t.Fatalf("finish = %+v", fin)
			}
			if !strings.Contains(g.eng.logText(), "waivers dropped") {
				t.Fatalf("the drop must be logged:\n%s", g.eng.logText())
			}
		})
	}
}

// 不合法的豁免（地址或属性名带了标识符之外的字符）：任务直接拒绝，不写任何文件。
func TestWaiversRejectInjection(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	task := newTask(pc.RunCheck, planFiles(t))
	task.Waivers = []pc.Waiver{{Address: "terraform_data.a", Attributes: []string{"input]\n}\n}\nresource \"x\" \"y\" {"}}}
	if fin := g.runSession(t, task); fin.Outcome != pc.OutcomeError || !strings.Contains(fin.Error, "waivers") {
		t.Fatalf("finish = %+v", fin)
	}
}

func TestWaiverOverride(t *testing.T) {
	got := string(waiverOverride([]pc.Waiver{
		{Address: "alicloud_instance.web", Attributes: []string{"description", "tags"}},
		{Address: "alicloud_disk.data-1", Attributes: []string{"tags"}},
	}))
	for _, want := range []string{
		"resource \"alicloud_instance\" \"web\" {\n  lifecycle {\n    ignore_changes = [description, tags]\n  }\n}\n",
		"resource \"alicloud_disk\" \"data-1\" {\n  lifecycle {\n    ignore_changes = [tags]\n  }\n}\n",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("override file misses %q:\n%s", want, got)
		}
	}
}
