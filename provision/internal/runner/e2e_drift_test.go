package runner

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// 带外变更的端到端测试：真实的 OpenTofu + 只读写本机文件的 provider（hashicorp/local）。内置的 terraform_data
// 造不出实际与状态的差异；local_file 可以——把它写的文件删掉，就是一次带外删除。不碰云。
//
// 需要 TOFU_BIN 与 TOFU_LOCAL_MIRROR（含 hashicorp/local 2.5.2 的文件系统镜像目录，
// `tofu providers mirror <目录>` 生成）；缺任何一个即跳过。

const (
	localProv = "registry.opentofu.org/hashicorp/local"

	e2eDriftModule = `
terraform {
  required_providers {
    local = {
      source  = "hashicorp/local"
      version = "2.5.2"
    }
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
variable "dir" { type = string }
resource "local_file" "f" {
  filename = "${var.dir}/f.txt"
  content  = var.plain
}
`
)

type driftLab struct {
	g    *testRig
	dir  string
	file string
}

func newDriftLab(t *testing.T) *driftLab {
	t.Helper()
	bin := tofuBin(t)
	mirror := os.Getenv("TOFU_LOCAL_MIRROR")
	if mirror == "" {
		t.Skip("TOFU_LOCAL_MIRROR is not set: drift end-to-end tests are skipped")
	}
	dir := t.TempDir()
	return &driftLab{
		g:   newRig(t, bin, func(c *Config) { c.ProviderMirror = mirror }),
		dir: dir, file: filepath.Join(dir, "f.txt"),
	}
}

func (l *driftLab) task(kind, plain string) *pc.Task {
	task := e2eTask(kind, plain, map[string]string{"main.tf": e2eDriftModule})
	dir, _ := json.Marshal(l.dir)
	task.Variables["dir"] = dir
	task.AllowedProviders = []string{localProv}
	return task
}

// create 计划并执行，建出文件。
func (l *driftLab) create(t *testing.T, plain string) {
	t.Helper()
	plan := l.task(pc.RunPlan, plain)
	fin := l.g.e2e(t, plan)
	mustOutcome(t, l.g, fin, pc.OutcomeOK)
	apply := l.task(pc.RunApply, plain)
	apply.Plan = &pc.TaskPlan{PlanID: "plan-1", File: fin.PlanFile, FileSHA256: fin.PlanFileSHA256, ChangeSetDigest: fin.ChangeSetDigest}
	mustOutcome(t, l.g, l.g.e2e(t, apply), pc.OutcomeOK)
	if got, err := os.ReadFile(l.file); err != nil || string(got) != plain {
		t.Fatalf("file = %q, %v", got, err)
	}
}

// 带外删除 → 核对与普通计划都报差异 → 回滚计划照常生成 → 执行后文件回来了 → 核对无差异。
func TestE2ERevertOutOfBandDelete(t *testing.T) {
	l := newDriftLab(t)
	l.create(t, "one")
	if err := os.Remove(l.file); err != nil {
		t.Fatal(err)
	}

	fin := l.g.e2e(t, l.task(pc.RunCheck, "one"))
	mustOutcome(t, l.g, fin, pc.OutcomeDrifted)
	if len(fin.Drift.Resources) != 1 || fin.Drift.Resources[0].Address != "local_file.f" || fin.Drift.Resources[0].Action != pc.ActionDelete {
		t.Fatalf("drift = %+v", fin.Drift)
	}
	mustOutcome(t, l.g, l.g.e2e(t, l.task(pc.RunPlan, "one")), pc.OutcomeDrifted)

	revert := l.task(pc.RunPlan, "one")
	revert.Revert = true
	fin = l.g.e2e(t, revert)
	mustOutcome(t, l.g, fin, pc.OutcomeOK)
	if fin.Drift == nil || len(fin.Drift.Resources) != 1 || fin.Result.Counts != (pc.Counts{Create: 1}) {
		t.Fatalf("revert plan: drift = %+v counts = %+v", fin.Drift, fin.Result.Counts)
	}
	driftDigest, err := fin.Drift.Digest()
	if err != nil {
		t.Fatal(err)
	}

	// 不带差异摘要去执行这份计划（当作普通计划）：执行前核对有差异，不动手。
	apply := l.task(pc.RunApply, "one")
	apply.Plan = &pc.TaskPlan{PlanID: "plan-2", File: fin.PlanFile, FileSHA256: fin.PlanFileSHA256, ChangeSetDigest: fin.ChangeSetDigest}
	if got := l.g.e2e(t, apply); got.Outcome != pc.OutcomeDrifted || got.Applied {
		t.Fatalf("plain apply over drift: %+v", got)
	}

	apply = l.task(pc.RunApply, "one")
	apply.Plan = &pc.TaskPlan{
		PlanID: "plan-2", File: fin.PlanFile, FileSHA256: fin.PlanFileSHA256, ChangeSetDigest: fin.ChangeSetDigest, DriftDigest: driftDigest,
	}
	got := l.g.e2e(t, apply)
	mustOutcome(t, l.g, got, pc.OutcomeOK)
	if content, err := os.ReadFile(l.file); err != nil || string(content) != "one" || !got.Applied {
		t.Fatalf("after revert: file = %q, %v; finish = %+v", content, err, got)
	}
	mustOutcome(t, l.g, l.g.e2e(t, l.task(pc.RunCheck, "one")), pc.OutcomeOK)
}

// 回滚计划批准之后，有人在平台之外把资源改回去了：要回滚的差异已经没有，计划不执行。
func TestE2ERevertPlanIsStaleOnceDriftIsGone(t *testing.T) {
	l := newDriftLab(t)
	l.create(t, "one")
	if err := os.Remove(l.file); err != nil {
		t.Fatal(err)
	}
	revert := l.task(pc.RunPlan, "one")
	revert.Revert = true
	fin := l.g.e2e(t, revert)
	mustOutcome(t, l.g, fin, pc.OutcomeOK)
	driftDigest, err := fin.Drift.Digest()
	if err != nil {
		t.Fatal(err)
	}
	// local_file 以内容的摘要判断文件是否还在：原样写回去，差异就消失了。
	if err := os.WriteFile(l.file, []byte("one"), 0o600); err != nil {
		t.Fatal(err)
	}
	apply := l.task(pc.RunApply, "one")
	apply.Plan = &pc.TaskPlan{
		PlanID: "plan-2", File: fin.PlanFile, FileSHA256: fin.PlanFileSHA256, ChangeSetDigest: fin.ChangeSetDigest, DriftDigest: driftDigest,
	}
	if got := l.g.e2e(t, apply); got.Outcome != pc.OutcomeStale || got.Applied {
		t.Fatalf("finish = %+v", got)
	}
}

// 采纳：状态跟随实际。带外删除之后做状态同步，状态里不再有这个资源，核对无差异；文件没有被重建。
func TestE2EAdoptOutOfBandDelete(t *testing.T) {
	l := newDriftLab(t)
	l.create(t, "one")
	if err := os.Remove(l.file); err != nil {
		t.Fatal(err)
	}
	mustOutcome(t, l.g, l.g.e2e(t, l.task(pc.RunSync, "one")), pc.OutcomeOK)
	mustOutcome(t, l.g, l.g.e2e(t, l.task(pc.RunCheck, "one")), pc.OutcomeOK)
	if exists(l.file) {
		t.Fatal("state sync must not recreate the resource")
	}
	if got := e2eStateAddrs(t, l.g.eng.snapshot().state); len(got) != 0 {
		t.Fatalf("state still lists %v", got)
	}
}

// 豁免：覆盖文件里的 ignore_changes 真的生效（声明改了、已豁免的属性不产生变更）；过时的豁免（资源或属性
// 已不存在）被丢弃，运行照常进行。
func TestE2EWaivers(t *testing.T) {
	l := newDriftLab(t)
	l.create(t, "one")

	// 没有豁免：改了 content 就是一条变更。
	fin := l.g.e2e(t, l.task(pc.RunPlan, "two"))
	mustOutcome(t, l.g, fin, pc.OutcomeOK)

	waived := l.task(pc.RunPlan, "two")
	waived.Waivers = []pc.Waiver{{Address: "local_file.f", Attributes: []string{"content"}}}
	fin = l.g.e2e(t, waived)
	mustOutcome(t, l.g, fin, pc.OutcomeNoChanges)
	if fin.Result.WaiversDropped != "" {
		t.Fatalf("a valid waiver was dropped: %s", fin.Result.WaiversDropped)
	}

	for name, w := range map[string]pc.Waiver{
		"unknown attribute": {Address: "local_file.f", Attributes: []string{"no_such_attribute"}},
		"missing resource":  {Address: "local_file.gone", Attributes: []string{"content"}},
	} {
		stale := l.task(pc.RunPlan, "two")
		stale.Waivers = []pc.Waiver{w, {Address: "local_file.f", Attributes: []string{"content"}}}
		if w.Address == "local_file.f" {
			stale.Waivers = []pc.Waiver{w}
		}
		fin = l.g.e2e(t, stale)
		// 豁免整组丢弃：content 的变化重新出现，运行没有失败。
		mustOutcome(t, l.g, fin, pc.OutcomeOK)
		if fin.Result.WaiversDropped == "" {
			t.Fatalf("%s: the stale waiver must be reported as dropped", name)
		}
	}
}
