package runner

import (
	"bufio"
	"bytes"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/secretmask"
)

// testdata 里的 plan.json / apply.jsonl / apply_stale.jsonl / plan_provisioner.json 是 OpenTofu 1.13.11 的真实输出
// （只用内置的 terraform_data）：覆盖新建、原地修改、销毁、两种替换顺序、无变化、数据源读取、敏感属性、
// 替换原因、执行后才知道的值、子模块。drift*.json 是按同一格式手工拼的（terraform_data 造不出真实的差异）。

func resourceByAddr(t *testing.T, cs *pc.ChangeSet, addr string) pc.ResourceChange {
	t.Helper()
	for _, r := range cs.Resources {
		if r.Address == addr {
			return r
		}
	}
	t.Fatalf("resource %s not in change set", addr)
	return pc.ResourceChange{}
}

func TestParsePlanTranslatesEveryAction(t *testing.T) {
	view, err := tofuParsePlan(readTestdata(t, "plan.json"), []string{builtinProv}, secretmask.New())
	if err != nil {
		t.Fatal(err)
	}
	if len(view.violations) != 0 {
		t.Fatalf("unexpected violations: %v", view.violations)
	}
	if !view.drift.Empty() {
		t.Fatalf("unexpected drift: %+v", view.drift)
	}
	cs := view.changes
	var addrs []string
	for _, r := range cs.Resources {
		addrs = append(addrs, r.Address)
	}
	// 无变化（keep）与数据源（data.terraform_remote_state.rs）不在其中；按地址升序。
	want := []string{
		"module.child.terraform_data.inner", "terraform_data.cbd", "terraform_data.del", "terraform_data.idx[0]",
		"terraform_data.idx[1]", "terraform_data.new", "terraform_data.repl", "terraform_data.sens", "terraform_data.upd",
	}
	if !slices.Equal(addrs, want) {
		t.Fatalf("addresses = %v\nwant %v", addrs, want)
	}
	if c := cs.Counts(); c != (pc.Counts{Create: 3, Update: 3, Replace: 2, Delete: 1}) {
		t.Fatalf("counts = %+v", c)
	}

	cbd := resourceByAddr(t, cs, "terraform_data.cbd")
	if cbd.Action != pc.ActionReplace || !cbd.CreateBeforeDestroy || !slices.Equal(cbd.ReplacePaths, []string{"triggers_replace"}) {
		t.Fatalf("cbd = %+v", cbd)
	}
	repl := resourceByAddr(t, cs, "terraform_data.repl")
	if repl.Action != pc.ActionReplace || repl.CreateBeforeDestroy || !slices.Equal(repl.ReplacePaths, []string{"triggers_replace"}) {
		t.Fatalf("repl = %+v", repl)
	}
	if repl.ExternalID == "" || repl.Type != "terraform_data" || repl.Provider != builtinProv {
		t.Fatalf("repl identity = %+v", repl)
	}

	del := resourceByAddr(t, cs, "terraform_data.del")
	if del.Action != pc.ActionDelete || del.After != nil || del.ExternalID != "8a007f0d-8a29-7bff-cc9f-607d9fc7bf2e" {
		t.Fatalf("del = %+v", del)
	}

	// 新建：没有 before、没有云上标识；执行后才知道的值为 null 并列在 Unknown。
	created := resourceByAddr(t, cs, "terraform_data.new")
	if created.Action != pc.ActionCreate || created.Before != nil || created.ExternalID != "" {
		t.Fatalf("new = %+v", created)
	}
	if !slices.Equal(created.Unknown, []string{"id", "input.from", "output"}) {
		t.Fatalf("new.Unknown = %v", created.Unknown)
	}
	var after map[string]any
	if err := json.Unmarshal(created.After, &after); err != nil {
		t.Fatal(err)
	}
	input := after["input"].(map[string]any)
	if v, ok := after["id"]; !ok || v != nil {
		t.Fatalf("unknown id must be an explicit null: %s", created.After)
	}
	if v, ok := input["from"]; !ok || v != nil || input["fixed"] != "f" {
		t.Fatalf("new.after.input = %v", input)
	}
	// 敏感标记的值打码。
	if input["secret"] != sensitiveText {
		t.Fatalf("sensitive value leaked: %s", created.After)
	}

	// 数字保持原文（不经 float64）。
	sens := resourceByAddr(t, cs, "terraform_data.sens")
	if !bytes.Contains(sens.Before, []byte(`"big":12345678901234567890`)) {
		t.Fatalf("big number mangled: %s", sens.Before)
	}
	// 输出值的变化。
	if len(cs.Outputs) != 1 || cs.Outputs[0] != (pc.OutputChange{Name: "o", Action: pc.ActionUpdate}) {
		t.Fatalf("outputs = %+v", cs.Outputs)
	}
}

// 敏感值的三层打码：执行器的敏感标记、键名像凭据的属性、任务凭据明文。
// 实测到的缺口：terraform_data 的 output 不带敏感标记，旧密码以明文出现在 before.output.password——
// 靠键名规则兜住；嵌在别的字符串里的凭据靠凭据明文兜住。
func TestParsePlanMasksSecrets(t *testing.T) {
	raw := readTestdata(t, "plan.json")
	if !bytes.Contains(raw, []byte("hunter2-secret-value")) || !bytes.Contains(raw, []byte("hunter3-secret-value")) {
		t.Fatal("fixture no longer contains the secrets this test is about")
	}
	view, err := tofuParsePlan(raw, []string{builtinProv}, secretmask.New("hunter3-secret-value"))
	if err != nil {
		t.Fatal(err)
	}
	out, err := json.Marshal(view.changes)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{"hunter2-secret-value", "hunter3-secret-value"} {
		if bytes.Contains(out, []byte(secret)) {
			t.Fatalf("secret %q survived in the change set:\n%s", secret, out)
		}
	}
	sens := resourceByAddr(t, view.changes, "terraform_data.sens")
	var loose map[string]any
	if err := json.Unmarshal(sens.Before, &loose); err != nil {
		t.Fatal(err)
	}
	before := map[string]map[string]any{"input": loose["input"].(map[string]any), "output": loose["output"].(map[string]any)}
	if before["input"]["password"] != sensitiveText || before["output"]["password"] != sensitiveText {
		t.Fatalf("password not masked: %s", sens.Before)
	}
	if before["input"]["name"] != "x" {
		t.Fatalf("non-sensitive sibling was masked: %s", sens.Before)
	}
}

// 同一份计划 JSON、同一组凭据，翻译两次得到逐字节相同的变更集与摘要（审批看到的 = 要执行的）。
func TestParsePlanIsDeterministic(t *testing.T) {
	raw := readTestdata(t, "plan.json")
	var digests []string
	for range 5 {
		view, err := tofuParsePlan(raw, []string{builtinProv}, secretmask.New("hunter3-secret-value", "one"))
		if err != nil {
			t.Fatal(err)
		}
		d, _, err := digestOf(view.changes)
		if err != nil {
			t.Fatal(err)
		}
		digests = append(digests, d)
	}
	for _, d := range digests[1:] {
		if d != digests[0] {
			t.Fatalf("digest differs between runs: %v", digests)
		}
	}
	// 凭据集合不同，摘要可以不同——但只在凭据确实出现在取值里时。
	other, err := tofuParsePlan(raw, []string{builtinProv}, secretmask.New("a-secret-that-appears-nowhere"))
	if err != nil {
		t.Fatal(err)
	}
	plain, err := tofuParsePlan(raw, []string{builtinProv}, secretmask.New())
	if err != nil {
		t.Fatal(err)
	}
	d1, _, _ := digestOf(other.changes)
	d2, _, _ := digestOf(plain.changes)
	if d1 != d2 {
		t.Fatal("a secret that appears nowhere changed the digest")
	}
}

func TestParseDrift(t *testing.T) {
	view, err := tofuParsePlan(readTestdata(t, "drift.json"), []string{builtinProv}, secretmask.New())
	if err != nil {
		t.Fatal(err)
	}
	if view.drift.Empty() || len(view.drift.Resources) != 2 {
		t.Fatalf("drift = %+v", view.drift)
	}
	gone := resourceByAddr(t, view.drift, "terraform_data.del")
	if gone.Action != pc.ActionDelete || gone.ExternalID == "" {
		t.Fatalf("gone = %+v", gone)
	}
	changed := resourceByAddr(t, view.drift, "terraform_data.sens")
	if changed.Action != pc.ActionUpdate || !bytes.Contains(changed.After, []byte("changed-out-of-band")) {
		t.Fatalf("changed = %+v", changed)
	}
	if bytes.Contains(changed.After, []byte("hunter")) || bytes.Contains(changed.Before, []byte("hunter")) {
		t.Fatalf("secret leaked into drift: %s / %s", changed.Before, changed.After)
	}
	// 差异里不带输出值；无变化的资源不算差异。
	if len(view.drift.Outputs) != 0 {
		t.Fatalf("drift must not carry outputs: %+v", view.drift.Outputs)
	}
	// 根模块里的资源带上「属性由哪个变量赋值」：input 整个取自 var.secret；计划变更里不带。
	if !changed.ConfigKnown || changed.Config["input"] != "secret" {
		t.Fatalf("config of sens = known %v %v", changed.ConfigKnown, changed.Config)
	}
	// 模板里已没有的资源（del）读不出声明：ConfigKnown 为假。
	if gone.ConfigKnown || gone.Config != nil {
		t.Fatalf("config of del = %+v", gone)
	}
	for _, rc := range view.changes.Resources {
		if rc.ConfigKnown || rc.Config != nil {
			t.Fatalf("plan changes must not carry config: %+v", rc)
		}
	}
}

func TestExpressionVariable(t *testing.T) {
	cases := map[string]string{
		`{"references":["var.size"]}`:                                   "size",
		`{"references":["var.tags","var.tags"]}`:                        "",
		`{"references":["var.m.k","var.m"]}`:                            "",
		`{"references":["terraform_data.x.output","terraform_data.x"]}`: "",
		`{"constant_value":"r"}`:                                        "",
		`[{"a":{"references":["var.x"]}}]`:                              "",
		`{"references":["count.index"]}`:                                "",
		``:                                                              "",
	}
	for raw, want := range cases {
		if got := tofuExpressionVariable([]byte(raw)); got != want {
			t.Errorf("%s: got %q want %q", raw, got, want)
		}
	}
	if tofuConfigAddress(`alicloud_instance.web["a[1]"]`) != "alicloud_instance.web" || tofuConfigAddress("x.y[0]"+deposedMark+"abcd)") != "x.y" {
		t.Fatal("config address must drop the index and the deposed mark")
	}
}

// 仅输出值不同不算差异。
func TestParseDriftOutputsOnly(t *testing.T) {
	view, err := tofuParsePlan(readTestdata(t, "drift_outputs_only.json"), []string{builtinProv}, secretmask.New())
	if err != nil {
		t.Fatal(err)
	}
	if !view.drift.Empty() {
		t.Fatalf("output-only differences must not count as drift: %+v", view.drift)
	}
}

// patchPlan 在计划 JSON 上做一处修改（构造真实执行器难以产生的输入）。
func patchPlan(t *testing.T, raw []byte, fn func(plan map[string]any)) []byte {
	t.Helper()
	var plan map[string]any
	if err := json.Unmarshal(raw, &plan); err != nil {
		t.Fatal(err)
	}
	fn(plan)
	out, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestStaticChecks(t *testing.T) {
	// 真实输出：两层子模块里的资源带 local-exec。
	view, err := tofuParsePlan(readTestdata(t, "plan_provisioner.json"), []string{builtinProv}, secretmask.New())
	if err != nil {
		t.Fatal(err)
	}
	if len(view.violations) != 1 || !strings.Contains(view.violations[0], "module.a.module.inner.terraform_data.deep") ||
		!strings.Contains(view.violations[0], "local-exec") {
		t.Fatalf("violations = %v", view.violations)
	}

	// 白名单之外的 provider：资源变更里、配置里各一处。
	view, err = tofuParsePlan(readTestdata(t, "plan.json"), []string{"registry.opentofu.org/hashicorp/aws"}, secretmask.New())
	if err != nil {
		t.Fatal(err)
	}
	if len(view.violations) != 1 || !strings.Contains(view.violations[0], builtinProv) {
		t.Fatalf("violations = %v", view.violations)
	}
	raw := patchPlan(t, readTestdata(t, "plan.json"), func(plan map[string]any) {
		conf := plan["configuration"].(map[string]any)["provider_config"].(map[string]any)
		conf["evil"] = map[string]any{"name": "evil", "full_name": "registry.opentofu.org/evil/evil"}
	})
	view, err = tofuParsePlan(raw, []string{builtinProv}, secretmask.New())
	if err != nil {
		t.Fatal(err)
	}
	if len(view.violations) != 1 || !strings.Contains(view.violations[0], "evil/evil") {
		t.Fatalf("violations = %v", view.violations)
	}

	// 非本地的模块来源（子模块的子模块）。
	raw = patchPlan(t, readTestdata(t, "plan_provisioner.json"), func(plan map[string]any) {
		root := plan["configuration"].(map[string]any)["root_module"].(map[string]any)
		a := root["module_calls"].(map[string]any)["a"].(map[string]any)["module"].(map[string]any)
		inner := a["module_calls"].(map[string]any)["inner"].(map[string]any)
		inner["source"] = "git::https://example.com/mod.git"
		delete(inner["module"].(map[string]any)["resources"].([]any)[0].(map[string]any), "provisioners")
	})
	view, err = tofuParsePlan(raw, []string{builtinProv}, secretmask.New())
	if err != nil {
		t.Fatal(err)
	}
	if len(view.violations) != 1 || !strings.Contains(view.violations[0], "module.a.module.inner") ||
		!strings.Contains(view.violations[0], "only local module paths") {
		t.Fatalf("violations = %v", view.violations)
	}

	// 平台解释不了的动作不放行。
	raw = patchPlan(t, readTestdata(t, "plan.json"), func(plan map[string]any) {
		rc := plan["resource_changes"].([]any)[2].(map[string]any)
		rc["change"].(map[string]any)["actions"] = []any{"bogus"}
	})
	view, err = tofuParsePlan(raw, []string{builtinProv}, secretmask.New())
	if err != nil {
		t.Fatal(err)
	}
	if len(view.violations) != 1 || !strings.Contains(view.violations[0], "unsupported action") {
		t.Fatalf("violations = %v", view.violations)
	}
}

// 替换失败后遗留的旧对象：与当前对象同地址，变更集里用后缀区分；执行时它的销毁记在原地址上。
func TestDeposedObject(t *testing.T) {
	raw := patchPlan(t, readTestdata(t, "plan.json"), func(plan map[string]any) {
		rcs := plan["resource_changes"].([]any)
		var upd map[string]any
		for _, rc := range rcs {
			if rc.(map[string]any)["address"] == "terraform_data.upd" {
				upd = rc.(map[string]any)
			}
		}
		plan["resource_changes"] = append(rcs, map[string]any{
			"address": "terraform_data.upd", "mode": "managed", "type": "terraform_data", "provider_name": builtinProv,
			"deposed": "abcd1234",
			"change":  map[string]any{"actions": []any{"delete"}, "before": upd["change"].(map[string]any)["before"], "after": nil},
		})
	})
	view, err := tofuParsePlan(raw, []string{builtinProv}, secretmask.New())
	if err != nil {
		t.Fatal(err)
	}
	dep := resourceByAddr(t, view.changes, "terraform_data.upd (deposed abcd1234)")
	if dep.Action != pc.ActionDelete {
		t.Fatalf("deposed = %+v", dep)
	}
	allowed := tofuAllowedActions(view.changes)
	if got := allowed["terraform_data.upd"]; !slices.Contains(got, pc.ActionUpdate) || !slices.Contains(got, pc.ActionDelete) {
		t.Fatalf("allowed actions for terraform_data.upd = %v", got)
	}
}

func TestErroredPlanRejected(t *testing.T) {
	raw := patchPlan(t, readTestdata(t, "plan.json"), func(plan map[string]any) { plan["errored"] = true })
	if _, err := tofuParsePlan(raw, []string{builtinProv}, secretmask.New()); err == nil {
		t.Fatal("a plan file that records a failed plan must not be translated")
	}
	if _, err := tofuParsePlan([]byte("{not json"), nil, secretmask.New()); err == nil {
		t.Fatal("malformed json must fail")
	}
}

// ---------------------------------------------------------------------------
// apply -json 的事件流
// ---------------------------------------------------------------------------

type streamRecorder struct {
	logs       []string
	events     []pc.ProgressEvent
	violations []string
}

func (r *streamRecorder) sink() applySink {
	return applySink{
		event: func(address, action, phase, message string) {
			r.events = append(r.events, pc.ProgressEvent{Address: address, Action: action, Phase: phase, Message: message})
		},
		violate: func(detail string) { r.violations = append(r.violations, detail) },
	}
}

func feed(t *testing.T, st *tofuStream, data []byte) {
	t.Helper()
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(make([]byte, 0, 64<<10), 1<<20)
	for sc.Scan() {
		st.line(sc.Bytes())
	}
}

func approvedFromPlan(t *testing.T) *pc.ChangeSet {
	t.Helper()
	view, err := tofuParsePlan(readTestdata(t, "plan.json"), []string{builtinProv}, secretmask.New())
	if err != nil {
		t.Fatal(err)
	}
	return view.changes
}

// 真实的执行输出（与 plan.json 是同一次变更）：每个动作都在已批准的范围内；替换表现为一次 delete 与一次 create；
// 数据源的读取不产生事件；带地址的诊断归到资源上。
func TestApplyStreamRealOutput(t *testing.T) {
	approved := approvedFromPlan(t)
	rec := &streamRecorder{}
	st := newTofuStream(tofuAllowedActions(approved), func(s string) { rec.logs = append(rec.logs, s) }, rec.sink())
	feed(t, st, readTestdata(t, "apply.jsonl"))
	out := st.outcome(approved)

	if len(rec.violations) != 0 {
		t.Fatalf("unexpected violations: %v", rec.violations)
	}
	if !out.started || out.stale {
		t.Fatalf("outcome = %+v", out)
	}
	if out.counts != (pc.Counts{Create: 3, Update: 3, Replace: 2, Delete: 1}) {
		t.Fatalf("counts = %+v", out.counts)
	}
	// 9 个资源、11 个动作（两个替换各两步），每个动作一条开始、一条完成。
	if len(rec.events) != 22 {
		t.Fatalf("events = %d", len(rec.events))
	}
	steps := map[string][]string{}
	for _, ev := range rec.events {
		if strings.HasPrefix(ev.Address, "data.") {
			t.Fatalf("data source read must not produce an event: %+v", ev)
		}
		steps[ev.Address] = append(steps[ev.Address], ev.Action+"/"+ev.Phase)
	}
	if got := steps["terraform_data.repl"]; !slices.Equal(got, []string{"delete/start", "delete/complete", "create/start", "create/complete"}) {
		t.Fatalf("destroy-first replace steps = %v", got)
	}
	if got := steps["terraform_data.cbd"]; !slices.Equal(got, []string{"create/start", "create/complete", "delete/start", "delete/complete"}) {
		t.Fatalf("create-first replace steps = %v", got)
	}
	if len(out.failures) != 1 || out.failures[0].Address != "data.terraform_remote_state.rs" ||
		!strings.Contains(out.failures[0].Message, "Unable to find remote state") {
		t.Fatalf("failures = %+v", out.failures)
	}
	if !strings.Contains(out.errText, "Unable to read remote state") {
		t.Fatalf("errText = %q", out.errText)
	}
	if !slices.Contains(rec.logs, "terraform_data.del: Destruction complete after 0s") {
		t.Fatalf("messages must reach the log: %v", rec.logs[:5])
	}
}

func TestApplyStreamStale(t *testing.T) {
	rec := &streamRecorder{}
	st := newTofuStream(tofuAllowedActions(approvedFromPlan(t)), func(string) {}, rec.sink())
	feed(t, st, readTestdata(t, "apply_stale.jsonl"))
	out := st.outcome(nil)
	if !out.stale || out.started || !strings.Contains(out.errText, tofuStaleSummary) {
		t.Fatalf("outcome = %+v", out)
	}
}

func hookLine(kind, addr, action string) string {
	b, _ := json.Marshal(map[string]any{
		"@level": "info", "@message": addr + ": " + kind, "type": kind,
		"hook": map[string]any{"resource": map[string]any{"addr": addr}, "action": action},
	})
	return string(b)
}

// 计划外的动作：每一种都在动作开始的那一行就回调（事后发现——销毁可能已经完成）。
func TestApplyStreamUnplannedAction(t *testing.T) {
	approved := approvedFromPlan(t)
	cases := []struct {
		name, addr, action string
		violation          bool
	}{
		{"delete of a resource approved for update", "terraform_data.upd", "delete", true},
		{"create of a resource approved for delete", "terraform_data.del", "create", true},
		{"update of a resource approved for create", "terraform_data.new", "update", true},
		{"delete of a resource approved for create", "terraform_data.new", "delete", true},
		{"any action on a resource absent from the change set", "terraform_data.keep", "update", true},
		{"unknown action", "terraform_data.upd", "forget", true},
		{"approved delete", "terraform_data.del", "delete", false},
		{"delete step of an approved replace", "terraform_data.repl", "delete", false},
		{"create step of an approved replace", "terraform_data.cbd", "create", false},
		{"data source read", "data.terraform_remote_state.rs", "read", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rec := &streamRecorder{}
			st := newTofuStream(tofuAllowedActions(approved), func(string) {}, rec.sink())
			st.line([]byte(hookLine("apply_start", c.addr, c.action)))
			if got := len(rec.violations) == 1; got != c.violation {
				t.Fatalf("violations = %v, want violation = %v", rec.violations, c.violation)
			}
			if c.violation && (!strings.Contains(rec.violations[0], c.addr) || !strings.Contains(rec.violations[0], c.action)) {
				t.Fatalf("violation text = %q", rec.violations[0])
			}
			// 只回调一次。
			st.line([]byte(hookLine("apply_start", c.addr, c.action)))
			if len(rec.violations) > 1 {
				t.Fatalf("violate called %d times", len(rec.violations))
			}
		})
	}
	// 状态同步：任何资源动作都是计划外的。
	rec := &streamRecorder{}
	st := newTofuStream(map[string][]string{}, func(string) {}, rec.sink())
	st.line([]byte(hookLine("apply_start", "terraform_data.upd", "update")))
	if len(rec.violations) != 1 {
		t.Fatalf("sync must not allow any action: %v", rec.violations)
	}
}

func TestApplyStreamErroredAndGarbage(t *testing.T) {
	rec := &streamRecorder{}
	approved := approvedFromPlan(t)
	st := newTofuStream(tofuAllowedActions(approved), func(s string) { rec.logs = append(rec.logs, s) }, rec.sink())
	st.line([]byte(hookLine("apply_start", "terraform_data.new", "create")))
	st.line([]byte(hookLine("apply_errored", "terraform_data.new", "create")))
	st.line([]byte(`{"@level":"error","@message":"Error: quota exceeded","type":"diagnostic","diagnostic":{"severity":"error","summary":"quota exceeded","detail":"limit 5","address":"terraform_data.new"}}`))
	st.line([]byte(`{"@level":"warn","@message":"Warning: deprecated","type":"diagnostic","diagnostic":{"severity":"warning","summary":"deprecated"}}`))
	st.line([]byte("panic: something went very wrong"))
	st.line([]byte(`{"truncated json`))
	st.line([]byte("   "))
	out := st.outcome(approved)
	if len(out.failures) != 1 || out.failures[0].Message != "quota exceeded: limit 5" {
		t.Fatalf("failures = %+v", out.failures)
	}
	if out.errText != "" || out.counts.Total() != 0 {
		t.Fatalf("outcome = %+v", out)
	}
	if len(rec.events) != 2 || rec.events[1].Phase != pc.PhaseErrored {
		t.Fatalf("events = %+v", rec.events)
	}
	if !slices.Contains(rec.logs, "panic: something went very wrong") || !slices.Contains(rec.logs, `{"truncated json`) {
		t.Fatalf("non-event lines must reach the log verbatim: %v", rec.logs)
	}
}

// ---------------------------------------------------------------------------
// 任务内容的保留项
// ---------------------------------------------------------------------------

func TestCheckTaskReservedFiles(t *testing.T) {
	ex := newTofu(nil, nil, secretmask.New(), "", 0)
	bad := []string{
		"override.tf", "x_override.tf", "backend_override.tofu", "override.tf.json", "a_override.tofu.json",
		tofuOverrideFile, tofuVarsFile, "terraform.tfvars", "terraform.tfvars.json", "z.auto.tfvars", "z.auto.tfvars.json",
		"terraform.tfstate", "errored.tfstate", ".terraform/modules/modules.json", ".terraform/terraform.tfstate", ".terraformrc",
	}
	for _, name := range bad {
		if err := ex.checkTask(map[string]string{"main.tf": "", name: ""}, nil); err == nil {
			t.Errorf("module file %q must be refused", name)
		}
	}
	good := map[string]string{
		"main.tf": "", "variables.tf": "", ".terraform.lock.hcl": "", "modules/net/override.tf": "", "overrides.tf": "",
		"templates/user_data.tftpl": "", "modules/net/terraform.tfvars": "",
	}
	if err := ex.checkTask(good, map[string]string{"ALICLOUD_ACCESS_KEY": "x"}); err != nil {
		t.Fatalf("legitimate module refused: %v", err)
	}
	for _, name := range []string{"TF_CLI_ARGS", "TF_VAR_x", "tf_log", "TOFU_X"} {
		if err := ex.checkTask(good, map[string]string{name: "x"}); err == nil {
			t.Errorf("env %q must be refused", name)
		}
	}
}

func TestLayout(t *testing.T) {
	ex := newTofu(nil, nil, secretmask.New(), "/opt/providers", 0)
	mod, sess, err := ex.layout(&pc.Task{
		Kind: pc.RunPlan, Files: map[string]string{"main.tf": "", tofuLockFile: ""},
		Variables: map[string]json.RawMessage{"n": json.RawMessage(`3`)},
	}, "http://127.0.0.1:4000/abcd/state")
	if err != nil {
		t.Fatal(err)
	}
	if !ex.lockfile {
		t.Fatal("lock file not detected")
	}
	if string(mod[tofuVarsFile]) != `{"n":3}` {
		t.Fatalf("vars = %s", mod[tofuVarsFile])
	}
	// 覆盖文件只换后端类型，不写地址：地址写进去会被计划文件带到执行时，而那时转发口已经换了。
	override := string(mod[tofuOverrideFile])
	if !strings.HasSuffix(tofuOverrideFile, "_override.tf") || !strings.Contains(override, `backend "http" {}`) || strings.Contains(override, "127.0.0.1") {
		t.Fatalf("override = %s", override)
	}
	for _, name := range []string{"TF_HTTP_ADDRESS", "TF_HTTP_LOCK_ADDRESS", "TF_HTTP_UNLOCK_ADDRESS"} {
		if ex.env()[name] != "http://127.0.0.1:4000/abcd/state" {
			t.Fatalf("%s = %q", name, ex.env()[name])
		}
	}
	if !strings.Contains(string(sess[tofuCLIConfig]), `path    = "/opt/providers"`) || !strings.Contains(string(sess[tofuCLIConfig]), "direct") {
		t.Fatalf("cli config = %s", sess[tofuCLIConfig])
	}
	if ex.env()["TF_CLI_CONFIG_FILE"] != "../"+tofuCLIConfig || ex.env()["TF_IN_AUTOMATION"] != "1" || ex.env()["TF_INPUT"] != "0" {
		t.Fatalf("env = %v", ex.env())
	}
	// 没有配置镜像：不写安装配置。
	ex = newTofu(nil, nil, secretmask.New(), "", 0)
	_, sess, err = ex.layout(&pc.Task{Kind: pc.RunPlan, Files: map[string]string{"main.tf": ""}}, "http://127.0.0.1:1/x/state")
	if err != nil || len(sess) != 0 || ex.lockfile {
		t.Fatalf("sess = %v, err = %v", sess, err)
	}
	if _, ok := ex.env()["TF_CLI_CONFIG_FILE"]; ok {
		t.Fatal("TF_CLI_CONFIG_FILE must not be set without a mirror")
	}
}

// 回归：计划类运行（只读凭据）与执行类运行（写凭据 / 临时凭据）的环境变量、领取令牌都不同。变更集的打码若用到
// 这些每次运行才有的值，同一份计划文件两次导出的变更集就不同，执行前的摘要核对永远过不了。
// 这里让只读凭据里带一个出现在资源属性中的值（"bye"，如地域名），断言两次的摘要仍然相同，且敏感变量照常打码。
func TestChangeSetDigestIgnoresPerRunSecrets(t *testing.T) {
	raw := readTestdata(t, "plan.json")
	if !bytes.Contains(raw, []byte(`"input":"bye"`)) {
		t.Fatal("fixture no longer contains the attribute value this test is about")
	}
	sensitive := map[string]json.RawMessage{"pw": json.RawMessage(`"hunter3-secret-value"`)}
	planTask := &pc.Task{
		LeaseToken: "lease-of-the-plan-run", Variables: sensitive, SensitiveVariables: []string{"pw"},
		Env: map[string]string{"CLOUD_REGION": "bye", "CLOUD_KEY": "read-only-credential"},
	}
	applyTask := &pc.Task{
		LeaseToken: "lease-of-the-apply-run", Variables: sensitive, SensitiveVariables: []string{"pw"},
		Env: map[string]string{"CLOUD_KEY": "temporary-write-credential"},
	}
	digests := make([]string, 0, 2)
	for _, task := range []*pc.Task{planTask, applyTask} {
		view, err := tofuParsePlan(raw, []string{builtinProv}, secretmask.New(variableSecrets(task)...))
		if err != nil {
			t.Fatal(err)
		}
		out, err := json.Marshal(view.changes)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(out, []byte("hunter3-secret-value")) {
			t.Fatal("a sensitive variable value leaked into the change set")
		}
		if !bytes.Contains(out, []byte(`"bye"`)) {
			t.Fatal("an environment variable value was masked in the change set; the digest would differ between plan and apply")
		}
		digest, err := view.changes.Digest()
		if err != nil {
			t.Fatal(err)
		}
		digests = append(digests, digest)
	}
	if digests[0] != digests[1] {
		t.Fatalf("digest at plan %s != digest before apply %s", digests[0], digests[1])
	}
	// 日志与失败原因的掩码仍然包含环境变量取值与领取令牌。
	all := taskSecrets(planTask, "")
	for _, want := range []string{"read-only-credential", "lease-of-the-plan-run", "hunter3-secret-value"} {
		if !slices.Contains(all, want) {
			t.Fatalf("taskSecrets() lost %q", want)
		}
	}
}

// 改地址（moved）：计划变更里翻成「只改地址」或带原地址的修改；差异里不理会。
func TestTranslateMoved(t *testing.T) {
	rcs := []tofuResourceChange{
		{Address: "x.b", Mode: "managed", Type: "x", PreviousAddress: "x.a", Change: tofuChange{
			Actions: []string{"no-op"}, Before: json.RawMessage(`{"id":"i-1","v":1}`), After: json.RawMessage(`{"id":"i-1","v":1}`),
		}},
		{Address: "x.d", Mode: "managed", Type: "x", PreviousAddress: "x.d", Change: tofuChange{Actions: []string{"no-op"}}},
		{Address: "x.f", Mode: "managed", Type: "x", PreviousAddress: "x.e", Change: tofuChange{
			Actions: []string{"update"}, Before: json.RawMessage(`{"id":"i-2","v":1}`), After: json.RawMessage(`{"id":"i-2","v":2}`),
		}},
		{Address: "x.h", Mode: "managed", Type: "x", PreviousAddress: "x.g", Change: tofuChange{Actions: []string{"create"}, After: json.RawMessage(`{}`)}},
	}
	cs, violations, err := tofuTranslate(rcs, false, secretmask.New())
	if err != nil {
		t.Fatal(err)
	}
	if err := cs.Normalize(); err != nil {
		t.Fatal(err)
	}
	if len(cs.Resources) != 2 {
		t.Fatalf("change set = %+v", cs.Resources)
	}
	move, update := cs.Resources[0], cs.Resources[1]
	if move.Address != "x.b" || move.Action != pc.ActionMove || move.PreviousAddress != "x.a" || move.ExternalID != "i-1" || move.Before != nil || move.After != nil {
		t.Fatalf("move = %+v", move)
	}
	if update.Address != "x.f" || update.Action != pc.ActionUpdate || update.PreviousAddress != "x.e" || update.After == nil {
		t.Fatalf("update = %+v", update)
	}
	if len(violations) != 1 || !strings.Contains(violations[0], "unsupported move from x.g") {
		t.Fatalf("violations = %q", violations)
	}
	// 只改地址不允许任何执行动作；带原地址的修改只许 update。
	allowed := tofuAllowedActions(cs)
	if len(allowed["x.b"]) != 0 || len(allowed["x.a"]) != 0 || !slices.Equal(allowed["x.f"], []string{pc.ActionUpdate}) {
		t.Fatalf("allowed = %v", allowed)
	}

	// 差异：只改地址的不算差异；改了地址又确有差异的按现地址报告，不带原地址。
	drift, violations, err := tofuTranslate(rcs[:1], true, secretmask.New())
	if err != nil || len(violations) != 0 || len(drift.Resources) != 0 {
		t.Fatalf("drift = %+v violations = %q err = %v", drift.Resources, violations, err)
	}
	drift, _, err = tofuTranslate(rcs[2:3], true, secretmask.New())
	if err != nil || len(drift.Resources) != 1 || drift.Resources[0].PreviousAddress != "" || drift.Resources[0].Action != pc.ActionUpdate {
		t.Fatalf("drift = %+v err = %v", drift.Resources, err)
	}
}

// 导入与移出（平台下发的状态操作清单）：导入且声明与实际一致是不带差异的 import；不一致的 import 带上前后值
// 并标出差异（由 core 的守卫拦下）；移出是 forget，只有变化前的值。执行器给不出的组合、差异里的导入一律不放行。
func TestTranslateStateOps(t *testing.T) {
	rcs := []tofuResourceChange{
		{Address: "x.a", Mode: "managed", Type: "x", Change: tofuChange{
			Actions: []string{"no-op"}, Importing: json.RawMessage(`{"id":"i-1"}`),
			Before: json.RawMessage(`{"id":"i-1","v":"actual"}`), After: json.RawMessage(`{"id":"i-1","v":"actual"}`),
		}},
		{Address: "x.b", Mode: "managed", Type: "x", Change: tofuChange{
			Actions: []string{"update"}, Importing: json.RawMessage(`{"id":"i-2"}`),
			Before: json.RawMessage(`{"id":"i-2","v":"actual"}`), After: json.RawMessage(`{"id":"i-2","v":"declared"}`),
		}},
		{Address: "x.c", Mode: "managed", Type: "x", Change: tofuChange{
			Actions: []string{"forget"}, Before: json.RawMessage(`{"id":"i-3"}`), After: nil,
		}},
		{Address: "x.d", Mode: "managed", Type: "x", Change: tofuChange{
			Actions: []string{"delete"}, Importing: json.RawMessage(`{"id":"i-4"}`),
		}},
	}
	cs, violations, err := tofuTranslate(rcs, false, secretmask.New())
	if err != nil {
		t.Fatal(err)
	}
	if err := cs.Normalize(); err != nil {
		t.Fatal(err)
	}
	if len(cs.Resources) != 3 || len(violations) != 1 || !strings.Contains(violations[0], "x.d") {
		t.Fatalf("change set = %+v violations = %q", cs.Resources, violations)
	}
	a, b, c := cs.Resources[0], cs.Resources[1], cs.Resources[2]
	if a.Action != pc.ActionImport || a.ImportDrift || a.ExternalID != "i-1" || string(a.After) != `{"id":"i-1","v":"actual"}` {
		t.Fatalf("import = %+v after = %s", a, a.After)
	}
	if b.Action != pc.ActionImport || !b.ImportDrift || string(b.Before) != `{"id":"i-2","v":"actual"}` || string(b.After) != `{"id":"i-2","v":"declared"}` {
		t.Fatalf("mismatched import = %+v before = %s after = %s", b, b.Before, b.After)
	}
	if c.Action != pc.ActionForget || c.Before == nil || c.After != nil || c.ExternalID != "i-3" {
		t.Fatalf("forget = %+v", c)
	}
	if c := cs.Counts(); c.Import != 2 || c.Forget != 1 || c.Total() != 0 || !cs.StateOnly() {
		t.Fatalf("counts = %+v", c)
	}
	// 导入的资源在执行时可能被报成 update；移出的资源不许出现任何动作。
	allowed := tofuAllowedActions(cs)
	if !slices.Equal(allowed["x.a"], []string{pc.ActionUpdate, pc.ActionImport}) || len(allowed["x.c"]) != 0 {
		t.Fatalf("allowed = %v", allowed)
	}
	// 差异里出现导入或移出：解释不了，不放行。
	for _, rc := range rcs[:3] {
		if _, violations, err := tofuTranslate([]tofuResourceChange{rc}, true, secretmask.New()); err != nil || len(violations) != 1 {
			t.Fatalf("drift with %s: violations = %q err = %v", rc.Address, violations, err)
		}
	}
}

// 状态操作清单翻成的配置片段：地址与云上标识原样写进配置，所以按契约的字符规则再核对一遍——标识里只要有
// 配置语法的字符（引号、反斜杠、换行）或会被当成选项的前导连字符，整份不写。
func TestStateOpsFiles(t *testing.T) {
	imp, rm, err := stateOpsFiles(
		[]pc.ImportSpec{{Address: `x.web["a"]`, ID: "i-1/abc:def="}, {Address: "x.db[0]", ID: "rm-1"}},
		[]string{"x.old[0]", `x.map["k"]`},
	)
	if err != nil {
		t.Fatal(err)
	}
	// 清单按地址升序规范化后再写。
	wantImport := "# 由平台生成：要纳管的存量资源（状态操作清单）。\n" +
		"import {\n  to = x.db[0]\n  id = \"rm-1\"\n}\n" +
		"import {\n  to = x.web[\"a\"]\n  id = \"i-1/abc:def=\"\n}\n"
	if string(imp) != wantImport {
		t.Fatalf("import file = %q", imp)
	}
	wantRemoved := "# 由平台生成：要移出状态而不销毁的资源（状态操作清单）。\n" +
		"removed {\n  from = x.map[\"k\"]\n  lifecycle {\n    destroy = false\n  }\n}\n" +
		"removed {\n  from = x.old[0]\n  lifecycle {\n    destroy = false\n  }\n}\n"
	if string(rm) != wantRemoved {
		t.Fatalf("removed file = %q", rm)
	}
	for name, bad := range map[string]struct {
		imports []pc.ImportSpec
		forgets []string
	}{
		"quote in id":      {imports: []pc.ImportSpec{{Address: "x.a", ID: `i-1"}b`}}},
		"newline in id":    {imports: []pc.ImportSpec{{Address: "x.a", ID: "a\nb"}}},
		"empty id":         {imports: []pc.ImportSpec{{Address: "x.a"}}},
		"bad address":      {imports: []pc.ImportSpec{{Address: "x.a b", ID: "i"}}},
		"forbidden import": {imports: []pc.ImportSpec{{Address: "data.x.a", ID: "i"}}},
		"bad forget":       {forgets: []string{"module.m.x.a"}},
		"duplicate":        {imports: []pc.ImportSpec{{Address: "x.a", ID: "i"}}, forgets: []string{"x.a"}},
	} {
		if _, _, err := stateOpsFiles(bad.imports, bad.forgets); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
	if imp, rm, err := stateOpsFiles(nil, nil); err != nil || imp != nil || rm != nil {
		t.Fatalf("empty list must write nothing: %v %v %v", imp, rm, err)
	}
	for _, name := range []string{tofuImportFile, tofuRemovedFile} {
		if !tofuReservedRootFile(name) {
			t.Errorf("%s must be reserved for the platform", name)
		}
	}
}

// 模板校验运行不属于栈：不写变量取值、不写状态后端覆盖文件，初始化时不配置后端；也不需要状态后端地址。
func TestLayoutStackless(t *testing.T) {
	ex := newTofu(nil, nil, secretmask.New(), "/opt/providers", 0)
	mod, sess, err := ex.layout(&pc.Task{Kind: pc.RunValidate, Files: map[string]string{"main.tf": ""}}, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := mod[tofuVarsFile]; ok {
		t.Error("a validation run must not write variable values")
	}
	if _, ok := mod[tofuOverrideFile]; ok {
		t.Error("a validation run must not configure the state backend")
	}
	if len(sess) != 1 || !strings.Contains(string(sess[tofuCLIConfig]), "/opt/providers") {
		t.Fatalf("session files = %v", sess)
	}
	if !ex.stackless {
		t.Fatal("the executor must skip backend configuration")
	}
	// 属于栈的运行照常写变量与状态后端。
	ex = newTofu(nil, nil, secretmask.New(), "", 0)
	mod, sess, err = ex.layout(&pc.Task{Kind: pc.RunDetach, Files: map[string]string{"main.tf": ""}}, "http://127.0.0.1:1/x/state")
	if err != nil || ex.stackless || mod[tofuOverrideFile] == nil || len(sess) != 0 {
		t.Fatalf("stack run: mod = %v sess = %v err = %v", mod, sess, err)
	}
}
