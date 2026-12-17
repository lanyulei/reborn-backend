package biz

import (
	"encoding/json"
	"slices"
	"testing"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// 一期补全的判定：可打标签的资源类型、连带删除提示、引用方向、放行销毁的栈名确认、模板登记的提醒与依赖锁文件、
// 数据范围的档位。都是纯函数，这里逐条给出正反用例。

func cs(resources ...pc.ResourceChange) *pc.ChangeSet {
	return &pc.ChangeSet{Resources: resources}
}

// 可打标签的资源类型没有设置标签即拦截；设了标签却没带栈标签的照旧拦截；tags 要到执行后才知道的跳过。
func TestGuardTaggableTypes(t *testing.T) {
	taggable := map[string]struct{}{"alicloud_instance": {}}
	cases := []struct {
		name   string
		change pc.ResourceChange
		block  bool
	}{
		{"taggable type without tags", change(pc.ActionCreate, "alicloud_instance.a", "alicloud_instance", json.RawMessage(`{"name":"a"}`)), true},
		{"taggable type with null tags", change(pc.ActionUpdate, "alicloud_instance.a", "alicloud_instance", json.RawMessage(`{"tags":null}`)), true},
		{"taggable type with stack tag", change(pc.ActionCreate, "alicloud_instance.a", "alicloud_instance", tagged("")), false},
		{"taggable type with tags but no stack tag", change(pc.ActionCreate, "alicloud_instance.a", "alicloud_instance", json.RawMessage(`{"tags":{"team":"ops"}}`)), true},
		{"taggable type, tags known after apply", pc.ResourceChange{
			Address: "alicloud_instance.a", Type: "alicloud_instance", Action: pc.ActionCreate,
			After: json.RawMessage(`{"tags":{}}`), Unknown: []string{"tags"},
		}, false},
		{"type outside the list without tags", change(pc.ActionCreate, "x_vm.a", "x_vm", json.RawMessage(`{"name":"a"}`)), false},
		{"delete is not checked for tags", change(pc.ActionDelete, "alicloud_instance.a", "alicloud_instance", nil), false},
	}
	for _, tc := range cases {
		res := Guard(GuardInput{
			Stack: GuardStack{ID: guardStackID}, Changes: cs(tc.change), Taggable: taggable,
			Limits: GuardLimits{BlastCount: 5, BlastPercent: 30, WarnResources: 200, MaxResources: 500},
		})
		if got := hasFinding(res, pc.GuardBlock, pc.RuleMissingTag, tc.change.Address); got != tc.block {
			t.Errorf("%s: missing_tag block = %v, want %v (findings %+v)", tc.name, got, tc.block, res.Findings)
		}
	}
}

// 连带删除只是提示：同类资源合并成一条，列出个数与连带的类别；不在关系表里的类型不提。
func TestGuardCascade(t *testing.T) {
	res := Guard(GuardInput{
		Changes: cs(
			change(pc.ActionDelete, "alicloud_instance.a", "alicloud_instance", nil),
			change(pc.ActionReplace, "alicloud_instance.b", "alicloud_instance", nil),
			change(pc.ActionDelete, "alicloud_kms_key.k", "alicloud_kms_key", nil),
			change(pc.ActionDelete, "x_vm.c", "x_vm", nil),
		),
		Limits: GuardLimits{BlastCount: 100, BlastPercent: 100, WarnResources: 200, MaxResources: 500},
	})
	if res.Blocked || res.Elevated {
		t.Fatalf("cascade must not block or elevate: %+v", res.Findings)
	}
	var instances, keys bool
	for _, f := range res.Findings {
		if f.Rule != pc.RuleCascadeDelete || f.Level != pc.GuardWarn {
			continue
		}
		switch f.Address {
		case "alicloud_instance":
			instances = true
			if f.Count != 2 || len(f.Cascade) != 2 {
				t.Errorf("instance finding = %+v, want count 2 with two cascade kinds", f)
			}
		case "alicloud_kms_key":
			keys = true
			if f.Count != 1 || f.Cascade[0] != pc.CascadeEncryptedData {
				t.Errorf("key finding = %+v, want one encrypted_data", f)
			}
		case "x_vm":
			t.Errorf("x_vm is not in the cascade table: %+v", f)
		}
	}
	if !instances || !keys {
		t.Errorf("findings = %+v, want one for alicloud_instance and one for alicloud_kms_key", res.Findings)
	}
}

// 引用方向：只能上层引用下层（计算 > 数据 > 网络）；「其它」层与没有分层的栈不限制。
func TestReferenceAllowed(t *testing.T) {
	cases := []struct {
		from, to string
		ok       bool
	}{
		{pc.LayerCompute, pc.LayerData, true},
		{pc.LayerCompute, pc.LayerNetwork, true},
		{pc.LayerData, pc.LayerNetwork, true},
		{pc.LayerCompute, pc.LayerCompute, false},
		{pc.LayerData, pc.LayerData, false},
		{pc.LayerNetwork, pc.LayerData, false},
		{pc.LayerData, pc.LayerCompute, false},
		{pc.LayerOther, pc.LayerNetwork, true},
		{pc.LayerCompute, pc.LayerOther, true},
		{pc.LayerNetwork, "", true},
	}
	for _, tc := range cases {
		if got := referenceAllowed(tc.from, tc.to); got != tc.ok {
			t.Errorf("referenceAllowed(%q, %q) = %v, want %v", tc.from, tc.to, got, tc.ok)
		}
	}
}

// 放行销毁的闸门：计划含销毁或替换时须原样输入栈名称；不含时不需要。
func TestCheckDestroyConfirm(t *testing.T) {
	cases := []struct {
		destroys           int32
		stackName, confirm string
		ok                 bool
	}{
		{0, "orders-prod", "", true},
		{0, "orders-prod", "wrong", true},
		{2, "orders-prod", "orders-prod", true},
		{2, "orders-prod", "", false},
		{2, "orders-prod", "orders", false},
		{2, "orders-prod", "orders-prod ", false},
	}
	for _, tc := range cases {
		err := checkDestroyConfirm(tc.destroys, tc.stackName, tc.confirm)
		if (err == nil) != tc.ok {
			t.Errorf("checkDestroyConfirm(%d, %q, %q) = %v, want ok=%v", tc.destroys, tc.stackName, tc.confirm, err, tc.ok)
		} else if err != nil && !kerrIs(err, ErrConfirmMismatch) {
			t.Errorf("want ErrConfirmMismatch, got %v", err)
		}
	}
}

// 模板登记的提醒：有状态资源按序号展开、删除保护写成关闭；其余写法不提醒。
func TestTemplateWarnings(t *testing.T) {
	in := TemplateVersionInput{Files: map[string]string{"main.tf": tagsVar + `
resource "x_db" "ordered" {
  count = 2
}
resource "x_db" "by_name" {
  for_each = toset(["a", "b"])
}
resource "x_db" "guarded" {
  deletion_protection = true
}
resource "x_db" "unguarded" {
  deletion_protection = false
}
resource "x_db" "inherited" {
  deletion_protection = var.protect
}
module "net" {
  source = "./modules/net"
}
`}}
	stateful := map[string]struct{}{"x_db": {}}
	got := TemplateWarnings(in, stateful, []string{"deletion_protection"})
	want := []TemplateWarning{
		{Code: WarnCountIndexedStateful, Address: "x_db.ordered"},
		{Code: WarnDeletionGuardOff, Address: "x_db.unguarded", Detail: "deletion_protection"},
	}
	if len(got) != len(want) {
		t.Fatalf("warnings = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("warnings[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
	if other := TemplateWarnings(in, map[string]struct{}{}, []string{"deletion_protection"}); len(other) != 0 {
		t.Errorf("types outside the stateful list are not warned: %+v", other)
	}

	// 子模块里的资源：地址不带模块前缀，注明所在文件。
	in.Files["modules/net/main.tf"] = "resource \"x_db\" \"inner\" {\n  count = var.n\n}\n"
	inner := TemplateWarnings(in, stateful, nil)
	// 按地址排序：x_db.inner 排在 x_db.ordered 前面。
	if len(inner) != 2 || inner[0] != (TemplateWarning{Code: WarnCountIndexedStateful, Address: "x_db.inner", File: "modules/net/main.tf"}) {
		t.Errorf("nested module warning = %+v, want x_db.inner in modules/net/main.tf", inner)
	}
}

// 依赖锁文件：可以放在根目录，钉住的 provider 须都在允许清单里；放到子目录、空的、带别的 provider 的拒绝。
func TestCheckTemplateVersionLockFile(t *testing.T) {
	const lock = "# This file is maintained automatically by \"tofu init\".\n\nprovider \"registry.opentofu.org/hashicorp/x\" {\n  versions = [\"1.2.3\"]\n}\n"
	cases := []struct {
		name string
		edit func(in *TemplateVersionInput)
		ok   bool
	}{
		{"ok: lock file pins an allowed provider", func(in *TemplateVersionInput) { in.Files[".terraform.lock.hcl"] = lock }, true},
		{"lock file pins a provider outside the list", func(in *TemplateVersionInput) {
			in.Files[".terraform.lock.hcl"] = lock + "provider \"registry.opentofu.org/hashicorp/y\" {\n  versions = [\"1.0.0\"]\n}\n"
		}, false},
		{"lock file in a subdirectory", func(in *TemplateVersionInput) { in.Files["modules/a/.terraform.lock.hcl"] = lock }, false},
		{"lock file pinning nothing", func(in *TemplateVersionInput) { in.Files[".terraform.lock.hcl"] = "# nothing here\n" }, false},
	}
	for _, tc := range cases {
		in := goodVersion()
		if tc.edit != nil {
			tc.edit(&in)
		}
		err := CheckTemplateVersion(in)
		if (err == nil) != tc.ok {
			t.Errorf("%s: CheckTemplateVersion() = %v, want ok=%v", tc.name, err, tc.ok)
		}
	}
}

// 数据范围的档位：看要查看档，改要开发档，生产环境的栈要发布档；没有归属项目的栈只看按钮权限。
func TestScope(t *testing.T) {
	sc := Scope{Levels: map[string]int32{"dev": LevelWrite, "prod": LevelWrite, "ops": LevelWriteProduction}}
	prod := &Stack{ProjectID: "prod", Production: true}
	if !sc.reads("dev") || sc.reads("other") || !sc.reads("") {
		t.Error("reads: visible projects and stacks without a project")
	}
	if sc.canWrite(prod) {
		t.Error("a develop level must not change a production stack")
	}
	if !(Scope{Levels: map[string]int32{"prod": LevelWriteProduction}}).canWrite(prod) {
		t.Error("a release level may change a production stack")
	}
	if !sc.canWrite(&Stack{ProjectID: "dev", Production: false}) {
		t.Error("a develop level may change a non-production stack")
	}
	if sc.canWrite(&Stack{ProjectID: "other"}) || sc.canCreate("other", false) {
		t.Error("a project without a level is not writable")
	}
	if !sc.canWrite(&Stack{}) || !sc.canCreate("", true) {
		t.Error("stacks without a project only depend on button permissions")
	}
	if vis := sc.visibility(); vis.Projects == nil || len(vis.Projects) != 3 {
		t.Errorf("visibility = %+v, want the three visible projects", vis)
	}
	if vis := (Scope{All: true}).visibility(); vis.Projects != nil {
		t.Errorf("an administrator is unrestricted: %+v", vis)
	}
	if err := requireWrite(sc, prod); !kerrIs(err, ErrForbidden) {
		t.Errorf("requireWrite on a production stack with a develop level = %v, want ErrForbidden", err)
	}
	if err := requireRead(sc, &Stack{ProjectID: "other"}); !kerrIs(err, ErrNotFound) {
		t.Errorf("requireRead on an invisible stack = %v, want ErrNotFound", err)
	}
}

// 引用方向只判定新增或改动过的引用：已登记的原样保留时不算新的。
func TestFreshReferences(t *testing.T) {
	registered := []Reference{{Variable: "subnet_id", SourceStackID: "net", Output: "subnet_id"}}
	refs := []Reference{
		{Variable: "subnet_id", SourceStackID: "net", Output: "subnet_id"},  // 原样保留
		{Variable: "vpc_id", SourceStackID: "net", Output: "vpc_id"},        // 新增
		{Variable: "subnet_id", SourceStackID: "net2", Output: "subnet_id"}, // 换了来源
		{Variable: "subnet_id", SourceStackID: "net", Output: "other"},      // 换了输出
	}
	got := freshReferences(registered, refs)
	want := refs[1:]
	if !slices.Equal(got, want) {
		t.Errorf("freshReferences() = %+v, want %+v", got, want)
	}
	if got := freshReferences(registered, registered); len(got) != 0 {
		t.Errorf("unchanged references are not fresh, got %+v", got)
	}
}
