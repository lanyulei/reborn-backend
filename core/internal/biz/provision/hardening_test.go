package biz

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/operator"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

func quietLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// 扫描器与 HCL 理解不一致的写法一律拒绝：每一条都是「把真实代码藏在扫描器眼里的注释 / 字符串 / heredoc 里」
// 或「让扫描器认不出块」的一种手法。
func TestHCLScan_Adversarial(t *testing.T) {
	rejected := map[string]string{
		// 已知绕过一：块标签用转义写（HCL 解码后就是 external，扫描器比较的是原文）。
		"escaped label":       "data \"\\u0065xternal\" \"x\" {\n  program = [\"sh\"]\n}\n",
		"escaped label short": "data \"ext\\x65rnal\" \"x\" {}\n",
		"template in label":   "data \"${\"external\"}\" \"x\" {}\n",
		"directive in label":  "data \"%{ if true }external%{ endif }\" \"x\" {}\n",
		// 已知绕过二：<< 后面跟非 ASCII 标识符——HCL 当它是 heredoc，旧扫描器当它是普通符号。
		"non-ascii heredoc marker": "locals {\n  a = <<É\n/*\nÉ\n}\nresource \"x\" \"y\" {\n  provisioner \"local-exec\" {}\n}\nlocals {\n  b = <<É\n*/\nÉ\n}\n",
		"shift is not an operator": "locals {\n  a = 1 << 2\n}\n",
		"heredoc marker then text": "locals {\n  a = <<EOT trailing\nx\nEOT\n}\n",
		// 标识符、属性名里的非 ASCII。
		"non-ascii identifier":  "locals {\n  名字 = 1\n}\n",
		"non-ascii block type":  "ｐrovisioner \"local-exec\" {}\n",
		"byte order mark":       "\xef\xbb\xbflocals {}\n",
		"invalid utf-8":         "locals {\n  a = \"\xff\"\n}\n",
		"control character":     "locals {\n  a = 1\x0b\n}\n",
		"delete character":      "locals {\n  a = \"\x7f\"\n}\n",
		"lone carriage return":  "locals {\r  a = 1\n}\n",
		"unknown string escape": "locals {\n  a = \"\\q\"\n}\n",
		"escaped line break":    "locals {\n  a = \"x\\\n\"\n}\n",
		"ambiguous escape":      "locals {\n  a = \"$$${var.x}\"\n}\n",
		// heredoc 结束标记：两边可能在不同的行结束 heredoc。
		"indented end of plain heredoc": "locals {\n  a = <<EOT\n  EOT\n}\nprovisioner \"x\" {}\nlocals {\n  b = 1\nEOT\n}\n",
		"trailing space after marker":   "locals {\n  a = <<-EOT\n  EOT \n}\n",
		"marker at end of file":         "locals {\n  a = <<EOT\nx\nEOT",
		// heredoc 正文里跨行的插值：HCL 不把其中的 EOT 当结束标记。
		"multi-line interpolation in heredoc": "terraform {\n  x = <<EOT\n${\nEOT\n}\nfoo {\nEOT\n  backend \"s3\" {}\n}\n",
		"ambiguous escape in heredoc":         "locals {\n  a = <<EOT\n$$${x}\nEOT\n}\n",
		// 插值里的注释 / 换行 / heredoc：HCL 按表达式解析，扫描器只做括号配对。
		"comment hiding a quote in interpolation": "locals {\n  a = \"${ /* \" */ 1 }\"\n}\n",
		"line comment in interpolation":           "locals {\n  a = \"${ 1 # }\"\n}\n",
		"line break in interpolation":             "locals {\n  a = \"${\n1}\"\n}\n",
		"heredoc in interpolation":                "locals {\n  a = \"${<<EOT\nx\nEOT\n}\"\n}\n",
		"non-ascii in interpolation":              "locals {\n  a = \"${变量}\"\n}\n",
		"deeply nested templates":                 "locals {\n  a = " + strings.Repeat("\"${", 40) + "1" + strings.Repeat("}\"", 40) + "\n}\n",
		// 跨行的块注释夹在一行记号中间：它算不算换行两边可能不一致。
		"block comment splitting a header": "provisioner /*\n*/ \"local-exec\" {}\n",
		"block comment after an attribute": "locals {\n  a = 1 /*\n*/ b = 2\n}\n",
	}
	for name, src := range rejected {
		t.Run(name, func(t *testing.T) {
			if blocks, err := hclBlocks(src); err == nil {
				t.Fatalf("hclBlocks() accepted the source, blocks = %+v", blocks)
			}
			// 经完整的登记检查同样被拒绝，原因里带着文件名。
			in := goodVersion()
			in.Files["evil.tf"] = src
			err := CheckTemplateVersion(in)
			if !kerrIs(err, ErrTemplateRejected) || !strings.Contains(kerrReason(err), "evil.tf") {
				t.Fatalf("CheckTemplateVersion() = %v, want ErrTemplateRejected naming the file", err)
			}
		})
	}
	accepted := map[string]string{
		"non-ascii in strings and comments": "# 注释\n// 注释\n/* 块\n   注释 */\nlocals {\n  a = \"中文 ${var.x} 中文\" /* 行内 */\n}\n",
		"crlf line endings":                 "locals {\r\n  a = <<EOT\r\nx\r\nEOT\r\n}\r\n",
		"plain heredoc":                     "locals {\n  a = <<EOT\n  indented EOT text\n中文 ${var.x} %{ if true }y%{ endif } $${literal}\nEOT\n}\n",
		"indented heredoc":                  "locals {\n  a = <<-EOT\n    x\n\t  EOT\n}\n",
		"escapes and literal dollars":       "locals {\n  a = \"\\n\\t\\\"\\\\\\u00e9 $${x} %%{y} 100% $5\"\n}\n",
		"nested template string":            "locals {\n  a = \"${join(\"-\", [\"a\", \"${var.b}\"])}\"\n}\n",
		"unquoted labels":                   "resource x_vm a {\n  name = 1\n}\n",
	}
	for name, src := range accepted {
		t.Run("ok: "+name, func(t *testing.T) {
			if _, err := hclBlocks(src); err != nil {
				t.Fatalf("hclBlocks() = %v, want it accepted", err)
			}
		})
	}
	// 结束标记判定正确时，heredoc 之后的块照常被看到。
	blocks, err := hclBlocks("locals {\n  a = <<-EOT\n    EOT text\n    EOT\n}\nresource \"x\" \"y\" {\n  provisioner \"local-exec\" {}\n}\n")
	if err != nil || !slices.ContainsFunc(blocks, func(b hclBlock) bool { return b.Type == "provisioner" }) {
		t.Fatalf("blocks after a heredoc = %+v, %v", blocks, err)
	}
}

// 覆盖文件与 JSON 语法的配置在任何目录下都不接受。
func TestCheckTemplateVersion_OverrideAndJSONFiles(t *testing.T) {
	for _, p := range []string{
		"override.tf", "a_override.tf", "modules/net/override.tf", "modules/net/x_override.tf",
		"main.tf.json", "override.tf.json", "modules/net/a_override.tf.json", "main.tofu", "override.tofu",
	} {
		in := goodVersion()
		in.Files[p] = "locals {}\n"
		if err := CheckTemplateVersion(in); !kerrIs(err, ErrTemplateRejected) {
			t.Errorf("CheckTemplateVersion(with %s) = %v, want ErrTemplateRejected", p, err)
		}
	}
}

func TestProviderSources(t *testing.T) {
	cfg, err := NewConfig(Config{ProviderSources: []string{
		" Registry.OpenTofu.org/hashicorp/ ", "aliyun/alicloud", "registry.example.com", "hashicorp",
	}})
	if err != nil {
		t.Fatalf("NewConfig() = %v", err)
	}
	want := []string{"registry.opentofu.org/hashicorp", "registry.opentofu.org/aliyun/alicloud", "registry.example.com"}
	if !slices.Equal(cfg.ProviderSources, want) {
		t.Fatalf("normalized sources = %v, want %v (lower-cased, default host added, duplicates dropped)", cfg.ProviderSources, want)
	}
	// 环境变量只能给一个字符串：一项里可以用逗号分隔；空项（没设置变量时配置里就是一个空串）跳过，等于不配置。
	split, err := NewConfig(Config{ProviderSources: []string{"", "hashicorp, aliyun/alicloud,,", " "}})
	if err != nil {
		t.Fatalf("NewConfig(comma separated) = %v", err)
	}
	if got := []string{"registry.opentofu.org/hashicorp", "registry.opentofu.org/aliyun/alicloud"}; !slices.Equal(split.ProviderSources, got) {
		t.Fatalf("comma separated sources = %v, want %v", split.ProviderSources, got)
	}
	if none, err := NewConfig(Config{ProviderSources: []string{""}}); err != nil || len(none.ProviderSources) != 0 {
		t.Fatalf("NewConfig(empty entry) = %v, %v; want no restriction", none.ProviderSources, err)
	}
	for _, bad := range []string{"a/b/c/d", "registry.opentofu.org/Has_h/x", "host..x/a", "https://registry.opentofu.org/a", "a b"} {
		if _, err := NewConfig(Config{ProviderSources: []string{bad}}); err == nil {
			t.Errorf("NewConfig(provider_sources %q) = nil error", bad)
		}
	}
	k := &Kernel{Deps: Deps{Config: cfg}}
	ok := []string{
		"registry.opentofu.org/hashicorp/aws", "registry.opentofu.org/aliyun/alicloud", "registry.example.com/any/thing",
	}
	if err := k.checkProviderSources(ok); err != nil {
		t.Fatalf("checkProviderSources(%v) = %v", ok, err)
	}
	for _, p := range []string{
		"registry.opentofu.org/hashicorpx/aws",       // 前缀只在 / 边界上结束
		"registry.opentofu.org/aliyun/alicloud2",     // 同上
		"registry.opentofu.org/aliyun/other",         // 只放行了这一个 provider
		"registry.terraform.io/hashicorp/aws",        // 别的主机
		"registry.example.com.evil.io/hashicorp/aws", // 主机名不做前缀匹配
	} {
		err := k.checkProviderSources([]string{"registry.opentofu.org/hashicorp/aws", p})
		if !kerrIs(err, ErrTemplateRejected) || !strings.Contains(kerrReason(err), p) {
			t.Errorf("checkProviderSources(%s) = %v, want ErrTemplateRejected naming it", p, err)
		}
	}
	// 不配置 = 不限制。
	if err := (&Kernel{}).checkProviderSources([]string{"evil.example/x/y"}); err != nil {
		t.Fatalf("checkProviderSources with an empty list = %v, want nil", err)
	}
	// 核对循环把它当成拒绝而不是故障。
	if !isRefusal(k.checkProviderSources([]string{"evil.example/x/y"})) {
		t.Fatal("a provider outside the platform list must count as a refusal in the check loop")
	}
}

func TestPhase3Enabled(t *testing.T) {
	if (&Kernel{}).phase3Enabled() {
		t.Fatal("phase 3 must be off by default")
	}
	cfg, err := NewConfig(Config{Phase3Enabled: true})
	if err != nil || !(&Kernel{Deps: Deps{Config: cfg}}).phase3Enabled() {
		t.Fatalf("phase3Enabled with the switch on = false (%v)", err)
	}
}

func TestCheckVariables_RulesAndVisibility(t *testing.T) {
	lo, hi := 1.0, 10.0
	defs := []pc.Variable{
		{Name: "kind", Type: pc.VarString},
		{Name: "size", Type: pc.VarString, Required: true, Rule: &pc.VarRule{MinLen: 2, MaxLen: 8, Pattern: `^[a-z0-9.]+$`}},
		{Name: "count", Type: pc.VarNumber, Rule: &pc.VarRule{Min: &lo, Max: &hi}},
		{Name: "zones", Type: pc.VarList, Rule: &pc.VarRule{MinItems: 1, MaxItems: 2}},
		{Name: "disk", Type: pc.VarString, Required: true, ShowIf: &pc.VarCondition{Variable: "kind", Values: []json.RawMessage{json.RawMessage(`"big"`)}}},
		{Name: "iops", Type: pc.VarNumber, Required: true, ShowIf: &pc.VarCondition{Variable: "disk", Values: []json.RawMessage{json.RawMessage(`"ssd"`)}}},
	}
	raw := func(kv ...string) map[string]json.RawMessage {
		out := map[string]json.RawMessage{}
		for i := 0; i+1 < len(kv); i += 2 {
			out[kv[i]] = json.RawMessage(kv[i+1])
		}
		return out
	}
	cases := []struct {
		name   string
		values map[string]json.RawMessage
		ok     bool
	}{
		{"ok: hidden required variables are not required", raw("size", `"s1.large"`), true},
		{"ok: rules satisfied", raw("size", `"s1"`, "count", `10`, "zones", `["a","b"]`), true},
		{"string too short", raw("size", `"s"`), false},
		{"string too long", raw("size", `"s12345678"`), false},
		{"string not matching the pattern", raw("size", `"S1 large"`), false},
		{"number above the range", raw("size", `"s1"`, "count", `11`), false},
		{"number below the range", raw("size", `"s1"`, "count", `0.5`), false},
		{"number beyond float64 must not slip past the range", raw("size", `"s1"`, "count", `1e999`), false},
		{"too many items", raw("size", `"s1"`, "zones", `["a","b","c"]`), false},
		{"too few items", raw("size", `"s1"`, "zones", `[]`), false},
		{"shown variable becomes required", raw("size", `"s1"`, "kind", `"big"`), false},
		{"ok: shown variable supplied, its dependant stays hidden", raw("size", `"s1"`, "kind", `"big"`, "disk", `"hdd"`), true},
		{"chained condition: dependant shown and missing", raw("size", `"s1"`, "kind", `"big"`, "disk", `"ssd"`), false},
		{"ok: chained condition satisfied", raw("size", `"s1"`, "kind", `"big"`, "disk", `"ssd"`, "iops", `3000`), true},
		{"ok: a value for a hidden variable is kept", raw("size", `"s1"`, "kind", `"small"`, "disk", `"ssd"`), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res, err := checkVariables(varsInput{Defs: defs, Values: tc.values})
			if tc.ok != (err == nil) {
				t.Fatalf("checkVariables() error = %v, want ok = %v", err, tc.ok)
			}
			if err != nil && !kerrIs(err, ErrVariablesInvalid) {
				t.Fatalf("checkVariables() = %v, want ErrVariablesInvalid", err)
			}
			if err == nil && len(res.Values) != len(tc.values) {
				t.Fatalf("values kept = %v, want all of %v", res.Values, tc.values)
			}
		})
	}
}

// 采纳写回的值不经过表单：不合取值规则的不写回，并说明原因。
func TestAdoptPlan_Rule(t *testing.T) {
	defs := &adoptDefs{
		defs:    map[string]*pc.Variable{"size": {Name: "size", Type: pc.VarString, Rule: &pc.VarRule{Pattern: `^s[0-9]$`}}},
		refVars: map[string]struct{}{},
	}
	change := func(after string) *pc.ResourceChange {
		return &pc.ResourceChange{
			Address: "x_vm.a", Action: pc.ActionUpdate, ConfigKnown: true,
			Config: map[string]string{"size": "size"}, After: json.RawMessage(`{"size":` + after + `}`),
		}
	}
	if values, blocker := adoptPlan(change(`"s2"`), []string{"size"}, defs); blocker != "" || string(values["size"]) != `"s2"` {
		t.Fatalf("adoptPlan(value within the rule) = %v, %q", values, blocker)
	}
	values, blocker := adoptPlan(change(`"huge"`), []string{"size"}, defs)
	if values != nil || !strings.Contains(blocker, "取值规则") {
		t.Fatalf("adoptPlan(value outside the rule) = %v, %q; want nothing written back and the reason", values, blocker)
	}
}

func TestAdoptFresh(t *testing.T) {
	k := &Kernel{Deps: Deps{Config: DefaultConfig()}}
	at := func(d time.Duration) *time.Time { v := time.Now().Add(-d); return &v }
	if err := k.adoptFresh(&Stack{LastCheckTime: at(10 * time.Minute)}); err != nil {
		t.Fatalf("adoptFresh(checked 10m ago) = %v", err)
	}
	for name, s := range map[string]*Stack{"never checked": {}, "checked two hours ago": {LastCheckTime: at(2 * time.Hour)}} {
		if err := k.adoptFresh(s); !kerrIs(err, ErrDriftState) {
			t.Errorf("adoptFresh(%s) = %v, want ErrDriftState", name, err)
		}
	}
	// 核对周期配得比一小时长时按周期算。
	k.Config.CheckInterval = 6 * time.Hour
	if err := k.adoptFresh(&Stack{LastCheckTime: at(2 * time.Hour)}); err != nil {
		t.Fatalf("adoptFresh(checked 2h ago, interval 6h) = %v", err)
	}
}

// ---------------------------------------------------------------------------
// 登记兜底：脏标记不丢更新、空账号不建采集源
// ---------------------------------------------------------------------------

type fakeTx struct{}

func (fakeTx) Exec(context.Context, string, ...any) (int64, error) { return 0, nil }
func (fakeTx) QueryRow(context.Context, string, ...any) txrun.Row  { return nil }

type fakeTxs struct{}

func (fakeTxs) WithinTx(_ context.Context, fn func(tx txrun.Tx) error) error { return fn(fakeTx{}) }

// fakeInventories 只实现登记兜底用到的几个方法；dirty 是账号上的脏标记（nil = 没有）。
type fakeInventories struct {
	AccountInventoryRepo
	resources []AccountResource
	dirty     *time.Time
	source    string
	// onRead 在读资源清单时触发一次（模拟「清单读完之后又有一次执行落账」）。
	onRead func()
}

func (f *fakeInventories) MarkDirty(context.Context, txrun.Tx, string) error {
	now := time.Now()
	if f.dirty != nil && !now.After(*f.dirty) {
		now = f.dirty.Add(time.Microsecond)
	}
	f.dirty = &now
	return nil
}

func (f *fakeInventories) Resources(_ context.Context, _ string, _ []string, afterStack, _ string, _ int) ([]AccountResource, error) {
	if f.onRead != nil {
		f.onRead()
		f.onRead = nil
	}
	if afterStack != "" {
		return nil, nil
	}
	return f.resources, nil
}

func (f *fakeInventories) InventoryDone(_ context.Context, _ txrun.Tx, _, sourceID string, claimed time.Time) (bool, error) {
	if sourceID != "" {
		f.source = sourceID
	}
	if f.dirty != nil && f.dirty.Equal(claimed) {
		f.dirty = nil
	}
	return f.dirty == nil, nil
}

type fakeManaged struct {
	ensured int
	pushes  []int
	full    []bool
	// sources / authoritative 每次写入的采集源与权威范围（与 pushes 一一对应）。
	sources       []string
	authoritative [][]string
	pushErr       error
}

func (f *fakeManaged) EnsureSource(context.Context, string, []string) (string, error) {
	f.ensured++
	return "src-1", nil
}

func (f *fakeManaged) Push(_ context.Context, sourceID string, resources []InventoryResource, full bool, authoritative []string) error {
	f.pushes, f.full = append(f.pushes, len(resources)), append(f.full, full)
	f.sources, f.authoritative = append(f.sources, sourceID), append(f.authoritative, authoritative)
	return f.pushErr
}

type fakeInventory struct{ exists bool }

func (f fakeInventory) SourceExists(context.Context, string) (bool, error) { return f.exists, nil }
func (fakeInventory) RequestSync(context.Context, string) error            { return nil }

func TestInventoryPushOne(t *testing.T) {
	ctx := context.Background()
	claimed := time.Now().Add(-time.Minute)
	vm := AccountResource{StackID: "s1", StackName: "web", Address: "alicloud_instance.a", Type: "alicloud_instance", ExternalID: "i-1"}
	newUC := func(inv *fakeInventories, m *fakeManaged) *InventoryUsecase {
		return NewInventoryUsecase(&Kernel{Deps: Deps{Inventories: inv, Managed: m, Inventory: fakeInventory{exists: true}, Log: quietLog()}})
	}

	t.Run("pushed and cleared", func(t *testing.T) {
		inv, m := &fakeInventories{resources: []AccountResource{vm}, dirty: &claimed}, &fakeManaged{}
		if err := newUC(inv, m).pushOne(ctx, fakeTx{}, &DirtyAccount{Account: &Account{ID: "a1", Name: "acct"}, DirtyTime: claimed}); err != nil {
			t.Fatal(err)
		}
		if inv.dirty != nil || inv.source != "src-1" || m.ensured != 1 || !slices.Equal(m.pushes, []int{1}) || !m.full[0] {
			t.Fatalf("dirty = %v, source = %q, ensured = %d, pushes = %v", inv.dirty, inv.source, m.ensured, m.pushes)
		}
		// 全量总是带权威范围：登记兜底认识的全部模型。
		if !slices.Equal(m.authoritative[0], inventoryModelList()) {
			t.Fatalf("authoritative = %v, want every inventory model", m.authoritative[0])
		}
	})

	// 实例 A 读完清单之后、清标记之前，实例 B 落账了一次执行并再次标脏：标记必须留着，下一轮再写。
	t.Run("marked dirty again while pushing", func(t *testing.T) {
		inv, m := &fakeInventories{resources: []AccountResource{vm}, dirty: &claimed}, &fakeManaged{}
		inv.onRead = func() { _ = inv.MarkDirty(ctx, fakeTx{}, "a1") }
		if err := newUC(inv, m).pushOne(ctx, fakeTx{}, &DirtyAccount{Account: &Account{ID: "a1", Name: "acct"}, DirtyTime: claimed}); err != nil {
			t.Fatal(err)
		}
		if inv.dirty == nil || inv.dirty.Equal(claimed) {
			t.Fatalf("dirty mark = %v, want the newer mark kept so the account is pushed again", inv.dirty)
		}
		if inv.source != "src-1" {
			t.Fatalf("the source must still be recorded, got %q", inv.source)
		}
	})

	// 账号下没有可登记的资源、也从未建过采集源：不为此建采集源，不写空快照，标记照常清掉。
	t.Run("empty account without a source", func(t *testing.T) {
		inv, m := &fakeInventories{dirty: &claimed}, &fakeManaged{}
		if err := newUC(inv, m).pushOne(ctx, fakeTx{}, &DirtyAccount{Account: &Account{ID: "a1", Name: "acct"}, DirtyTime: claimed}); err != nil {
			t.Fatal(err)
		}
		if m.ensured != 0 || len(m.pushes) != 0 || inv.source != "" || inv.dirty != nil {
			t.Fatalf("ensured = %d, pushes = %v, source = %q, dirty = %v", m.ensured, m.pushes, inv.source, inv.dirty)
		}
	})

	// 资源清空之后（整栈销毁）：往已有的兜底采集源写一份空的权威全量快照，此前登记的资源由此走消失流程。
	t.Run("emptied account with a source", func(t *testing.T) {
		inv, m := &fakeInventories{dirty: &claimed}, &fakeManaged{}
		a := &DirtyAccount{Account: &Account{ID: "a1", Name: "acct", ManagedSourceID: "src-0"}, DirtyTime: claimed}
		if err := newUC(inv, m).pushOne(ctx, fakeTx{}, a); err != nil {
			t.Fatal(err)
		}
		if m.ensured != 0 || !slices.Equal(m.pushes, []int{0}) || !m.full[0] || m.sources[0] != "src-0" ||
			!slices.Equal(m.authoritative[0], inventoryModelList()) {
			t.Fatalf("ensured = %d, pushes = %v, full = %v, sources = %v, authoritative = %v", m.ensured, m.pushes, m.full, m.sources, m.authoritative)
		}
		if inv.source != "src-0" || inv.dirty != nil {
			t.Fatalf("source = %q, dirty = %v", inv.source, inv.dirty)
		}
	})

	// 兜底采集源被人删了、账号下又没有资源：不重建，不写。
	t.Run("emptied account whose source was deleted", func(t *testing.T) {
		inv, m := &fakeInventories{dirty: &claimed}, &fakeManaged{}
		uc := NewInventoryUsecase(&Kernel{Deps: Deps{Inventories: inv, Managed: m, Inventory: fakeInventory{exists: false}, Log: quietLog()}})
		a := &DirtyAccount{Account: &Account{ID: "a1", Name: "acct", ManagedSourceID: "src-0"}, DirtyTime: claimed}
		if err := uc.pushOne(ctx, fakeTx{}, a); err != nil {
			t.Fatal(err)
		}
		if m.ensured != 0 || len(m.pushes) != 0 || inv.dirty != nil {
			t.Fatalf("ensured = %d, pushes = %v, dirty = %v", m.ensured, m.pushes, inv.dirty)
		}
	})

	// 空的权威快照写不进去（库还没升级到带权威范围列的版本等）：返回错误，脏标记留着下一轮再写。
	t.Run("emptied account push failure keeps the mark", func(t *testing.T) {
		inv, m := &fakeInventories{dirty: &claimed}, &fakeManaged{pushErr: errors.New("boom")}
		a := &DirtyAccount{Account: &Account{ID: "a1", Name: "acct", ManagedSourceID: "src-0"}, DirtyTime: claimed}
		if err := newUC(inv, m).pushOne(ctx, fakeTx{}, a); err == nil || inv.dirty == nil {
			t.Fatalf("err = %v, dirty = %v, want the push error surfaced and the mark kept", err, inv.dirty)
		}
	})

	// 资源多到装不进一份全量：改为增量分批写，增量不带权威范围（增量不做消失判定）。
	t.Run("oversized account is pushed as merges without an authoritative scope", func(t *testing.T) {
		many := make([]AccountResource, inventoryFullMax+1)
		for i := range many {
			many[i] = AccountResource{StackID: "s1", Address: "alicloud_instance.a[" + strconv.Itoa(i) + "]", Type: "alicloud_instance", ExternalID: "i-" + strconv.Itoa(i)}
		}
		inv, m := &fakeInventories{resources: many, dirty: &claimed}, &fakeManaged{}
		if err := newUC(inv, m).pushOne(ctx, fakeTx{}, &DirtyAccount{Account: &Account{ID: "a1", Name: "acct"}, DirtyTime: claimed}); err != nil {
			t.Fatal(err)
		}
		total := 0
		for i, n := range m.pushes {
			total += n
			if m.full[i] || m.authoritative[i] != nil || n == 0 || n > inventoryMergeBatch {
				t.Fatalf("push %d: n = %d, full = %v, authoritative = %v", i, n, m.full[i], m.authoritative[i])
			}
		}
		if total != len(many) || m.ensured != 1 {
			t.Fatalf("pushed %d of %d, ensured = %d", total, len(many), m.ensured)
		}
	})
}

// ---------------------------------------------------------------------------
// 受管判定、关闭类申请、审计窗口被越过
// ---------------------------------------------------------------------------

type fakeStacks struct {
	StackRepo
	ownerCalls int
	requested  []string
}

func (f *fakeStacks) OwnerOf(context.Context, string, string) (string, string, error) {
	f.ownerCalls++
	return "stack-1", "x_vm.a", nil
}

func (f *fakeStacks) RequestCheck(_ context.Context, _ txrun.Tx, id, cause string) error {
	f.requested = append(f.requested, id+":"+cause)
	return nil
}

// 说不出采集源的登记不算受管：只凭标识相同不足以认定是同一个资源。
func TestManagedFind_NeedsSource(t *testing.T) {
	stacks := &fakeStacks{}
	uc := NewManagedUsecase(stacks, nil)
	for _, source := range []string{"", "not-a-uuid"} {
		got, err := uc.Find(context.Background(), "", "i-1", source)
		if got != nil || err != nil || stacks.ownerCalls != 0 {
			t.Fatalf("Find(source %q) = %v, %v (owner lookups %d); want not managed without a lookup", source, got, err, stacks.ownerCalls)
		}
	}
	got, err := uc.Find(context.Background(), "", "i-1", "0190a3c2-7b1e-7000-8000-000000000001")
	if got == nil || err != nil {
		t.Fatalf("Find(with a source) = %v, %v", got, err)
	}
}

func TestInventoryTypes(t *testing.T) {
	types := InventoryTypes()
	if !slices.IsSorted(types) || !slices.Contains(types, "alicloud_instance") || slices.Contains(types, "alicloud_oss_bucket") {
		t.Fatalf("InventoryTypes() = %v", types)
	}
	types[0] = "changed"
	if InventoryTypes()[0] == "changed" {
		t.Fatal("InventoryTypes() must return a fresh slice")
	}
}

type fakeDrifts struct {
	DriftRepo
	open map[string]bool
}

func (f *fakeDrifts) Close(_ context.Context, _ txrun.Tx, _ string, sel DriftSelect, _ DriftClose) (int64, error) {
	var n int64
	for _, id := range sel.IDs {
		if f.open[id] {
			f.open[id] = false
			n++
		}
	}
	return n, nil
}

// 关闭类申请：只关仍待处理的；一条都不剩时不报错、也不必再请求核对。
func TestCloseItems_SkipsHandled(t *testing.T) {
	stacks := &fakeStacks{}
	drifts := &fakeDrifts{open: map[string]bool{"d1": true, "d2": false, "d3": true}}
	uc := &DriftUsecase{k: &Kernel{Deps: Deps{Drifts: drifts, Stacks: stacks}}}
	r := &Resolution{ID: "r1", DriftIDs: []string{"d1", "d2", "d3"}}
	n, err := uc.closeItems(context.Background(), fakeTx{}, &Stack{ID: "s1"}, r)
	if err != nil || n != 2 || !slices.Equal(stacks.requested, []string{"s1:" + checkCauseDrift}) {
		t.Fatalf("closeItems() = %d, %v, requested %v; want the two open items closed and one check requested", n, err, stacks.requested)
	}
	n, err = uc.closeItems(context.Background(), fakeTx{}, &Stack{ID: "s1"}, r)
	if err != nil || n != 0 || len(stacks.requested) != 1 {
		t.Fatalf("closeItems(all handled) = %d, %v, requested %v; want nothing closed and no further check", n, err, stacks.requested)
	}
}

type fakeAuditEvents struct {
	AuditEventRepo
	skipped []string
}

func (f *fakeAuditEvents) SkippedStacks(context.Context, int) ([]string, error) {
	return f.skipped, nil
}

func TestRequestSkippedChecks(t *testing.T) {
	stacks := &fakeStacks{}
	uc := NewAuditUsecase(&Kernel{Deps: Deps{
		AuditEvents: &fakeAuditEvents{skipped: []string{"s1", "s2"}}, Stacks: stacks, Txs: fakeTxs{}, Log: quietLog(),
	}})
	uc.requestSkippedChecks(context.Background())
	want := []string{"s1:" + checkCauseAudit, "s2:" + checkCauseAudit}
	if !slices.Equal(stacks.requested, want) {
		t.Fatalf("requested = %v, want %v", stacks.requested, want)
	}
}

// ---------------------------------------------------------------------------
// 限定了可申请角色的模板：内容只对可申请的人与模板管理者可见
// ---------------------------------------------------------------------------

type fakeTemplates struct {
	TemplateRepo
	items []*Template
}

func (f *fakeTemplates) List(context.Context, TemplateFilter) ([]*Template, int64, error) {
	return slices.Clone(f.items), int64(len(f.items)), nil
}

func (f *fakeTemplates) Get(_ context.Context, id string) (*Template, error) {
	for _, t := range f.items {
		if t.ID == id {
			return t, nil
		}
	}
	return nil, ErrNotFound
}

type fakeVersions struct {
	TemplateVersionRepo
	items map[string]*TemplateVersion
}

func (f *fakeVersions) Get(_ context.Context, id string) (*TemplateVersion, error) {
	if v, ok := f.items[id]; ok {
		return v, nil
	}
	return nil, ErrNotFound
}

func (f *fakeVersions) List(context.Context, string, int64, int64) ([]*TemplateVersion, int64, error) {
	return nil, 0, nil
}

type fakeRoles map[string][]string

func (f fakeRoles) EnabledRoleIDs(_ context.Context, userID string) (bool, []string, error) {
	return userID == "root", f[userID], nil
}

func TestTemplateVisibility(t *testing.T) {
	open := &Template{ID: "t-open", Name: "open"}
	restricted := &Template{ID: "t-dba", Name: "dba only", ApplyRoles: []string{"role-dba"}}
	k := &Kernel{Deps: Deps{
		Templates: &fakeTemplates{items: []*Template{open, restricted}},
		Versions: &fakeVersions{items: map[string]*TemplateVersion{
			"v-open": {ID: "v-open", TemplateID: "t-open"}, "v-dba": {ID: "v-dba", TemplateID: "t-dba", Files: map[string]string{"main.tf": "secret"}},
		}},
		UserRoles: fakeRoles{"dba": {"role-dba"}, "dev": {"role-dev"}},
	}}
	uc := NewTemplateUsecase(k)
	uc.SetManageGate(func(_ context.Context, userID string) (bool, error) { return userID == "maintainer", nil })
	ctx := context.Background()

	for user, sees := range map[string]bool{"dba": true, "root": true, "maintainer": true, "dev": false, "": false} {
		_, err := uc.Get(ctx, user, "t-dba")
		if sees != (err == nil) || (err != nil && !kerrIs(err, ErrNotFound)) {
			t.Errorf("Get(restricted) as %q = %v, want visible = %v", user, err, sees)
		}
		_, _, err = uc.GetVersion(ctx, user, "v-dba")
		if sees != (err == nil) || (err != nil && !kerrIs(err, ErrNotFound)) {
			t.Errorf("GetVersion(restricted) as %q = %v, want visible = %v", user, err, sees)
		}
		_, _, err = uc.ListVersions(ctx, user, "t-dba", 1, 20)
		if sees != (err == nil) {
			t.Errorf("ListVersions(restricted) as %q = %v, want visible = %v", user, err, sees)
		}
		// 没有限定角色的模板谁都看得到。
		if _, err := uc.Get(ctx, user, "t-open"); err != nil {
			t.Errorf("Get(open) as %q = %v", user, err)
		}
		if _, _, err := uc.GetVersion(ctx, user, "v-open"); err != nil {
			t.Errorf("GetVersion(open) as %q = %v", user, err)
		}
		items, total, err := uc.List(operator.WithID(ctx, user), TemplateFilter{Page: 1, PageSize: 20})
		wantN := 1
		if sees {
			wantN = 2
		}
		if err != nil || len(items) != wantN || total != int64(wantN) {
			t.Errorf("List as %q = %d items, total %d, %v; want %d", user, len(items), total, err, wantN)
		}
	}
	// 没有注入管理权限判定时，只有超管与可申请的人看得到。
	bare := NewTemplateUsecase(k)
	if _, err := bare.Get(ctx, "maintainer", "t-dba"); !kerrIs(err, ErrNotFound) {
		t.Fatalf("Get(restricted) without a manage gate = %v, want ErrNotFound", err)
	}
	if _, err := bare.Get(ctx, "root", "t-dba"); err != nil {
		t.Fatalf("Get(restricted) as the super admin = %v", err)
	}
}

// 之前保存过、此刻被联动隐藏的敏感变量不要求重填；仍显示的那个照旧必须一并重给。
func TestCheckVariables_HiddenSecretNotRequiredAgain(t *testing.T) {
	defs := []pc.Variable{
		{Name: "auth", Type: pc.VarString},
		{Name: "token", Type: pc.VarString, Sensitive: true},
		{Name: "password", Type: pc.VarString, Sensitive: true, ShowIf: &pc.VarCondition{Variable: "auth", Values: []json.RawMessage{json.RawMessage(`"password"`)}}},
	}
	prev := &Revision{SecretNames: []string{"password", "token"}}
	in := varsInput{
		Defs: defs, Prev: prev,
		Values:  map[string]json.RawMessage{"auth": json.RawMessage(`"token"`)},
		Secrets: map[string]json.RawMessage{"token": json.RawMessage(`"t"`)},
	}
	got, err := checkVariables(in)
	if err != nil {
		t.Fatalf("checkVariables(hidden secret omitted) = %v", err)
	}
	if want := []string{"token"}; !slices.Equal(got.SecretNames, want) {
		t.Fatalf("secret names = %v, want %v (the hidden one is dropped with the replaced set)", got.SecretNames, want)
	}
	in.Values = map[string]json.RawMessage{"auth": json.RawMessage(`"password"`)}
	if _, err := checkVariables(in); err == nil {
		t.Fatal("checkVariables(visible secret omitted) = nil error, want it to be required again")
	}
}
