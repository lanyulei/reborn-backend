package biz_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"regexp"
	"slices"
	"strings"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/plugin"
	"github.com/lanyulei/reborn/backend/core/internal/testfake"
	"github.com/lanyulei/reborn/backend/kit/plugin"
	"github.com/lanyulei/reborn/backend/kit/pluginhost"

	"github.com/go-kratos/kratos/v3/errors"
)

// uuidV7Pattern 校验 UUIDv7：版本位为 7、variant 位为 10xx。
var uuidV7Pattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

// testSHA256 是合法的小写十六进制摘要（显式指定摘要的用例用）。
var testSHA256 = strings.Repeat("ab", 32)

// digestOf 由名字派生一个合法的小写十六进制摘要：同一摘要只能登记在一个插件包下，
// 各测试包因此各用各的。
func digestOf(name string) string {
	sum := sha256.Sum256([]byte(name))
	return hex.EncodeToString(sum[:])
}

// missingBundleID 是不存在的合法 UUID。
const missingBundleID = "018f3e1a-ffff-7000-8000-000000000001"

// usageCheckerStub 是引用检查器桩：reserved 为内置实现占用的名字，used 为仍被引用的名字。
type usageCheckerStub struct {
	group    string
	reserved []string
	used     []string
	asked    [][]string // 每次 InUse 收到的名字
}

func (c *usageCheckerStub) Group() string { return c.group }

func (c *usageCheckerStub) Reserved(name string) bool { return slices.Contains(c.reserved, name) }

func (c *usageCheckerStub) InUse(_ context.Context, names []string) ([]string, error) {
	c.asked = append(c.asked, slices.Clone(names))
	var out []string
	for _, name := range names {
		if slices.Contains(c.used, name) {
			out = append(out, name)
		}
	}
	return out, nil
}

// newBundleUC 组装插件包用例（内存仓储 + 可选的引用检查器）。
func newBundleUC(checkers ...biz.UsageChecker) (*biz.BundleUsecase, *testfake.PluginStore) {
	store := testfake.NewPluginStore()
	return biz.NewBundleUsecase(store, checkers), store
}

// notifyBundle 返回合法的 notify 分组插件包入参（两个插件）。
func notifyBundle(name string, items ...string) *biz.Bundle {
	if len(items) == 0 {
		items = []string{name + "_sms", name + "_voice"}
	}
	b := &biz.Bundle{
		Group:    pluginhost.GroupNotify,
		Name:     name,
		Version:  "1.0.0",
		FileName: name + "-linux-amd64",
		SHA256:   digestOf(name),
		Enabled:  true,
	}
	for _, item := range items {
		b.Items = append(b.Items, biz.Item{Name: item, Title: "插件 " + item})
	}
	return b
}

// cmdbBundle 返回合法的 cmdb 分组插件包入参（一个采集器，声明一个资源类型）。
func cmdbBundle(name string, items ...string) *biz.Bundle {
	b := notifyBundle(name, items...)
	b.Group = pluginhost.GroupCMDB
	for i := range b.Items {
		b.Items[i].Meta.Models = []string{"host"}
	}
	return b
}

func ptr[T any](v T) *T { return &v }

func TestBundleUsecase_Create(t *testing.T) {
	t.Parallel()
	uc, _ := newBundleUC()
	ctx := context.Background()

	in := notifyBundle("acme", "zeta", "alpha")
	in.SHA256 = strings.ToUpper(testSHA256)
	in.Signature = bytes.Repeat([]byte{7}, 64)
	in.Limits = pluginhost.Limits{MemoryMB: 128, CPUs: 0.5}
	out, err := uc.Create(ctx, in)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if !uuidV7Pattern.MatchString(out.ID) {
		t.Fatalf("Create() id = %q, want UUIDv7", out.ID)
	}
	if out.SHA256 != testSHA256 {
		t.Fatalf("Create() sha256 = %q, want lower-cased", out.SHA256)
	}
	if out.Revision != 1 || out.RestartSeq != 0 || !out.Enabled {
		t.Fatalf("Create() counters = rev %d restart %d enabled %v, want 1/0/true", out.Revision, out.RestartSeq, out.Enabled)
	}
	if len(out.Items) != 2 || out.Items[0].Name != "alpha" || out.Items[1].Name != "zeta" ||
		out.Items[0].BundleID != out.ID || out.Items[0].Group != pluginhost.GroupNotify {
		t.Fatalf("Create() items = %+v, want sorted by name and bound to the bundle", out.Items)
	}
	if out.Limits.MemoryMB != 128 || out.Limits.CPUs != 0.5 || len(out.Signature) != 64 {
		t.Fatalf("Create() limits/signature = %+v / %d bytes", out.Limits, len(out.Signature))
	}

	// 包名重复 / 插件名被别的包占用：仓储哨兵透传。
	if _, err := uc.Create(ctx, notifyBundle("acme", "other")); !errors.Is(err, biz.ErrBundleNameExists) {
		t.Fatalf("Create(dup bundle name) error = %v, want ErrBundleNameExists", err)
	}
	if _, err := uc.Create(ctx, notifyBundle("beta", "alpha")); !errors.Is(err, biz.ErrItemNameExists) {
		t.Fatalf("Create(dup item name) error = %v, want ErrItemNameExists", err)
	}

	// cmdb 分组：资源类型随插件落库。
	collector, err := uc.Create(ctx, cmdbBundle("collector", "huawei"))
	if err != nil {
		t.Fatalf("Create(cmdb) error = %v", err)
	}
	if got := collector.Items[0].Meta.Models; !slices.Equal(got, []string{"host"}) {
		t.Fatalf("Create(cmdb) models = %v", got)
	}
}

func TestBundleUsecase_CreateInvalid(t *testing.T) {
	t.Parallel()
	uc, _ := newBundleUC()
	ctx := context.Background()

	manyItems := make([]string, 65)
	for i := range manyItems {
		manyItems[i] = "p" + strings.Repeat("x", i%7) + string(rune('a'+i%26)) + string(rune('a'+i/26))
	}
	manyModels := make([]string, 17)
	for i := range manyModels {
		manyModels[i] = "m" + string(rune('a'+i))
	}
	cases := []struct {
		name   string
		mutate func(b *biz.Bundle)
		cmdb   bool
	}{
		{"unknown group", func(b *biz.Bundle) { b.Group = "monitor" }, false},
		{"empty group", func(b *biz.Bundle) { b.Group = "" }, false},
		{"bad bundle name", func(b *biz.Bundle) { b.Name = "Acme" }, false},
		{"bundle name too long", func(b *biz.Bundle) { b.Name = "a" + strings.Repeat("b", 64) }, false},
		{"empty version", func(b *biz.Bundle) { b.Version = "" }, false},
		{"version too long", func(b *biz.Bundle) { b.Version = strings.Repeat("1", 65) }, false},
		{"file name with path", func(b *biz.Bundle) { b.FileName = "bin/acme" }, false},
		{"file name leading dot", func(b *biz.Bundle) { b.FileName = ".acme" }, false},
		{"sha256 too short", func(b *biz.Bundle) { b.SHA256 = "abc" }, false},
		{"sha256 not hex", func(b *biz.Bundle) { b.SHA256 = strings.Repeat("zz", 32) }, false},
		{"signature wrong size", func(b *biz.Bundle) { b.Signature = []byte{1, 2, 3} }, false},
		{"remark too long", func(b *biz.Bundle) { b.Remark = strings.Repeat("注", 256) }, false},
		{"no items", func(b *biz.Bundle) { b.Items = nil }, false},
		{"too many items", func(b *biz.Bundle) { *b = *notifyBundle("acme", manyItems...) }, false},
		{"bad item name", func(b *biz.Bundle) { b.Items[0].Name = "9lives" }, false},
		{"duplicate item name", func(b *biz.Bundle) { b.Items[1].Name = b.Items[0].Name }, false},
		{"item title too long", func(b *biz.Bundle) { b.Items[0].Title = strings.Repeat("名", 65) }, false},
		{"models outside cmdb", func(b *biz.Bundle) { b.Items[0].Meta.Models = []string{"host"} }, false},
		{"limits out of range", func(b *biz.Bundle) { b.Limits.MemoryMB = 8 }, false},
		{"limits cpus out of range", func(b *biz.Bundle) { b.Limits.CPUs = 128 }, false},
		{"cmdb item without models", func(b *biz.Bundle) { b.Items[0].Meta.Models = nil }, true},
		{"cmdb too many models", func(b *biz.Bundle) { b.Items[0].Meta.Models = manyModels }, true},
		{"cmdb bad model code", func(b *biz.Bundle) { b.Items[0].Meta.Models = []string{"Host"} }, true},
	}
	for _, tc := range cases {
		b := notifyBundle("acme")
		if tc.cmdb {
			b = cmdbBundle("acme")
		}
		tc.mutate(b)
		if _, err := uc.Create(ctx, b); !errors.Is(err, biz.ErrBundleInvalid) {
			t.Errorf("Create(%s) error = %v, want ErrBundleInvalid", tc.name, err)
		}
	}

	// 边界值合法：64 个插件、16 个资源类型、空签名、零值限额。
	if _, err := uc.Create(ctx, notifyBundle("edge", manyItems[:64]...)); err != nil {
		t.Fatalf("Create(64 items) error = %v", err)
	}
	wide := cmdbBundle("wide", "wide_collector")
	wide.Items[0].Meta.Models = manyModels[:16]
	if _, err := uc.Create(ctx, wide); err != nil {
		t.Fatalf("Create(16 models) error = %v", err)
	}
}

// TestBundleUsecase_UpdateRevision revision 只在规格字段实际变化时 +1：备注、插件的展示名与
// 资源类型、以及「传了但值没变」都不算。
func TestBundleUsecase_UpdateRevision(t *testing.T) {
	t.Parallel()
	uc, _ := newBundleUC()
	ctx := context.Background()

	created, err := uc.Create(ctx, cmdbBundle("collector", "huawei", "ucloud"))
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	id := created.ID
	items := func(titles string, models []string, names ...string) *[]biz.Item {
		out := make([]biz.Item, 0, len(names))
		for _, name := range names {
			out = append(out, biz.Item{Name: name, Title: titles, Meta: pluginhost.ItemMeta{Models: models}})
		}
		return &out
	}
	signature := bytes.Repeat([]byte{9}, 64)
	steps := []struct {
		name string
		upd  biz.BundleUpdate
		bump bool
	}{
		{"remark only", biz.BundleUpdate{Remark: ptr("换了备注")}, false},
		{"same version", biz.BundleUpdate{Version: ptr("1.0.0")}, false},
		{"same sha256 in upper case", biz.BundleUpdate{SHA256: ptr(strings.ToUpper(digestOf("collector")))}, false},
		{"item titles and models only", biz.BundleUpdate{Items: items("新展示名", []string{"host", "disk"}, "ucloud", "huawei")}, false},
		{"zero limits unchanged", biz.BundleUpdate{Limits: &pluginhost.Limits{}}, false},
		{"clear absent signature", biz.BundleUpdate{Signature: ptr([]byte{})}, false},
		{"version", biz.BundleUpdate{Version: ptr("1.1.0")}, true},
		{"file name", biz.BundleUpdate{FileName: ptr("collector-v2")}, true},
		{"sha256", biz.BundleUpdate{SHA256: ptr(strings.Repeat("cd", 32))}, true},
		{"set signature", biz.BundleUpdate{Signature: &signature}, true},
		{"same signature", biz.BundleUpdate{Signature: &signature}, false},
		{"clear signature", biz.BundleUpdate{Signature: ptr([]byte{})}, true},
		{"limits", biz.BundleUpdate{Limits: &pluginhost.Limits{MemoryMB: 512}}, true},
		{"add item", biz.BundleUpdate{Items: items("", []string{"host"}, "huawei", "ucloud", "qiniu")}, true},
		{"remove item", biz.BundleUpdate{Items: items("", []string{"host"}, "huawei")}, true},
		{"spec and remark together", biz.BundleUpdate{Version: ptr("2.0.0"), Remark: ptr("大版本")}, true},
	}
	want := created.Revision
	for _, step := range steps {
		out, err := uc.Update(ctx, id, step.upd)
		if err != nil {
			t.Fatalf("Update(%s) error = %v", step.name, err)
		}
		if step.bump {
			want++
		}
		if out.Revision != want {
			t.Fatalf("Update(%s) revision = %d, want %d", step.name, out.Revision, want)
		}
		if out.RestartSeq != 0 || out.Group != pluginhost.GroupCMDB || out.Name != "collector" {
			t.Fatalf("Update(%s) touched immutable fields: %+v", step.name, out)
		}
	}

	final, _, err := uc.Get(ctx, id)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if final.Version != "2.0.0" || final.FileName != "collector-v2" || final.SHA256 != strings.Repeat("cd", 32) ||
		len(final.Signature) != 0 || final.Limits.MemoryMB != 512 || final.Remark != "大版本" ||
		len(final.Items) != 1 || final.Items[0].Name != "huawei" {
		t.Fatalf("Update() final = %+v", final)
	}
}

func TestBundleUsecase_UpdateInvalidAndConflicts(t *testing.T) {
	t.Parallel()
	uc, _ := newBundleUC()
	ctx := context.Background()

	acme, err := uc.Create(ctx, notifyBundle("acme", "acme_sms"))
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if _, err := uc.Create(ctx, notifyBundle("beta", "beta_sms")); err != nil {
		t.Fatalf("Create(beta) error = %v", err)
	}

	invalid := map[string]biz.BundleUpdate{
		"empty version":     {Version: ptr("")},
		"bad file name":     {FileName: ptr("../acme")},
		"bad sha256":        {SHA256: ptr("nope")},
		"bad signature":     {Signature: ptr([]byte{1})},
		"limits":            {Limits: &pluginhost.Limits{PIDs: 1}},
		"empty items":       {Items: &[]biz.Item{}},
		"duplicate items":   {Items: &[]biz.Item{{Name: "dup"}, {Name: "dup"}}},
		"models in notify":  {Items: &[]biz.Item{{Name: "acme_sms", Meta: pluginhost.ItemMeta{Models: []string{"host"}}}}},
		"remark over limit": {Remark: ptr(strings.Repeat("r", 256))},
	}
	for name, upd := range invalid {
		if _, err := uc.Update(ctx, acme.ID, upd); !errors.Is(err, biz.ErrBundleInvalid) {
			t.Errorf("Update(%s) error = %v, want ErrBundleInvalid", name, err)
		}
	}
	// 非法更新整体不落库。
	if got, _, _ := uc.Get(ctx, acme.ID); got.Revision != 1 || got.Version != "1.0.0" || len(got.Items) != 1 {
		t.Fatalf("invalid updates leaked: %+v", got)
	}

	// 插件名被别的包占用 → 409，且原清单不变。
	if _, err := uc.Update(ctx, acme.ID, biz.BundleUpdate{Items: &[]biz.Item{{Name: "beta_sms"}}}); !errors.Is(err, biz.ErrItemNameExists) {
		t.Fatalf("Update(item owned by other) error = %v, want ErrItemNameExists", err)
	}
	if _, err := uc.Update(ctx, missingBundleID, biz.BundleUpdate{Remark: ptr("x")}); !errors.Is(err, biz.ErrBundleNotFound) {
		t.Fatalf("Update(missing) error = %v, want ErrBundleNotFound", err)
	}
}

// TestBundleUsecase_ReservedAndInUse 内置重名与引用检查只问本分组的检查器。
func TestBundleUsecase_ReservedAndInUse(t *testing.T) {
	t.Parallel()
	checker := &usageCheckerStub{group: pluginhost.GroupCMDB, reserved: []string{"aliyun"}, used: []string{"huawei"}}
	uc, _ := newBundleUC(checker)
	ctx := context.Background()

	// 创建：与内置实现重名 → 400；别的分组不受 cmdb 检查器约束。
	if _, err := uc.Create(ctx, cmdbBundle("clouds", "aliyun")); !errors.Is(err, biz.ErrBundleInvalid) {
		t.Fatalf("Create(reserved) error = %v, want ErrBundleInvalid", err)
	}
	if _, err := uc.Create(ctx, notifyBundle("sms", "aliyun")); err != nil {
		t.Fatalf("Create(notify, name reserved only in cmdb) error = %v", err)
	}

	created, err := uc.Create(ctx, cmdbBundle("collector", "huawei", "ucloud"))
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	modeled := func(names ...string) *[]biz.Item {
		out := make([]biz.Item, 0, len(names))
		for _, name := range names {
			out = append(out, biz.Item{Name: name, Meta: pluginhost.ItemMeta{Models: []string{"host"}}})
		}
		return &out
	}

	// 更新：加入内置重名 → 400。
	if _, err := uc.Update(ctx, created.ID, biz.BundleUpdate{Items: modeled("huawei", "ucloud", "aliyun")}); !errors.Is(err, biz.ErrBundleInvalid) {
		t.Fatalf("Update(reserved) error = %v, want ErrBundleInvalid", err)
	}
	// 更新：移除仍被引用的插件 → 409，信息里带名字；清单与 revision 不变。
	_, err = uc.Update(ctx, created.ID, biz.BundleUpdate{Items: modeled("ucloud")})
	if !errors.Is(err, biz.ErrBundleInUse) || !strings.Contains(errors.FromError(err).GetMessage(), "huawei") {
		t.Fatalf("Update(remove in-use) error = %v, want ErrBundleInUse naming huawei", err)
	}
	if got := checker.asked[len(checker.asked)-1]; !slices.Equal(got, []string{"huawei"}) {
		t.Fatalf("InUse asked with %v, want only the removed names", got)
	}
	if got, _, _ := uc.Get(ctx, created.ID); got.Revision != 1 || len(got.Items) != 2 {
		t.Fatalf("rejected update leaked: %+v", got)
	}
	// 更新：移除没被引用的插件放行；不传清单时不问检查器。
	asked := len(checker.asked)
	if _, err := uc.Update(ctx, created.ID, biz.BundleUpdate{Remark: ptr("x")}); err != nil {
		t.Fatalf("Update(remark) error = %v", err)
	}
	if len(checker.asked) != asked {
		t.Fatal("Update without items must not query usage")
	}
	if out, err := uc.Update(ctx, created.ID, biz.BundleUpdate{Items: modeled("huawei")}); err != nil || out.Revision != 2 {
		t.Fatalf("Update(remove unused) = %+v, %v", out, err)
	}

	// 删除：仍被引用 → 409 且包还在；解除引用后可删。
	err = uc.Delete(ctx, created.ID)
	if !errors.Is(err, biz.ErrBundleInUse) || !strings.Contains(errors.FromError(err).GetMessage(), "huawei") {
		t.Fatalf("Delete(in use) error = %v, want ErrBundleInUse naming huawei", err)
	}
	if _, _, err := uc.Get(ctx, created.ID); err != nil {
		t.Fatalf("Get(after rejected delete) error = %v", err)
	}
	checker.used = nil
	if err := uc.Delete(ctx, created.ID); err != nil {
		t.Fatalf("Delete() error = %v", err)
	}
	if _, _, err := uc.Get(ctx, created.ID); !errors.Is(err, biz.ErrBundleNotFound) {
		t.Fatalf("Get(deleted) error = %v, want ErrBundleNotFound", err)
	}
	if err := uc.Delete(ctx, created.ID); !errors.Is(err, biz.ErrBundleNotFound) {
		t.Fatalf("Delete(twice) error = %v, want ErrBundleNotFound", err)
	}
}

func TestBundleUsecase_EnableAndRestart(t *testing.T) {
	t.Parallel()
	uc, _ := newBundleUC()
	ctx := context.Background()

	created, err := uc.Create(ctx, notifyBundle("acme"))
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	out, err := uc.Restart(ctx, created.ID)
	if err != nil || out.RestartSeq != 1 || out.Revision != 1 {
		t.Fatalf("Restart() = %+v, %v, want restart_seq 1 and revision untouched", out, err)
	}

	out, err = uc.SetEnabled(ctx, created.ID, false)
	if err != nil || out.Enabled || out.Revision != 1 || out.RestartSeq != 1 {
		t.Fatalf("SetEnabled(false) = %+v, %v, want disabled with counters untouched", out, err)
	}
	if _, err := uc.Restart(ctx, created.ID); !errors.Is(err, biz.ErrBundleDisabled) {
		t.Fatalf("Restart(disabled) error = %v, want ErrBundleDisabled", err)
	}
	if got, _, _ := uc.Get(ctx, created.ID); got.RestartSeq != 1 {
		t.Fatalf("Restart(disabled) bumped restart_seq to %d", got.RestartSeq)
	}

	out, err = uc.SetEnabled(ctx, created.ID, true)
	if err != nil || !out.Enabled || out.Revision != 1 {
		t.Fatalf("SetEnabled(true) = %+v, %v", out, err)
	}
	if out, err = uc.Restart(ctx, created.ID); err != nil || out.RestartSeq != 2 {
		t.Fatalf("Restart(re-enabled) = %+v, %v, want restart_seq 2", out, err)
	}

	if _, err := uc.SetEnabled(ctx, missingBundleID, true); !errors.Is(err, biz.ErrBundleNotFound) {
		t.Fatalf("SetEnabled(missing) error = %v, want ErrBundleNotFound", err)
	}
	if _, err := uc.Restart(ctx, missingBundleID); !errors.Is(err, biz.ErrBundleNotFound) {
		t.Fatalf("Restart(missing) error = %v, want ErrBundleNotFound", err)
	}
}

func TestBundleUsecase_ReadPaths(t *testing.T) {
	t.Parallel()
	uc, store := newBundleUC()
	ctx := context.Background()

	acme, err := uc.Create(ctx, notifyBundle("acme", "acme_sms"))
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	collector, err := uc.Create(ctx, cmdbBundle("collector", "huawei"))
	if err != nil {
		t.Fatalf("Create(cmdb) error = %v", err)
	}

	// 实例汇总：过期的不计入；失败 / 被隔离 / 规格版本落后的算异常。状态为 disabled 的实例
	// 规格版本落后不算异常（停用的包宿主不加载），但仍计入在线数，InSync 如实为 false。
	store.SetInstances(acme.ID,
		&biz.Instance{InstanceID: "notify@f", Revision: 0, State: plugin.StateDisabled},
		&biz.Instance{InstanceID: "notify@d", Revision: 1, State: plugin.StateQuarantined},
		&biz.Instance{InstanceID: "notify@a", Revision: 1, State: "running"},
		&biz.Instance{InstanceID: "notify@c", Revision: 0, State: "running"},
		&biz.Instance{InstanceID: "notify@b", Revision: 1, State: pluginhost.StateFailed},
		&biz.Instance{InstanceID: "notify@e", Revision: 1, State: pluginhost.StateFailed, Stale: true},
	)
	got, instances, err := uc.Get(ctx, acme.ID)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if got.InstanceTotal != 5 || got.InstanceFailed != 3 {
		t.Fatalf("Get() summary = %d/%d, want 5 live / 3 failed", got.InstanceTotal, got.InstanceFailed)
	}
	if len(instances) != 6 || instances[0].InstanceID != "notify@a" || !instances[0].InSync || instances[2].InSync {
		t.Fatalf("Get() instances = %+v", instances)
	}
	if f := instances[5]; f.InstanceID != "notify@f" || f.InSync || f.Failed() {
		t.Fatalf("Get() disabled instance = %+v, want out of sync but not failed", f)
	}

	// 列表：分组过滤须是已知分组；分页参数规整。
	if _, _, err := uc.List(ctx, biz.BundleFilter{Group: "monitor"}, 1, 20); !errors.Is(err, biz.ErrBundleInvalid) {
		t.Fatalf("List(unknown group) error = %v, want ErrBundleInvalid", err)
	}
	items, total, err := uc.List(ctx, biz.BundleFilter{Group: pluginhost.GroupNotify}, 0, 0)
	if err != nil || total != 1 || len(items) != 1 || items[0].ID != acme.ID || items[0].InstanceTotal != 5 || items[0].InstanceFailed != 3 {
		t.Fatalf("List(notify) = %+v, total %d, err %v", items, total, err)
	}
	if items, total, err = uc.List(ctx, biz.BundleFilter{}, 1, 1000); err != nil || total != 2 || len(items) != 2 {
		t.Fatalf("List(all) = %d items, total %d, err %v", len(items), total, err)
	}

	// FindItem：按分组 + 插件名；不存在或分组不符返回 (nil, nil)。
	item, err := uc.FindItem(ctx, pluginhost.GroupCMDB, "huawei")
	if err != nil || item == nil || item.BundleID != collector.ID || item.Group != pluginhost.GroupCMDB ||
		!slices.Equal(item.Meta.Models, []string{"host"}) {
		t.Fatalf("FindItem() = %+v, %v", item, err)
	}
	if item, err := uc.FindItem(ctx, pluginhost.GroupNotify, "huawei"); err != nil || item != nil {
		t.Fatalf("FindItem(other group) = %+v, %v, want nil, nil", item, err)
	}
	if item, err := uc.FindItem(ctx, pluginhost.GroupCMDB, "nope"); err != nil || item != nil {
		t.Fatalf("FindItem(missing) = %+v, %v, want nil, nil", item, err)
	}
	if _, _, err := uc.Get(ctx, missingBundleID); !errors.Is(err, biz.ErrBundleNotFound) {
		t.Fatalf("Get(missing) error = %v, want ErrBundleNotFound", err)
	}
}

// 停用的插件包宿主不加载：实例如实上报 disabled，已加载的规格版本停在旧值（或 0）不算异常。
func TestBundleUsecase_DisabledInstanceNotFailed(t *testing.T) {
	t.Parallel()
	uc, store := newBundleUC()
	ctx := context.Background()

	created, err := uc.Create(ctx, cmdbBundle("collector", "huawei"))
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	// 改两次限额升到 revision 3，再停用。
	for _, mem := range []int64{64, 128} {
		if _, err := uc.Update(ctx, created.ID, biz.BundleUpdate{Limits: &pluginhost.Limits{MemoryMB: mem}}); err != nil {
			t.Fatalf("Update(limits) error = %v", err)
		}
	}
	if _, err := uc.SetEnabled(ctx, created.ID, false); err != nil {
		t.Fatalf("SetEnabled(false) error = %v", err)
	}
	store.SetInstances(created.ID, &biz.Instance{InstanceID: "cmdb@a", Revision: 0, State: plugin.StateDisabled})

	got, instances, err := uc.Get(ctx, created.ID)
	if err != nil || got.Revision != 3 || got.InstanceTotal != 1 || got.InstanceFailed != 0 {
		t.Fatalf("Get() = revision %d, summary %d/%d, err %v; want revision 3, 1 live / 0 failed", got.Revision, got.InstanceTotal, got.InstanceFailed, err)
	}
	if len(instances) != 1 || instances[0].InSync {
		t.Fatalf("Get() instances = %+v, want one instance that is not in sync", instances)
	}
	items, _, err := uc.List(ctx, biz.BundleFilter{}, 1, 20)
	if err != nil || len(items) != 1 || items[0].InstanceTotal != 1 || items[0].InstanceFailed != 0 {
		t.Fatalf("List() = %+v, %v; want 1 live / 0 failed", items, err)
	}

	// 口径只放过 disabled：同样落后的 running / stopped 仍算异常，disabled 之外的失败态不受影响。
	for state, want := range map[string]bool{
		plugin.StateDisabled: false, "running": true, "stopped": true, "backoff": true,
		pluginhost.StateFailed: true, plugin.StateQuarantined: true,
	} {
		if got := (&biz.Instance{State: state, InSync: false}).Failed(); got != want {
			t.Errorf("Instance{State: %s, out of sync}.Failed() = %v, want %v", state, got, want)
		}
	}
	for state, want := range map[string]bool{
		plugin.StateDisabled: false, "running": false, pluginhost.StateFailed: true, plugin.StateQuarantined: true,
	} {
		if got := (&biz.Instance{State: state, InSync: true}).Failed(); got != want {
			t.Errorf("Instance{State: %s, in sync}.Failed() = %v, want %v", state, got, want)
		}
	}
}

func TestBundleUsecase_ListItems(t *testing.T) {
	t.Parallel()
	uc, _ := newBundleUC()
	ctx := context.Background()

	on, err := uc.Create(ctx, cmdbBundle("zeta", "ucloud", "huawei"))
	if err != nil {
		t.Fatalf("Create(zeta) error = %v", err)
	}
	offIn := cmdbBundle("alpha", "qiniu")
	offIn.Enabled = false
	off, err := uc.Create(ctx, offIn)
	if err != nil {
		t.Fatalf("Create(alpha) error = %v", err)
	}
	if _, err := uc.Create(ctx, notifyBundle("acme", "acme_sms")); err != nil {
		t.Fatalf("Create(notify) error = %v", err)
	}

	// 只列该分组的插件，按插件名升序（与所属包无关）；带所属包的启用状态。
	items, err := uc.ListItems(ctx, pluginhost.GroupCMDB)
	if err != nil || len(items) != 3 {
		t.Fatalf("ListItems(cmdb) = %d items, %v; want 3", len(items), err)
	}
	type row struct {
		name, bundle, title string
		enabled             bool
	}
	want := []row{{"huawei", on.ID, "插件 huawei", true}, {"qiniu", off.ID, "插件 qiniu", false}, {"ucloud", on.ID, "插件 ucloud", true}}
	for i, item := range items {
		got := row{item.Name, item.BundleID, item.Title, item.BundleEnabled}
		if got != want[i] || item.Group != pluginhost.GroupCMDB || !slices.Equal(item.Meta.Models, []string{"host"}) {
			t.Errorf("ListItems(cmdb)[%d] = %+v, want %+v", i, item, want[i])
		}
	}
	// 启停后如实反映。
	if _, err := uc.SetEnabled(ctx, on.ID, false); err != nil {
		t.Fatal(err)
	}
	if items, err = uc.ListItems(ctx, pluginhost.GroupCMDB); err != nil || len(items) != 3 || items[0].BundleEnabled || items[2].BundleEnabled {
		t.Fatalf("ListItems(cmdb) after disable = %+v, %v", items, err)
	}
	if items, err = uc.ListItems(ctx, pluginhost.GroupNotify); err != nil || len(items) != 1 || items[0].Name != "acme_sms" || !items[0].BundleEnabled {
		t.Fatalf("ListItems(notify) = %+v, %v", items, err)
	}
	if _, err := uc.ListItems(ctx, "monitor"); !errors.Is(err, biz.ErrBundleInvalid) {
		t.Fatalf("ListItems(unknown group) error = %v, want ErrBundleInvalid", err)
	}
}
