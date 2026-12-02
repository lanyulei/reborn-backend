package biz_test

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/plugin"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/operator"
	"github.com/lanyulei/reborn/backend/kit/pluginhost"

	"github.com/go-kratos/kratos/v3/errors"
)

// manifestJSON 返回清单的 JSON 原文；cmdb 分组每个插件声明一个资源类型。
func manifestJSON(t *testing.T, bundle, group, version string, plugins ...string) []byte {
	t.Helper()
	m := pluginhost.Manifest{Bundle: bundle, Group: group, Version: version}
	for _, name := range plugins {
		p := pluginhost.ManifestPlugin{Name: name, Title: "插件 " + name}
		if group == pluginhost.GroupCMDB {
			p.Models = []string{"host"}
		}
		m.Plugins = append(m.Plugins, p)
	}
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// found 返回一条可登记的发现结果（cmdb 分组，两个实例都有这份文件）。
func found(t *testing.T, file, bundle, version string, plugins ...string) *biz.DiscoveryRecord {
	t.Helper()
	return &biz.DiscoveryRecord{
		Group:       pluginhost.GroupCMDB,
		FileName:    file,
		SHA256:      digestOf(file),
		SizeBytes:   1024,
		Manifest:    manifestJSON(t, bundle, pluginhost.GroupCMDB, version, plugins...),
		InstanceIDs: []string{"cmdb@a", "cmdb@b"},
	}
}

func TestBundleUsecase_ListDiscoveriesClassification(t *testing.T) {
	t.Parallel()
	uc, store := newBundleUC()
	ctx := context.Background()

	// 登记表：collector（cmdb，登记的是 collector-v1 这份文件）、sms（notify）。
	registered := cmdbBundle("collector", "huawei")
	registered.FileName, registered.SHA256 = "collector-v1", digestOf("collector-v1")
	collector, err := uc.Create(ctx, registered)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := uc.Create(ctx, notifyBundle("sms", "sms_acme")); err != nil {
		t.Fatal(err)
	}

	signature := bytes.Repeat([]byte{5}, 64)
	same := found(t, "collector-v1", "collector", "1.0.0", "huawei")
	same.Signed, same.Signature, same.SignatureVerified = true, signature, true
	// 同一摘要但清单里换了包名：仍按摘要判为已登记。
	renamed := found(t, "collector-v1", "renamed", "9", "x")
	renamed.FileName = "collector-copy"
	upgrade := found(t, "collector-v2", "collector", "2.0.0", "huawei", "ucloud")
	fresh := found(t, "fresh", "fresh", "0.1.0", "qiniu")
	// 同名包在别的分组：不算可升级（登记时才报重名）。
	otherGroup := found(t, "sms-cmdb", "sms", "1", "sms_cmdb")

	hostError := found(t, "bad-host-error", "x", "1", "x")
	hostError.Manifest, hostError.ManifestError, hostError.ManifestDiffers = nil, "manifest file is not valid JSON", true
	differs := found(t, "bad-differs", "x", "1", "x")
	differs.Manifest, differs.ManifestDiffers = nil, true
	missing := found(t, "bad-missing", "x", "1", "x")
	missing.Manifest = nil
	undecodable := found(t, "bad-decode", "x", "1", "x")
	undecodable.Manifest = []byte(`{"bundle":"Bad Name","group":"cmdb","version":"1","plugins":[{"name":"x","models":["host"]}]}`)
	// 清单里有这个版本不认识的字段（更新的插件 SDK 加的）：忽略，照常可登记。
	unknownField := found(t, "newer-manifest", "newer_pack", "1", "newer_x")
	unknownField.Manifest = []byte(`{"bundle":"newer_pack","group":"cmdb","version":"1","plugins":[{"name":"newer_x","models":["host"],"config_schema":{}}],"min_host":"2.0"}`)
	wrongGroup := found(t, "bad-group", "notify_pack", "1", "x")
	wrongGroup.Manifest = manifestJSON(t, "notify_pack", pluginhost.GroupNotify, "1", "x")

	store.SetDiscoveries(same, renamed, upgrade, fresh, otherGroup, hostError, differs, missing, undecodable, unknownField, wrongGroup)
	store.SetHosts(
		&biz.Host{InstanceID: "cmdb@a", Group: pluginhost.GroupCMDB},
		&biz.Host{InstanceID: "cmdb@b", Group: pluginhost.GroupCMDB},
		&biz.Host{InstanceID: "cmdb@c", Group: pluginhost.GroupCMDB},
		&biz.Host{InstanceID: "cmdb@gone", Group: pluginhost.GroupCMDB, Stale: true},
		&biz.Host{InstanceID: "notify@a", Group: pluginhost.GroupNotify},
	)

	list, err := uc.ListDiscoveries(ctx, "")
	if err != nil {
		t.Fatalf("ListDiscoveries() error = %v", err)
	}
	byFile := make(map[string]*biz.Discovery, len(list))
	files := make([]string, 0, len(list))
	for _, d := range list {
		byFile[d.FileName] = d
		files = append(files, d.FileName)
	}
	if !slices.IsSorted(files) || len(list) != 11 {
		t.Fatalf("ListDiscoveries() files = %v, want 11 sorted by file name", files)
	}

	cases := []struct {
		file    string
		status  biz.DiscoveryStatus
		problem string // 子串；空 = 无问题
		bundle  string // 期望对应的插件包 ID；空 = 无
	}{
		{"collector-v1", biz.DiscoveryRegistered, "", collector.ID},
		{"collector-copy", biz.DiscoveryRegistered, "", collector.ID},
		{"collector-v2", biz.DiscoveryUpgrade, "", collector.ID},
		{"fresh", biz.DiscoveryNew, "", ""},
		{"sms-cmdb", biz.DiscoveryInvalid, "already registered in group notify", ""},
		{"bad-host-error", biz.DiscoveryInvalid, "manifest file is not valid JSON", ""},
		{"bad-differs", biz.DiscoveryInvalid, "manifest differs between instances", ""},
		{"bad-missing", biz.DiscoveryInvalid, "manifest is missing", ""},
		{"bad-decode", biz.DiscoveryInvalid, "invalid manifest", ""},
		{"newer-manifest", biz.DiscoveryNew, "", ""},
		{"bad-group", biz.DiscoveryInvalid, "manifest is for group notify", ""},
	}
	for _, tc := range cases {
		d := byFile[tc.file]
		if d == nil {
			t.Fatalf("%s: missing from the list", tc.file)
		}
		if d.Status != tc.status || d.BundleID != tc.bundle {
			t.Errorf("%s: status = %s bundle = %q, want %s / %q", tc.file, d.Status, d.BundleID, tc.status, tc.bundle)
		}
		if (tc.problem == "") != (d.Problem == "") || !strings.Contains(d.Problem, tc.problem) {
			t.Errorf("%s: problem = %q, want containing %q", tc.file, d.Problem, tc.problem)
		}
		if d.HostTotal != 3 {
			t.Errorf("%s: host_total = %d, want 3 live cmdb hosts", tc.file, d.HostTotal)
		}
		if tc.bundle != "" && (d.CurrentVersion != "1.0.0" || d.CurrentSHA256 != digestOf("collector-v1")) {
			t.Errorf("%s: current = %s / %s", tc.file, d.CurrentVersion, d.CurrentSHA256)
		}
		if tc.bundle == "" && (d.CurrentVersion != "" || d.CurrentSHA256 != "") {
			t.Errorf("%s: current = %s / %s, want empty", tc.file, d.CurrentVersion, d.CurrentSHA256)
		}
	}

	// 清单与签名标记原样带出；不可登记但解码通过的清单（分组不符）仍保留，其余为 nil。
	if d := byFile["collector-v1"]; !d.Signed || !d.SignatureVerified || !bytes.Equal(d.Signature, signature) ||
		d.Manifest == nil || d.Manifest.Bundle != "collector" || d.Manifest.Plugins[0].Name != "huawei" ||
		d.SizeBytes != 1024 || !slices.Equal(d.InstanceIDs, []string{"cmdb@a", "cmdb@b"}) {
		t.Errorf("collector-v1 = %+v", d)
	}
	if d := byFile["fresh"]; d.Signed || d.SignatureVerified || len(d.Signature) != 0 {
		t.Errorf("fresh signature flags = %+v", d)
	}
	if byFile["bad-group"].Manifest == nil || byFile["bad-decode"].Manifest != nil || byFile["bad-differs"].Manifest != nil {
		t.Errorf("manifest presence of invalid discoveries is wrong")
	}

	// 分组过滤：notify 下没有发现；未知分组 400。
	if got, err := uc.ListDiscoveries(ctx, pluginhost.GroupNotify); err != nil || len(got) != 0 {
		t.Fatalf("ListDiscoveries(notify) = %d items, %v", len(got), err)
	}
	if _, err := uc.ListDiscoveries(ctx, "monitor"); !errors.Is(err, biz.ErrBundleInvalid) {
		t.Fatalf("ListDiscoveries(unknown group) error = %v, want ErrBundleInvalid", err)
	}
	if _, err := uc.ListHosts(ctx, "monitor"); !errors.Is(err, biz.ErrBundleInvalid) {
		t.Fatalf("ListHosts(unknown group) error = %v, want ErrBundleInvalid", err)
	}
	if hosts, err := uc.ListHosts(ctx, pluginhost.GroupCMDB); err != nil || len(hosts) != 4 || hosts[3].InstanceID != "cmdb@gone" || !hosts[3].Stale {
		t.Fatalf("ListHosts(cmdb) = %+v, %v", hosts, err)
	}
}

func TestBundleUsecase_RegisterDiscovery(t *testing.T) {
	t.Parallel()
	usage := &usageCheckerStub{group: pluginhost.GroupCMDB, reserved: []string{"aliyun"}, used: []string{"huawei"}}
	uc, store := newBundleUC(usage)
	ctx := operator.WithID(context.Background(), "018f3e1a-0000-7000-8000-0000000000aa")

	signature := bytes.Repeat([]byte{5}, 64)
	v1 := found(t, "collector-v1", "collector", "1.0.0", "huawei", "ucloud")
	v1.Signed, v1.Signature = true, signature
	v2 := found(t, "collector-v2", "collector", "2.0.0", "huawei", "qiniu") // 去掉 ucloud、加上 qiniu
	signature2 := bytes.Repeat([]byte{6}, 64)
	v2.Signed, v2.Signature = true, signature2
	v2u := found(t, "collector-v2-unsigned", "collector", "2.0.0", "huawei", "qiniu") // 同样内容的另一份文件，没有签名
	v2u.SHA256 = strings.Repeat("e", 64)
	v3 := found(t, "collector-v3", "collector", "3.0.0", "qiniu") // 去掉仍被引用的 huawei
	v3.Signed, v3.Signature = true, bytes.Repeat([]byte{7}, 64)
	reserved := found(t, "reserved", "clash", "1", "aliyun")
	invalid := found(t, "invalid", "x", "1", "x")
	invalid.Manifest, invalid.ManifestDiffers = nil, true
	store.SetDiscoveries(v1, v2, v2u, v3, reserved, invalid)
	reg := func(rec *biz.DiscoveryRecord) biz.DiscoveryRegistration {
		return biz.DiscoveryRegistration{Group: rec.Group, FileName: rec.FileName, SHA256: rec.SHA256, Enabled: true}
	}

	// 找不到 / 入参不合法 / 文件不可登记。
	if _, _, err := uc.RegisterDiscovery(ctx, biz.DiscoveryRegistration{Group: pluginhost.GroupCMDB, FileName: "nope", SHA256: testSHA256}); !errors.Is(err, biz.ErrDiscoveryNotFound) {
		t.Fatalf("RegisterDiscovery(unknown file) error = %v, want ErrDiscoveryNotFound", err)
	}
	wrongDigest := reg(v1)
	wrongDigest.SHA256 = testSHA256
	if _, _, err := uc.RegisterDiscovery(ctx, wrongDigest); !errors.Is(err, biz.ErrDiscoveryNotFound) {
		t.Fatalf("RegisterDiscovery(other digest) error = %v, want ErrDiscoveryNotFound", err)
	}
	for name, in := range map[string]biz.DiscoveryRegistration{
		"unknown group": {Group: "monitor", FileName: "x", SHA256: testSHA256},
		"bad file name": {Group: pluginhost.GroupCMDB, FileName: "../x", SHA256: testSHA256},
		"bad digest":    {Group: pluginhost.GroupCMDB, FileName: "x", SHA256: "abc"},
	} {
		if _, _, err := uc.RegisterDiscovery(ctx, in); !errors.Is(err, biz.ErrBundleInvalid) {
			t.Fatalf("RegisterDiscovery(%s) error = %v, want ErrBundleInvalid", name, err)
		}
	}
	if _, _, err := uc.RegisterDiscovery(ctx, reg(invalid)); !errors.Is(err, biz.ErrBundleInvalid) || !strings.Contains(err.Error(), "manifest differs between instances") {
		t.Fatalf("RegisterDiscovery(invalid) error = %v, want ErrBundleInvalid with the problem", err)
	}
	// 与 Create 同一条校验路径：内置重名。
	if _, _, err := uc.RegisterDiscovery(ctx, reg(reserved)); !errors.Is(err, biz.ErrBundleInvalid) || !strings.Contains(err.Error(), "reserved") {
		t.Fatalf("RegisterDiscovery(reserved name) error = %v, want ErrBundleInvalid", err)
	}
	if n := len(store.Audits()); n != 0 {
		t.Fatalf("failed registrations left %d audit rows", n)
	}

	// 新建：全部取自清单；限额 / 启停 / 备注取自入参；摘要大写也认。
	in := reg(v1)
	in.SHA256 = strings.ToUpper(in.SHA256)
	in.Limits, in.Enabled, in.Remark = pluginhost.Limits{MemoryMB: 128}, false, "首次登记"
	created, isNew, err := uc.RegisterDiscovery(ctx, in)
	if err != nil || !isNew {
		t.Fatalf("RegisterDiscovery(create) = created %v, error %v", isNew, err)
	}
	if created.Name != "collector" || created.Group != pluginhost.GroupCMDB || created.Version != "1.0.0" ||
		created.FileName != "collector-v1" || created.SHA256 != v1.SHA256 || !bytes.Equal(created.Signature, signature) ||
		created.Limits.MemoryMB != 128 || created.Enabled || created.Remark != "首次登记" || created.Revision != 1 {
		t.Fatalf("RegisterDiscovery(create) bundle = %+v", created)
	}
	if len(created.Items) != 2 || created.Items[0].Name != "huawei" || created.Items[0].Title != "插件 huawei" ||
		!slices.Equal(created.Items[0].Meta.Models, []string{"host"}) || created.Items[1].Name != "ucloud" {
		t.Fatalf("RegisterDiscovery(create) items = %+v", created.Items)
	}

	// 再登记同一份文件：什么都不写（revision、update_time、操作记录都不动），入参里的限额等被忽略。
	again := reg(v1)
	again.Limits, again.Remark = pluginhost.Limits{MemoryMB: 999}, "不该生效"
	same, isNew, err := uc.RegisterDiscovery(ctx, again)
	if err != nil || isNew {
		t.Fatalf("RegisterDiscovery(no-op) = created %v, error %v", isNew, err)
	}
	if same.ID != created.ID || same.Revision != 1 || !same.UpdateTime.Equal(created.UpdateTime) ||
		same.Limits.MemoryMB != 128 || same.Remark != "首次登记" {
		t.Fatalf("RegisterDiscovery(no-op) bundle = %+v", same)
	}

	// 已登记的包带签名：换成没有签名的文件不接受（某台宿主漏放签名文件时，不能悄悄把签名清掉，让要求签名的
	// 实例全部拒绝加载）。
	if _, _, err := uc.RegisterDiscovery(ctx, reg(v2u)); !errors.Is(err, biz.ErrBundleInvalid) || !strings.Contains(err.Error(), "no signature") {
		t.Fatalf("RegisterDiscovery(unsigned upgrade of a signed bundle) error = %v, want ErrBundleInvalid", err)
	}
	// 升级：版本 / 文件 / 摘要 / 签名 / 插件清单换成新的；限额、备注、启停不动；revision +1。
	usage.asked = nil
	upgraded, isNew, err := uc.RegisterDiscovery(ctx, reg(v2))
	if err != nil || isNew {
		t.Fatalf("RegisterDiscovery(upgrade) = created %v, error %v", isNew, err)
	}
	if upgraded.ID != created.ID || upgraded.Version != "2.0.0" || upgraded.FileName != "collector-v2" ||
		upgraded.SHA256 != v2.SHA256 || !bytes.Equal(upgraded.Signature, signature2) || upgraded.Revision != 2 ||
		upgraded.Limits.MemoryMB != 128 || upgraded.Enabled || upgraded.Remark != "首次登记" {
		t.Fatalf("RegisterDiscovery(upgrade) bundle = %+v", upgraded)
	}
	if got := []string{upgraded.Items[0].Name, upgraded.Items[1].Name}; !slices.Equal(got, []string{"huawei", "qiniu"}) {
		t.Fatalf("RegisterDiscovery(upgrade) items = %v", got)
	}
	if len(usage.asked) != 1 || !slices.Equal(usage.asked[0], []string{"ucloud"}) {
		t.Fatalf("upgrade asked usage for %v, want only the removed plugin", usage.asked)
	}

	// 升级会移除仍被引用的插件：409，登记表不变。
	if _, _, err := uc.RegisterDiscovery(ctx, reg(v3)); !errors.Is(err, biz.ErrBundleInUse) || !strings.Contains(err.Error(), "huawei") {
		t.Fatalf("RegisterDiscovery(removes in-use plugin) error = %v, want ErrBundleInUse naming huawei", err)
	}
	if after, _, _ := uc.Get(ctx, created.ID); after.Version != "2.0.0" || after.Revision != 2 || len(after.Items) != 2 {
		t.Fatalf("bundle after refused upgrade = %+v", after)
	}

	// 操作记录：create + upgrade 各一条，操作者取自上下文；no-op 与失败的不记。
	audits := store.Audits()
	if len(audits) != 2 || audits[0].Action != biz.AuditCreate || audits[1].Action != biz.AuditUpgrade ||
		audits[1].OperatorID != "018f3e1a-0000-7000-8000-0000000000aa" || audits[1].BundleName != "collector" {
		t.Fatalf("audits = %+v", audits)
	}
	wantUpgrade := map[string]any{
		"version": "2.0.0", "sha256": v2.SHA256, "file_name": "collector-v2",
		"from_version": "1.0.0", "from_sha256": v1.SHA256, "from_file_name": "collector-v1",
		"plugins": []any{"huawei", "qiniu"},
	}
	if got := audits[1].Detail; !jsonEqual(t, got, wantUpgrade) {
		t.Fatalf("upgrade audit detail = %v, want %v", got, wantUpgrade)
	}
}

func TestBundleUsecase_RegisterDiscoveryConflicts(t *testing.T) {
	t.Parallel()
	uc, store := newBundleUC()
	ctx := context.Background()

	// 同名包在别的分组：409 NAME_EXISTS。
	if _, err := uc.Create(ctx, notifyBundle("shared", "sms_acme")); err != nil {
		t.Fatal(err)
	}
	clash := found(t, "shared-cmdb", "shared", "1", "shared_ecs")
	// 同一摘要已登记在另一个包下（新建与升级两条路径）：409 DIGEST_EXISTS。
	holder := cmdbBundle("holder", "holder_ecs")
	if _, err := uc.Create(ctx, holder); err != nil {
		t.Fatal(err)
	}
	target, err := uc.Create(ctx, cmdbBundle("target", "target_ecs"))
	if err != nil {
		t.Fatal(err)
	}
	dupCreate := found(t, "dup-create", "brand_new", "1", "brand_new_ecs")
	dupCreate.SHA256 = holder.SHA256
	dupUpgrade := found(t, "dup-upgrade", "target", "2", "target_ecs")
	dupUpgrade.SHA256 = holder.SHA256
	// 清单里的插件名已属于别的包：409 ITEM_NAME_EXISTS。
	dupItem := found(t, "dup-item", "another", "1", "holder_ecs")
	store.SetDiscoveries(clash, dupCreate, dupUpgrade, dupItem)
	before := len(store.Audits())

	for name, tc := range map[string]struct {
		rec  *biz.DiscoveryRecord
		want *errors.Error
	}{
		"other group":    {clash, biz.ErrBundleNameExists},
		"digest create":  {dupCreate, biz.ErrBundleDigestExists},
		"digest upgrade": {dupUpgrade, biz.ErrBundleDigestExists},
		"item name":      {dupItem, biz.ErrItemNameExists},
	} {
		_, created, err := uc.RegisterDiscovery(ctx, biz.DiscoveryRegistration{Group: tc.rec.Group, FileName: tc.rec.FileName, SHA256: tc.rec.SHA256, Enabled: true})
		if !errors.Is(err, tc.want) || created {
			t.Errorf("RegisterDiscovery(%s) = created %v, error %v, want %v", name, created, err, tc.want)
		}
	}
	if after, _, _ := uc.Get(ctx, target.ID); after.Version != "1.0.0" || after.Revision != 1 {
		t.Fatalf("target after refused upgrade = %+v", after)
	}
	if n := len(store.Audits()); n != before {
		t.Fatalf("refused registrations wrote %d audit rows", n-before)
	}

	// Create / Update 直接撞摘要同样 409。
	dup := cmdbBundle("direct", "direct_ecs")
	dup.SHA256 = holder.SHA256
	if _, err := uc.Create(ctx, dup); !errors.Is(err, biz.ErrBundleDigestExists) {
		t.Fatalf("Create(dup digest) error = %v, want ErrBundleDigestExists", err)
	}
	if _, err := uc.Update(ctx, target.ID, biz.BundleUpdate{SHA256: &holder.SHA256}); !errors.Is(err, biz.ErrBundleDigestExists) {
		t.Fatalf("Update(dup digest) error = %v, want ErrBundleDigestExists", err)
	}
}

// jsonEqual 按 JSON 语义比较两个值。
func jsonEqual(t *testing.T, a, b any) bool {
	t.Helper()
	x, err := json.Marshal(a)
	if err != nil {
		t.Fatal(err)
	}
	y, err := json.Marshal(b)
	if err != nil {
		t.Fatal(err)
	}
	return bytes.Equal(x, y)
}

func TestBundleUsecase_AuditSelection(t *testing.T) {
	t.Parallel()
	usage := &usageCheckerStub{group: pluginhost.GroupCMDB, used: []string{"busy"}}
	uc, store := newBundleUC(usage)
	ctx := context.Background()

	// last 返回自上次调用以来新写的操作记录。
	seen := 0
	last := func() []*biz.Audit {
		all := store.Audits()
		fresh := all[seen:]
		seen = len(all)
		return fresh
	}
	expect := func(step, action string, detail map[string]any) {
		t.Helper()
		got := last()
		if action == "" {
			if len(got) != 0 {
				t.Fatalf("%s: wrote %d audit rows (%s), want none", step, len(got), got[0].Action)
			}
			return
		}
		if len(got) != 1 || got[0].Action != action || !jsonEqual(t, got[0].Detail, detail) {
			t.Fatalf("%s: audits = %+v, want one %s with %v", step, got, action, detail)
		}
	}
	none := map[string]any{}

	in := cmdbBundle("collector", "huawei", "busy")
	created, err := uc.Create(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	id := created.ID
	expect("create", biz.AuditCreate, map[string]any{
		"version": "1.0.0", "sha256": created.SHA256, "file_name": "collector-linux-amd64", "plugins": []any{"busy", "huawei"},
	})
	if a := store.Audits()[0]; a.BundleID != id || a.Group != pluginhost.GroupCMDB || a.BundleName != "collector" {
		t.Fatalf("create audit identity = %+v", a)
	}

	// 失败的创建不记。
	if _, err := uc.Create(ctx, cmdbBundle("collector", "other")); !errors.Is(err, biz.ErrBundleNameExists) {
		t.Fatal(err)
	}
	expect("failed create", "", nil)

	update := func(step string, upd biz.BundleUpdate, action string, detail map[string]any) {
		t.Helper()
		if _, err := uc.Update(ctx, id, upd); err != nil {
			t.Fatalf("%s: Update() error = %v", step, err)
		}
		expect(step, action, detail)
	}
	sameItems := []biz.Item{
		{Name: "busy", Title: "插件 busy", Meta: pluginhost.ItemMeta{Models: []string{"host"}}},
		{Name: "huawei", Title: "插件 huawei", Meta: pluginhost.ItemMeta{Models: []string{"host"}}},
	}
	retitled := slices.Clone(sameItems)
	retitled[1].Title = "华为云"
	newDigest := strings.Repeat("cd", 32)

	// 没变的不记。
	update("same values", biz.BundleUpdate{Version: ptr("1.0.0"), Remark: ptr(""), Items: &sameItems, Limits: &pluginhost.Limits{}, Signature: ptr([]byte{})}, "", nil)
	// 其余变化记 update + 变了哪些字段（固定顺序）。
	update("remark", biz.BundleUpdate{Remark: ptr("备注")}, biz.AuditUpdate, map[string]any{"changed": []any{"remark"}})
	update("item title only", biz.BundleUpdate{Items: &retitled}, biz.AuditUpdate, map[string]any{"changed": []any{"items"}})
	update("several", biz.BundleUpdate{
		Remark: ptr("又改"), Limits: &pluginhost.Limits{MemoryMB: 64}, Signature: ptr(bytes.Repeat([]byte{1}, 64)), Version: ptr("1.1.0"),
	}, biz.AuditUpdate, map[string]any{"changed": []any{"version", "signature", "limits", "remark"}})
	// 换了摘要或文件名记 upgrade，带前后值与当前插件名。
	update("digest", biz.BundleUpdate{SHA256: &newDigest, Version: ptr("2.0.0")}, biz.AuditUpgrade, map[string]any{
		"version": "2.0.0", "sha256": newDigest, "file_name": "collector-linux-amd64",
		"from_version": "1.1.0", "from_sha256": created.SHA256, "from_file_name": "collector-linux-amd64",
		"plugins": []any{"busy", "huawei"},
	})
	update("file name only", biz.BundleUpdate{FileName: ptr("collector-arm64")}, biz.AuditUpgrade, map[string]any{
		"version": "2.0.0", "sha256": newDigest, "file_name": "collector-arm64",
		"from_version": "2.0.0", "from_sha256": newDigest, "from_file_name": "collector-linux-amd64",
		"plugins": []any{"busy", "huawei"},
	})

	// 失败的更新不记：移除仍被引用的插件、校验不过。
	onlyHuawei := sameItems[1:]
	if _, err := uc.Update(ctx, id, biz.BundleUpdate{Items: &onlyHuawei}); !errors.Is(err, biz.ErrBundleInUse) {
		t.Fatal(err)
	}
	if _, err := uc.Update(ctx, id, biz.BundleUpdate{Version: ptr("")}); !errors.Is(err, biz.ErrBundleInvalid) {
		t.Fatal(err)
	}
	expect("failed updates", "", nil)

	// 启停：状态没变不记。
	toggle := func(step string, enabled bool, action string) {
		t.Helper()
		if _, err := uc.SetEnabled(ctx, id, enabled); err != nil {
			t.Fatalf("%s: SetEnabled() error = %v", step, err)
		}
		expect(step, action, none)
	}
	toggle("enable already enabled", true, "")
	toggle("disable", false, biz.AuditDisable)
	toggle("disable again", false, "")
	if _, err := uc.Restart(ctx, id); !errors.Is(err, biz.ErrBundleDisabled) {
		t.Fatal(err)
	}
	expect("restart disabled", "", nil)
	toggle("enable", true, biz.AuditEnable)
	if _, err := uc.Restart(ctx, id); err != nil {
		t.Fatal(err)
	}
	expect("restart", biz.AuditRestart, none)

	// 删除：被引用时拒绝不记；放行后记 delete（包没了记录还在）。
	if err := uc.Delete(ctx, id); !errors.Is(err, biz.ErrBundleInUse) {
		t.Fatal(err)
	}
	expect("refused delete", "", nil)
	usage.used = nil
	if err := uc.Delete(ctx, id); err != nil {
		t.Fatal(err)
	}
	expect("delete", biz.AuditDelete, none)

	// ListAudits：倒序分页、按插件包过滤、非法 ID 400。
	all, total, err := uc.ListAudits(ctx, biz.AuditFilter{}, 1, 3)
	if err != nil || total != int64(seen) || len(all) != 3 || all[0].Action != biz.AuditDelete || all[1].Action != biz.AuditRestart {
		t.Fatalf("ListAudits() = %d of %d, first %+v, err %v", len(all), total, all, err)
	}
	if got, total, err := uc.ListAudits(ctx, biz.AuditFilter{BundleID: missingBundleID}, 1, 10); err != nil || total != 0 || len(got) != 0 {
		t.Fatalf("ListAudits(other bundle) = %d of %d, %v", len(got), total, err)
	}
	if got, total, err := uc.ListAudits(ctx, biz.AuditFilter{BundleID: id}, 1, 100); err != nil || total != int64(seen) || len(got) != seen {
		t.Fatalf("ListAudits(bundle) = %d of %d, %v", len(got), total, err)
	}
	if _, _, err := uc.ListAudits(ctx, biz.AuditFilter{BundleID: "nope"}, 1, 10); !errors.Is(err, biz.ErrBundleInvalid) {
		t.Fatalf("ListAudits(bad id) error = %v, want ErrBundleInvalid", err)
	}
}

// 升级之后旧文件还留在插件目录里：归为「旧版本」（登记它就是回退），不再算可升级；回退之后两份文件对调。
func TestBundleUsecase_PreviousVersionAfterUpgrade(t *testing.T) {
	t.Parallel()
	uc, store := newBundleUC()
	ctx := context.Background()
	v1 := found(t, "collector-v1", "collector", "1.0.0", "huawei")
	v2 := found(t, "collector-v2", "collector", "2.0.0", "huawei")
	v3 := found(t, "collector-v3", "collector", "3.0.0", "huawei")
	store.SetDiscoveries(v1, v2, v3)
	reg := func(rec *biz.DiscoveryRecord) {
		t.Helper()
		if _, _, err := uc.RegisterDiscovery(ctx, biz.DiscoveryRegistration{Group: rec.Group, FileName: rec.FileName, SHA256: rec.SHA256, Enabled: true}); err != nil {
			t.Fatal(err)
		}
	}
	statuses := func() map[string]biz.DiscoveryStatus {
		t.Helper()
		list, err := uc.ListDiscoveries(ctx, "")
		if err != nil {
			t.Fatal(err)
		}
		out := make(map[string]biz.DiscoveryStatus, len(list))
		for _, d := range list {
			out[d.FileName] = d.Status
		}
		return out
	}
	reg(v1)
	if got := statuses(); got["collector-v1"] != biz.DiscoveryRegistered || got["collector-v2"] != biz.DiscoveryUpgrade || got["collector-v3"] != biz.DiscoveryUpgrade {
		t.Fatalf("after registering v1: %v", got)
	}
	reg(v2)
	if got := statuses(); got["collector-v1"] != biz.DiscoveryPrevious || got["collector-v2"] != biz.DiscoveryRegistered || got["collector-v3"] != biz.DiscoveryUpgrade {
		t.Fatalf("after upgrading to v2: %v", got)
	}
	// 回退到 v1：v2 成了旧版本，从没用过的 v3 仍是可升级。
	reg(v1)
	if got := statuses(); got["collector-v1"] != biz.DiscoveryRegistered || got["collector-v2"] != biz.DiscoveryPrevious || got["collector-v3"] != biz.DiscoveryUpgrade {
		t.Fatalf("after rolling back to v1: %v", got)
	}
}

// 同名插件包、版本号相同、内容不同：不是升级（文件被改过，或发布时没改版本号），列表里标为不可用，登记被拒绝。
func TestBundleUsecase_SameVersionDifferentContentIsRejected(t *testing.T) {
	t.Parallel()
	uc, store := newBundleUC()
	ctx := context.Background()
	v1 := found(t, "collector", "collector", "1.0.0", "huawei")
	tampered := found(t, "collector-modified", "collector", "1.0.0", "huawei")
	store.SetDiscoveries(v1, tampered)
	reg := func(rec *biz.DiscoveryRecord) error {
		_, _, err := uc.RegisterDiscovery(ctx, biz.DiscoveryRegistration{Group: rec.Group, FileName: rec.FileName, SHA256: rec.SHA256, Enabled: true})
		return err
	}
	if err := reg(v1); err != nil {
		t.Fatal(err)
	}
	list, err := uc.ListDiscoveries(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range list {
		switch d.FileName {
		case "collector":
			if d.Status != biz.DiscoveryRegistered {
				t.Errorf("registered file: %s", d.Status)
			}
		case "collector-modified":
			if d.Status != biz.DiscoveryInvalid || !strings.Contains(d.Problem, "same version 1.0.0") || d.BundleID == "" {
				t.Errorf("same-version file: status %s, problem %q, bundle %q", d.Status, d.Problem, d.BundleID)
			}
		}
	}
	if err := reg(tampered); !errors.Is(err, biz.ErrBundleInvalid) || !strings.Contains(err.Error(), "same version") {
		t.Fatalf("registering a same-version file with different content: %v", err)
	}
	audits := store.Audits()
	if len(audits) != 1 || audits[0].Action != "create" {
		t.Fatalf("a rejected registration must not be audited: %+v", audits)
	}
}
