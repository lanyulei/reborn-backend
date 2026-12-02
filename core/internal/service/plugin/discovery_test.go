package service

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	pluginv1 "github.com/lanyulei/reborn/backend/core/api/plugin/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/plugin"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/operator"
	"github.com/lanyulei/reborn/backend/kit/httpx"
	"github.com/lanyulei/reborn/backend/kit/pluginhost"

	"github.com/go-kratos/kratos/v3/errors"
)

// discovered 返回一条可登记的发现结果（cmdb 分组，清单里一个采集器）。
func discovered(t *testing.T, file, bundle, version string, plugins ...string) *biz.DiscoveryRecord {
	t.Helper()
	m := pluginhost.Manifest{Bundle: bundle, Group: pluginhost.GroupCMDB, Version: version}
	for _, name := range plugins {
		m.Plugins = append(m.Plugins, pluginhost.ManifestPlugin{Name: name, Title: "采集器 " + name, Models: []string{"host", "disk"}})
	}
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return &biz.DiscoveryRecord{
		Group: pluginhost.GroupCMDB, FileName: file, SHA256: digestOf(file), SizeBytes: 2048,
		Manifest: raw, InstanceIDs: []string{"cmdb@a", "cmdb@b"},
	}
}

func TestPluginBundleService_Discoveries(t *testing.T) {
	t.Parallel()
	svc, store := newBundleService(t)
	ctx := context.Background()

	signed := discovered(t, "collector-v1", "collector", "1.0.0", "huawei")
	signed.Signed, signed.Signature, signed.SignatureVerified = true, bytes.Repeat([]byte{3}, 64), true
	broken := discovered(t, "broken", "x", "1", "x")
	broken.Manifest, broken.ManifestError = nil, "manifest file not found"
	v2signed := discovered(t, "collector-v2s", "collector", "2.0.0", "huawei", "ucloud")
	v2signed.Signed, v2signed.Signature, v2signed.SignatureVerified = true, bytes.Repeat([]byte{4}, 64), true
	store.SetDiscoveries(signed, broken, discovered(t, "collector-v2", "collector", "2.0.0", "huawei", "ucloud"), v2signed)
	started := time.Date(2026, 11, 1, 8, 0, 0, 0, time.UTC)
	store.SetHosts(
		&biz.Host{InstanceID: "cmdb@a", Group: pluginhost.GroupCMDB, Isolation: "cgroup", SignatureRequired: true, StartTime: started, ReportTime: started.Add(time.Hour)},
		&biz.Host{InstanceID: "cmdb@b", Group: pluginhost.GroupCMDB, Isolation: "watchdog", Conflict: true, StartTime: started, ReportTime: started},
		&biz.Host{InstanceID: "notify@a", Group: pluginhost.GroupNotify, Stale: true, StartTime: started, ReportTime: started},
	)

	// 登记前：两份可登记的是 NEW，坏的是 INVALID 且不带清单。
	list, err := svc.ListDiscoveries(ctx, &pluginv1.ListDiscoveriesRequest{})
	if err != nil || len(list.GetItems()) != 4 {
		t.Fatalf("ListDiscoveries() = %d items, %v", len(list.GetItems()), err)
	}
	bad, v1, v2 := list.GetItems()[0], list.GetItems()[1], list.GetItems()[2]
	if bad.GetStatus() != pluginv1.PluginDiscoveryStatus_PLUGIN_DISCOVERY_STATUS_INVALID || bad.GetProblem() != "manifest file not found" || bad.GetManifest() != nil {
		t.Fatalf("ListDiscoveries() invalid item = %+v", bad)
	}
	if v1.GetStatus() != pluginv1.PluginDiscoveryStatus_PLUGIN_DISCOVERY_STATUS_NEW || v1.GetGroup() != pluginhost.GroupCMDB ||
		v1.GetFileName() != "collector-v1" || v1.GetSha256() != digestOf("collector-v1") || v1.GetSizeBytes() != 2048 ||
		v1.GetProblem() != "" || !v1.GetSigned() || !v1.GetSignatureVerified() || v1.GetHostTotal() != 2 ||
		!slices.Equal(v1.GetInstanceIds(), []string{"cmdb@a", "cmdb@b"}) || v1.GetBundleId() != "" {
		t.Fatalf("ListDiscoveries() new item = %+v", v1)
	}
	m := v1.GetManifest()
	if m.GetBundle() != "collector" || m.GetGroup() != pluginhost.GroupCMDB || m.GetVersion() != "1.0.0" || len(m.GetPlugins()) != 1 ||
		m.GetPlugins()[0].GetName() != "huawei" || m.GetPlugins()[0].GetTitle() != "采集器 huawei" ||
		!slices.Equal(m.GetPlugins()[0].GetModels(), []string{"host", "disk"}) {
		t.Fatalf("ListDiscoveries() manifest = %+v", m)
	}
	if v2.GetSigned() || v2.GetSignatureVerified() {
		t.Fatalf("ListDiscoveries() unsigned item = %+v", v2)
	}

	// 登记（新建）：缺省启用；限额 / 备注取自请求；摘要大写也认。
	reg, err := svc.RegisterDiscovery(ctx, &pluginv1.RegisterDiscoveryRequest{
		Group: pluginhost.GroupCMDB, FileName: "collector-v1", Sha256: strings.ToUpper(digestOf("collector-v1")),
		Limits: &pluginv1.PluginLimits{MemoryMb: 128}, Remark: "首次登记",
	})
	if err != nil || !reg.GetCreated() {
		t.Fatalf("RegisterDiscovery(create) = %+v, %v", reg, err)
	}
	b := reg.GetBundle()
	if b.GetName() != "collector" || b.GetVersion() != "1.0.0" || !b.GetEnabled() || b.GetLimits().GetMemoryMb() != 128 ||
		b.GetRemark() != "首次登记" || len(b.GetSignature()) != 64 || len(b.GetItems()) != 1 || b.GetItems()[0].GetName() != "huawei" {
		t.Fatalf("RegisterDiscovery(create) bundle = %+v", b)
	}

	// 登记后：v1 已登记、v2 可升级，都指向这个包。
	group := pluginhost.GroupCMDB
	list, err = svc.ListDiscoveries(ctx, &pluginv1.ListDiscoveriesRequest{Group: &group})
	if err != nil {
		t.Fatal(err)
	}
	v1, v2 = list.GetItems()[1], list.GetItems()[2]
	if v1.GetStatus() != pluginv1.PluginDiscoveryStatus_PLUGIN_DISCOVERY_STATUS_REGISTERED ||
		v2.GetStatus() != pluginv1.PluginDiscoveryStatus_PLUGIN_DISCOVERY_STATUS_UPGRADE {
		t.Fatalf("ListDiscoveries() statuses = %s / %s", v1.GetStatus(), v2.GetStatus())
	}
	for _, d := range []*pluginv1.PluginDiscovery{v1, v2} {
		if d.GetBundleId() != b.GetId() || d.GetCurrentVersion() != "1.0.0" || d.GetCurrentSha256() != digestOf("collector-v1") {
			t.Fatalf("ListDiscoveries() bundle link of %s = %+v", d.GetFileName(), d)
		}
	}

	// 已登记的包带签名：没有签名的升级文件不接受。
	off := false
	if _, err := svc.RegisterDiscovery(ctx, &pluginv1.RegisterDiscoveryRequest{
		Group: pluginhost.GroupCMDB, FileName: "collector-v2", Sha256: digestOf("collector-v2"), Enabled: &off,
	}); err == nil || !strings.Contains(err.Error(), "no signature") {
		t.Fatalf("RegisterDiscovery(unsigned upgrade) error = %v, want it refused", err)
	}
	// 升级：created = false，显式停用被忽略（只在新建时生效）。
	reg, err = svc.RegisterDiscovery(ctx, &pluginv1.RegisterDiscoveryRequest{
		Group: pluginhost.GroupCMDB, FileName: "collector-v2s", Sha256: digestOf("collector-v2s"), Enabled: &off,
	})
	if err != nil || reg.GetCreated() {
		t.Fatalf("RegisterDiscovery(upgrade) = %+v, %v", reg, err)
	}
	if u := reg.GetBundle(); u.GetId() != b.GetId() || u.GetVersion() != "2.0.0" || u.GetRevision() != 2 || !u.GetEnabled() ||
		len(u.GetSignature()) != 64 || len(u.GetItems()) != 2 || u.GetLimits().GetMemoryMb() != 128 {
		t.Fatalf("RegisterDiscovery(upgrade) bundle = %+v", u)
	}

	// 新建时显式停用生效。
	store.SetDiscoveries(discovered(t, "edge", "edge", "1", "edge_probe"))
	reg, err = svc.RegisterDiscovery(ctx, &pluginv1.RegisterDiscoveryRequest{
		Group: pluginhost.GroupCMDB, FileName: "edge", Sha256: digestOf("edge"), Enabled: &off,
	})
	if err != nil || !reg.GetCreated() || reg.GetBundle().GetEnabled() {
		t.Fatalf("RegisterDiscovery(create disabled) = %+v, %v", reg, err)
	}

	// 错误透传：找不到 404、未知分组 400。
	if _, err := svc.RegisterDiscovery(ctx, &pluginv1.RegisterDiscoveryRequest{
		Group: pluginhost.GroupCMDB, FileName: "nope", Sha256: testSHA256,
	}); !errors.Is(err, biz.ErrDiscoveryNotFound) {
		t.Fatalf("RegisterDiscovery(unknown) error = %v, want ErrDiscoveryNotFound", err)
	}
	unknown := "monitor"
	if _, err := svc.ListDiscoveries(ctx, &pluginv1.ListDiscoveriesRequest{Group: &unknown}); !errors.Is(err, biz.ErrBundleInvalid) {
		t.Fatalf("ListDiscoveries(unknown group) error = %v, want ErrBundleInvalid", err)
	}

	// 宿主实例：按分组、实例标识升序；字段逐项转换。
	hosts, err := svc.ListHosts(ctx, &pluginv1.ListHostsRequest{})
	if err != nil || len(hosts.GetItems()) != 3 {
		t.Fatalf("ListHosts() = %d items, %v", len(hosts.GetItems()), err)
	}
	a, bb, n := hosts.GetItems()[0], hosts.GetItems()[1], hosts.GetItems()[2]
	if a.GetInstanceId() != "cmdb@a" || a.GetGroup() != pluginhost.GroupCMDB || a.GetIsolation() != "cgroup" ||
		!a.GetSignatureRequired() || a.GetConflict() || a.GetStale() ||
		!a.GetStartTime().AsTime().Equal(started) || !a.GetReportTime().AsTime().Equal(started.Add(time.Hour)) {
		t.Fatalf("ListHosts() a = %+v", a)
	}
	if !bb.GetConflict() || bb.GetIsolation() != "watchdog" || n.GetInstanceId() != "notify@a" || !n.GetStale() {
		t.Fatalf("ListHosts() rest = %+v / %+v", bb, n)
	}
	notify := pluginhost.GroupNotify
	if hosts, err = svc.ListHosts(ctx, &pluginv1.ListHostsRequest{Group: &notify}); err != nil || len(hosts.GetItems()) != 1 {
		t.Fatalf("ListHosts(notify) = %d items, %v", len(hosts.GetItems()), err)
	}
	if _, err := svc.ListHosts(ctx, &pluginv1.ListHostsRequest{Group: &unknown}); !errors.Is(err, biz.ErrBundleInvalid) {
		t.Fatalf("ListHosts(unknown group) error = %v, want ErrBundleInvalid", err)
	}
}

func TestPluginBundleService_Audits(t *testing.T) {
	t.Parallel()
	svc, store := newBundleService(t)
	const actor = "018f3e1a-0000-7000-8000-0000000000aa"
	ctx := operator.WithID(context.Background(), actor)

	id := mustRegister(ctx, t, svc, store, "collector", nil).GetId()
	remark := "新备注"
	if _, err := svc.UpdateBundle(ctx, &pluginv1.UpdateBundleRequest{Id: id, Remark: &remark}); err != nil {
		t.Fatal(err)
	}
	mustRegister(ctx, t, svc, store, "other", nil)

	// 全部：倒序、分页；detail 转成 Struct。
	resp, err := svc.ListAudits(ctx, &pluginv1.ListAuditsRequest{Page: 1, PageSize: 2})
	if err != nil || resp.GetTotal() != 3 || len(resp.GetItems()) != 2 {
		t.Fatalf("ListAudits() = %d of %d, %v", len(resp.GetItems()), resp.GetTotal(), err)
	}
	if first := resp.GetItems()[0]; first.GetAction() != biz.AuditCreate || first.GetBundleName() != "other" {
		t.Fatalf("ListAudits() first = %+v", first)
	}
	upd := resp.GetItems()[1]
	if upd.GetAction() != biz.AuditUpdate || upd.GetBundleId() != id || upd.GetGroup() != pluginhost.GroupCMDB ||
		upd.GetBundleName() != "collector" || upd.GetOperatorId() != actor || upd.GetId() == "" || !upd.GetCreateTime().IsValid() {
		t.Fatalf("ListAudits() update item = %+v", upd)
	}
	if changed := upd.GetDetail().GetFields()["changed"].GetListValue().GetValues(); len(changed) != 1 || changed[0].GetStringValue() != "remark" {
		t.Fatalf("ListAudits() update detail = %v", upd.GetDetail())
	}

	// 按插件包过滤：create 的 detail 带版本 / 摘要 / 文件名 / 插件名。
	resp, err = svc.ListAudits(ctx, &pluginv1.ListAuditsRequest{Page: 1, PageSize: 10, BundleId: &id})
	if err != nil || resp.GetTotal() != 2 || len(resp.GetItems()) != 2 || resp.GetItems()[1].GetAction() != biz.AuditCreate {
		t.Fatalf("ListAudits(bundle) = %+v, %v", resp, err)
	}
	fields := resp.GetItems()[1].GetDetail().GetFields()
	if fields["version"].GetStringValue() != "1.0.0" || fields["sha256"].GetStringValue() != digestOf(bundleFile("collector")) ||
		fields["file_name"].GetStringValue() != "collector-linux-amd64" ||
		fields["plugins"].GetListValue().GetValues()[0].GetStringValue() != "collector_cloud" {
		t.Fatalf("ListAudits(bundle) create detail = %v", fields)
	}
}

// TestPluginDiscoveryRequests_BoundaryValidation 新接口的边界校验规则。
func TestPluginDiscoveryRequests_BoundaryValidation(t *testing.T) {
	t.Parallel()
	const id = "018f3e1a-0304-7000-8000-0000000000c1"
	group, empty, bad := pluginhost.GroupCMDB, "", "nope"
	register := func(fn func(r *pluginv1.RegisterDiscoveryRequest)) *pluginv1.RegisterDiscoveryRequest {
		r := &pluginv1.RegisterDiscoveryRequest{Group: pluginhost.GroupCMDB, FileName: "collector-linux-amd64", Sha256: strings.ToUpper(testSHA256)}
		fn(r)
		return r
	}
	valid := []any{
		register(func(*pluginv1.RegisterDiscoveryRequest) {}),
		register(func(r *pluginv1.RegisterDiscoveryRequest) {
			r.Limits, r.Remark = &pluginv1.PluginLimits{Cpus: 0.5}, "r"
		}),
		&pluginv1.ListDiscoveriesRequest{},
		&pluginv1.ListDiscoveriesRequest{Group: &group},
		&pluginv1.ListHostsRequest{},
		&pluginv1.ListHostsRequest{Group: &group},
		&pluginv1.ListAuditsRequest{Page: 1, PageSize: 100},
		&pluginv1.ListAuditsRequest{Page: 1, PageSize: 10, BundleId: ptrTo(id)},
	}
	for i, msg := range valid {
		if err := httpx.ProtoValidate(msg); err != nil {
			t.Errorf("valid[%d] %T rejected: %v", i, msg, err)
		}
	}
	invalid := map[string]any{
		"register empty group":     register(func(r *pluginv1.RegisterDiscoveryRequest) { r.Group = "" }),
		"register file with path":  register(func(r *pluginv1.RegisterDiscoveryRequest) { r.FileName = "bin/x" }),
		"register short sha256":    register(func(r *pluginv1.RegisterDiscoveryRequest) { r.Sha256 = "abc" }),
		"register negative limit":  register(func(r *pluginv1.RegisterDiscoveryRequest) { r.Limits = &pluginv1.PluginLimits{Pids: -1} }),
		"register remark too long": register(func(r *pluginv1.RegisterDiscoveryRequest) { r.Remark = strings.Repeat("r", 256) }),
		"discoveries empty group":  &pluginv1.ListDiscoveriesRequest{Group: &empty},
		"hosts empty group":        &pluginv1.ListHostsRequest{Group: &empty},
		"audits page zero":         &pluginv1.ListAuditsRequest{PageSize: 10},
		"audits page size over":    &pluginv1.ListAuditsRequest{Page: 1, PageSize: 101},
		"audits bad bundle id":     &pluginv1.ListAuditsRequest{Page: 1, PageSize: 10, BundleId: &bad},
	}
	for name, msg := range invalid {
		if err := httpx.ProtoValidate(msg); err == nil {
			t.Errorf("%s: %T accepted, want rejected", name, msg)
		}
	}
}

func ptrTo[T any](v T) *T { return &v }
