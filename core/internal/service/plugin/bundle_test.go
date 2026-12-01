package service

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	pluginv1 "github.com/lanyulei/reborn/backend/core/api/plugin/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/plugin"
	"github.com/lanyulei/reborn/backend/core/internal/testfake"
	"github.com/lanyulei/reborn/backend/kit/httpx"
	"github.com/lanyulei/reborn/backend/kit/plugin"
	"github.com/lanyulei/reborn/backend/kit/pluginhost"

	"github.com/go-kratos/kratos/v3/errors"
)

// testSHA256 是合法的小写十六进制摘要。
var testSHA256 = strings.Repeat("ab", 32)

// digestOf 由名字派生一个合法的小写十六进制摘要：同一摘要只能登记在一个插件包下，
// 各测试包因此各用各的。
func digestOf(name string) string {
	sum := sha256.Sum256([]byte(name))
	return hex.EncodeToString(sum[:])
}

// newBundleService 组装插件包 service（内存仓储，无引用检查器）。
func newBundleService(t *testing.T) (*PluginBundleService, *testfake.PluginStore) {
	t.Helper()
	store := testfake.NewPluginStore()
	return NewPluginBundleService(biz.NewBundleUsecase(store, nil)), store
}

// bundleFile 测试包 name 对应的可执行文件名。
func bundleFile(name string) string { return name + "-linux-amd64" }

// registerRequest 返回登记测试包 name 的请求：摘要大写（落库前转小写），带限额与备注。
func registerRequest(name string) *pluginv1.RegisterDiscoveryRequest {
	return &pluginv1.RegisterDiscoveryRequest{
		Group:    pluginhost.GroupCMDB,
		FileName: bundleFile(name),
		Sha256:   strings.ToUpper(digestOf(bundleFile(name))),
		Limits:   &pluginv1.PluginLimits{MemoryMb: 128, Cpus: 0.5, Pids: 64, MaxConcurrency: 8, CallTimeoutMs: 5000, IdleTimeoutS: 600, MaxResponseMb: 8},
		Remark:   "测试包",
	}
}

// registerBundle 登记一个 cmdb 分组的测试包（版本 1.0.0，一个采集器 <name>_cloud）。接口没有手工
// 录入的入口，插件包只能来自宿主发现的文件：先在内存仓储里预置发现结果，再走 RegisterDiscovery。
// 预置会整组替换此前的发现结果；tweak 可在登记前调整发现结果与请求。
func registerBundle(ctx context.Context, t *testing.T, svc *PluginBundleService, store *testfake.PluginStore, name string,
	tweak func(rec *biz.DiscoveryRecord, req *pluginv1.RegisterDiscoveryRequest),
) (*pluginv1.RegisterDiscoveryResponse, error) {
	t.Helper()
	rec, req := discovered(t, bundleFile(name), name, "1.0.0", name+"_cloud"), registerRequest(name)
	if tweak != nil {
		tweak(rec, req)
	}
	store.SetDiscoveries(rec)
	return svc.RegisterDiscovery(ctx, req)
}

// mustRegister 同 registerBundle，失败即终止；返回新建的插件包。
func mustRegister(ctx context.Context, t *testing.T, svc *PluginBundleService, store *testfake.PluginStore, name string,
	tweak func(rec *biz.DiscoveryRecord, req *pluginv1.RegisterDiscoveryRequest),
) *pluginv1.PluginBundle {
	t.Helper()
	resp, err := registerBundle(ctx, t, svc, store, name, tweak)
	if err != nil || !resp.GetCreated() {
		t.Fatalf("register bundle %s = %+v, %v", name, resp, err)
	}
	return resp.GetBundle()
}

// notifyManifest 返回 notify 分组的清单原文（一个插件，不声明资源类型）。
func notifyManifest(t *testing.T, bundle, plugin string) []byte {
	t.Helper()
	raw, err := json.Marshal(pluginhost.Manifest{
		Bundle: bundle, Group: pluginhost.GroupNotify, Version: "1",
		Plugins: []pluginhost.ManifestPlugin{{Name: plugin}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestPluginBundleService_RegisterRoundtrip(t *testing.T) {
	t.Parallel()
	svc, store := newBundleService(t)
	ctx := context.Background()

	b := mustRegister(ctx, t, svc, store, "collector", nil)
	// 缺省启用；摘要转小写；计数初值。
	if b.GetId() == "" || !b.GetEnabled() || b.GetSha256() != digestOf(bundleFile("collector")) || b.GetRevision() != 1 || b.GetRestartSeq() != 0 {
		t.Fatalf("RegisterDiscovery() = %+v", b)
	}
	if b.GetGroup() != pluginhost.GroupCMDB || b.GetName() != "collector" || b.GetVersion() != "1.0.0" ||
		b.GetFileName() != "collector-linux-amd64" || b.GetRemark() != "测试包" || len(b.GetSignature()) != 0 {
		t.Fatalf("RegisterDiscovery() fields = %+v", b)
	}
	if len(b.GetItems()) != 1 || b.GetItems()[0].GetName() != "collector_cloud" || b.GetItems()[0].GetTitle() != "采集器 collector_cloud" ||
		!slices.Equal(b.GetItems()[0].GetModels(), []string{"host", "disk"}) {
		t.Fatalf("RegisterDiscovery() items = %+v", b.GetItems())
	}
	l := b.GetLimits()
	if l.GetMemoryMb() != 128 || l.GetCpus() != 0.5 || l.GetPids() != 64 || l.GetMaxConcurrency() != 8 ||
		l.GetCallTimeoutMs() != 5000 || l.GetIdleTimeoutS() != 600 || l.GetMaxResponseMb() != 8 {
		t.Fatalf("RegisterDiscovery() limits = %+v", l)
	}
	if !b.GetCreateTime().IsValid() || !b.GetUpdateTime().IsValid() {
		t.Fatalf("RegisterDiscovery() timestamps = %v / %v", b.GetCreateTime(), b.GetUpdateTime())
	}

	// 显式停用 + 签名（取自发现结果）；不传 limits = 全部零值。
	off := false
	signed := mustRegister(ctx, t, svc, store, "signed", func(rec *biz.DiscoveryRecord, req *pluginv1.RegisterDiscoveryRequest) {
		rec.Signed, rec.Signature = true, bytes.Repeat([]byte{1}, 64)
		req.Enabled, req.Limits = &off, nil
	})
	if signed.GetEnabled() || len(signed.GetSignature()) != 64 || signed.GetLimits().GetMemoryMb() != 0 {
		t.Fatalf("RegisterDiscovery(disabled) = %+v", signed)
	}

	// 错误透传：包名已在别的分组登记 409、插件名被别的包占用 409、未知分组 400。
	store.SetDiscoveries(&biz.DiscoveryRecord{
		Group: pluginhost.GroupNotify, FileName: "collector-notify", SHA256: digestOf("collector-notify"),
		Manifest: notifyManifest(t, "collector", "collector_sms"), InstanceIDs: []string{"notify@a"},
	})
	if _, err := svc.RegisterDiscovery(ctx, &pluginv1.RegisterDiscoveryRequest{
		Group: pluginhost.GroupNotify, FileName: "collector-notify", Sha256: digestOf("collector-notify"),
	}); !errors.Is(err, biz.ErrBundleNameExists) {
		t.Fatalf("RegisterDiscovery(dup name) error = %v, want ErrBundleNameExists", err)
	}
	if _, err := registerBundle(ctx, t, svc, store, "other", func(rec *biz.DiscoveryRecord, _ *pluginv1.RegisterDiscoveryRequest) {
		rec.Manifest = discovered(t, bundleFile("other"), "other", "1.0.0", "collector_cloud").Manifest
	}); !errors.Is(err, biz.ErrItemNameExists) {
		t.Fatalf("RegisterDiscovery(dup item) error = %v, want ErrItemNameExists", err)
	}
	if _, err := registerBundle(ctx, t, svc, store, "bad", func(_ *biz.DiscoveryRecord, req *pluginv1.RegisterDiscoveryRequest) {
		req.Group = "monitor"
	}); !errors.Is(err, biz.ErrBundleInvalid) {
		t.Fatalf("RegisterDiscovery(bad group) error = %v, want ErrBundleInvalid", err)
	}
}

// 接口只能改限额与备注：登记信息（版本 / 文件名 / 摘要 / 签名 / 插件清单）原样不动。
func TestPluginBundleService_UpdatePresence(t *testing.T) {
	t.Parallel()
	svc, store := newBundleService(t)
	ctx := context.Background()

	id := mustRegister(ctx, t, svc, store, "collector", func(rec *biz.DiscoveryRecord, _ *pluginv1.RegisterDiscoveryRequest) {
		rec.Signed, rec.Signature = true, bytes.Repeat([]byte{1}, 64)
	}).GetId()
	// specUntouched 登记信息仍是发现的那份文件。
	specUntouched := func(b *pluginv1.PluginBundle) bool {
		return b.GetVersion() == "1.0.0" && b.GetFileName() == bundleFile("collector") && b.GetSha256() == digestOf(bundleFile("collector")) &&
			len(b.GetSignature()) == 64 && len(b.GetItems()) == 1 && b.GetItems()[0].GetName() == "collector_cloud"
	}

	// 只传备注：其余字段原样、revision 不变。
	remark := "新备注"
	resp, err := svc.UpdateBundle(ctx, &pluginv1.UpdateBundleRequest{Id: id, Remark: &remark})
	if err != nil {
		t.Fatalf("UpdateBundle(remark) error = %v", err)
	}
	b := resp.GetBundle()
	if b.GetRemark() != remark || b.GetRevision() != 1 || !specUntouched(b) || b.GetLimits().GetMemoryMb() != 128 {
		t.Fatalf("UpdateBundle(remark) = %+v", b)
	}

	// 限额整组替换（规格变化 → revision +1）；备注不传不动。
	resp, err = svc.UpdateBundle(ctx, &pluginv1.UpdateBundleRequest{Id: id, Limits: &pluginv1.PluginLimits{MaxConcurrency: 4}})
	if err != nil {
		t.Fatalf("UpdateBundle(limits) error = %v", err)
	}
	b = resp.GetBundle()
	if b.GetRevision() != 2 || b.GetLimits().GetMaxConcurrency() != 4 || b.GetLimits().GetMemoryMb() != 0 ||
		b.GetRemark() != remark || !specUntouched(b) {
		t.Fatalf("UpdateBundle(limits) = %+v", b)
	}

	// 同样的限额再传一次：规格没变，revision 不动。
	resp, err = svc.UpdateBundle(ctx, &pluginv1.UpdateBundleRequest{Id: id, Limits: &pluginv1.PluginLimits{MaxConcurrency: 4}})
	if err != nil || resp.GetBundle().GetRevision() != 2 {
		t.Fatalf("UpdateBundle(same limits) = %+v, %v", resp.GetBundle(), err)
	}

	// 两个一起传。
	both := "再改"
	resp, err = svc.UpdateBundle(ctx, &pluginv1.UpdateBundleRequest{Id: id, Remark: &both, Limits: &pluginv1.PluginLimits{MemoryMb: 64}})
	if err != nil {
		t.Fatalf("UpdateBundle(both) error = %v", err)
	}
	b = resp.GetBundle()
	if b.GetRevision() != 3 || b.GetRemark() != both || b.GetLimits().GetMemoryMb() != 64 || b.GetLimits().GetMaxConcurrency() != 0 || !specUntouched(b) {
		t.Fatalf("UpdateBundle(both) = %+v", b)
	}

	// 错误透传：限额越界 400（不落库）、不存在 404。
	if _, err := svc.UpdateBundle(ctx, &pluginv1.UpdateBundleRequest{Id: id, Limits: &pluginv1.PluginLimits{MemoryMb: 1}}); !errors.Is(err, biz.ErrBundleInvalid) {
		t.Fatalf("UpdateBundle(bad limits) error = %v, want ErrBundleInvalid", err)
	}
	if got, err := svc.GetBundle(ctx, &pluginv1.GetBundleRequest{Id: id}); err != nil || got.GetBundle().GetRevision() != 3 || got.GetBundle().GetLimits().GetMemoryMb() != 64 {
		t.Fatalf("GetBundle(after rejected update) = %+v, %v", got.GetBundle(), err)
	}
	if _, err := svc.UpdateBundle(ctx, &pluginv1.UpdateBundleRequest{Id: "018f3e1a-ffff-7000-8000-000000000001", Remark: &remark}); !errors.Is(err, biz.ErrBundleNotFound) {
		t.Fatalf("UpdateBundle(missing) error = %v, want ErrBundleNotFound", err)
	}
}

func TestPluginBundleService_LifecycleAndRead(t *testing.T) {
	t.Parallel()
	svc, store := newBundleService(t)
	ctx := context.Background()

	id := mustRegister(ctx, t, svc, store, "collector", nil).GetId()

	restarted, err := svc.RestartBundle(ctx, &pluginv1.RestartBundleRequest{Id: id})
	if err != nil || restarted.GetBundle().GetRestartSeq() != 1 || restarted.GetBundle().GetRevision() != 1 {
		t.Fatalf("RestartBundle() = %+v, %v", restarted.GetBundle(), err)
	}
	toggled, err := svc.SetBundleEnabled(ctx, &pluginv1.SetBundleEnabledRequest{Id: id, Enabled: false})
	if err != nil || toggled.GetBundle().GetEnabled() || toggled.GetBundle().GetRevision() != 1 {
		t.Fatalf("SetBundleEnabled(false) = %+v, %v", toggled.GetBundle(), err)
	}
	if _, err := svc.RestartBundle(ctx, &pluginv1.RestartBundleRequest{Id: id}); !errors.Is(err, biz.ErrBundleDisabled) {
		t.Fatalf("RestartBundle(disabled) error = %v, want ErrBundleDisabled", err)
	}

	// 详情：实例状态转换 + 汇总。包此刻已停用：状态为 disabled 的实例没加载过（revision 0）
	// 属正常，计入在线数、不计入异常数，in_sync 仍如实为 false。
	reported := time.Now().UTC().Truncate(time.Second)
	store.SetInstances(id,
		&biz.Instance{InstanceID: "cmdb@b", Revision: 0, Version: "", State: pluginhost.StateFailed, Isolation: "watchdog", LastError: "digest mismatch", ReportTime: reported},
		&biz.Instance{InstanceID: "cmdb@a", Revision: 1, Version: "1.0.0", State: "running", Isolation: "cgroup", PID: 4242, Starts: 3, MemoryBytes: 1 << 20, ReportTime: reported},
		&biz.Instance{InstanceID: "cmdb@d", Revision: 0, State: plugin.StateDisabled, ReportTime: reported},
		&biz.Instance{InstanceID: "cmdb@z", Revision: 1, State: "running", ReportTime: reported.Add(-time.Hour), Stale: true},
	)
	got, err := svc.GetBundle(ctx, &pluginv1.GetBundleRequest{Id: id})
	if err != nil {
		t.Fatalf("GetBundle() error = %v", err)
	}
	if got.GetBundle().GetInstanceTotal() != 3 || got.GetBundle().GetInstanceFailed() != 1 || len(got.GetInstances()) != 4 {
		t.Fatalf("GetBundle() summary = %d/%d with %d instances", got.GetBundle().GetInstanceTotal(), got.GetBundle().GetInstanceFailed(), len(got.GetInstances()))
	}
	a, b, d, z := got.GetInstances()[0], got.GetInstances()[1], got.GetInstances()[2], got.GetInstances()[3]
	if a.GetInstanceId() != "cmdb@a" || a.GetRevision() != 1 || a.GetVersion() != "1.0.0" || a.GetState() != "running" ||
		a.GetIsolation() != "cgroup" || a.GetPid() != 4242 || a.GetStarts() != 3 || a.GetMemoryBytes() != 1<<20 ||
		!a.GetReportTime().AsTime().Equal(reported) || a.GetStale() || !a.GetInSync() {
		t.Fatalf("GetBundle() instance a = %+v", a)
	}
	if b.GetState() != pluginhost.StateFailed || b.GetLastError() != "digest mismatch" || b.GetInSync() || b.GetStale() {
		t.Fatalf("GetBundle() instance b = %+v", b)
	}
	if d.GetInstanceId() != "cmdb@d" || d.GetState() != plugin.StateDisabled || d.GetRevision() != 0 || d.GetInSync() || d.GetStale() {
		t.Fatalf("GetBundle() instance d = %+v", d)
	}
	if !z.GetStale() || !z.GetInSync() {
		t.Fatalf("GetBundle() instance z = %+v", z)
	}

	// 列表：分组 / 关键字过滤，带汇总；未知分组 400。
	store.SetDiscoveries(&biz.DiscoveryRecord{
		Group: pluginhost.GroupNotify, FileName: "sms", SHA256: testSHA256,
		Manifest: notifyManifest(t, "sms", "sms_gateway"), InstanceIDs: []string{"notify@a"},
	})
	if _, err := svc.RegisterDiscovery(ctx, &pluginv1.RegisterDiscoveryRequest{Group: pluginhost.GroupNotify, FileName: "sms", Sha256: testSHA256}); err != nil {
		t.Fatalf("RegisterDiscovery(notify) error = %v", err)
	}
	group, keyword, unknown := pluginhost.GroupCMDB, "测试", "monitor"
	list, err := svc.ListBundles(ctx, &pluginv1.ListBundlesRequest{Page: 1, PageSize: 10, Group: &group, Keyword: &keyword})
	if err != nil || list.GetTotal() != 1 || len(list.GetItems()) != 1 || list.GetItems()[0].GetId() != id ||
		list.GetItems()[0].GetInstanceTotal() != 3 || list.GetItems()[0].GetInstanceFailed() != 1 {
		t.Fatalf("ListBundles(filtered) = %+v, %v", list, err)
	}
	if list, err = svc.ListBundles(ctx, &pluginv1.ListBundlesRequest{Page: 1, PageSize: 10}); err != nil || list.GetTotal() != 2 {
		t.Fatalf("ListBundles(all) = %+v, %v", list, err)
	}
	if _, err := svc.ListBundles(ctx, &pluginv1.ListBundlesRequest{Page: 1, PageSize: 10, Group: &unknown}); !errors.Is(err, biz.ErrBundleInvalid) {
		t.Fatalf("ListBundles(unknown group) error = %v, want ErrBundleInvalid", err)
	}

	// 删除：再读 404。
	if _, err := svc.DeleteBundle(ctx, &pluginv1.DeleteBundleRequest{Id: id}); err != nil {
		t.Fatalf("DeleteBundle() error = %v", err)
	}
	if _, err := svc.GetBundle(ctx, &pluginv1.GetBundleRequest{Id: id}); !errors.Is(err, biz.ErrBundleNotFound) {
		t.Fatalf("GetBundle(deleted) error = %v, want ErrBundleNotFound", err)
	}
	if _, err := svc.DeleteBundle(ctx, &pluginv1.DeleteBundleRequest{Id: id}); !errors.Is(err, biz.ErrBundleNotFound) {
		t.Fatalf("DeleteBundle(twice) error = %v, want ErrBundleNotFound", err)
	}
}

// TestPluginBundleRequests_BoundaryValidation 边界校验规则（含更新请求的 CEL 表达式）能被
// protovalidate 编译并按预期放行 / 拒绝——与 HTTP 中间件用的是同一个钩子。
func TestPluginBundleRequests_BoundaryValidation(t *testing.T) {
	t.Parallel()
	const id = "018f3e1a-0304-7000-8000-0000000000c1"
	remark, empty, long := "r", "", strings.Repeat("r", 256)
	valid := []any{
		&pluginv1.UpdateBundleRequest{Id: id, Remark: &remark},
		&pluginv1.UpdateBundleRequest{Id: id, Remark: &empty}, // 显式清空备注也算「传了」
		&pluginv1.UpdateBundleRequest{Id: id, Limits: &pluginv1.PluginLimits{}},
		&pluginv1.UpdateBundleRequest{Id: id, Limits: &pluginv1.PluginLimits{MemoryMb: 64}, Remark: &remark},
		&pluginv1.SetBundleEnabledRequest{Id: id},
		&pluginv1.ListBundlesRequest{Page: 1, PageSize: 100},
	}
	for i, msg := range valid {
		if err := httpx.ProtoValidate(msg); err != nil {
			t.Errorf("valid[%d] %T rejected: %v", i, msg, err)
		}
	}

	invalid := map[string]any{
		"update without fields":   &pluginv1.UpdateBundleRequest{Id: id},
		"update bad id":           &pluginv1.UpdateBundleRequest{Id: "nope", Remark: &remark},
		"update negative limit":   &pluginv1.UpdateBundleRequest{Id: id, Limits: &pluginv1.PluginLimits{MemoryMb: -1}},
		"update remark too long":  &pluginv1.UpdateBundleRequest{Id: id, Remark: &long},
		"list page size over cap": &pluginv1.ListBundlesRequest{Page: 1, PageSize: 101},
		"get bad id":              &pluginv1.GetBundleRequest{Id: "x"},
	}
	for name, msg := range invalid {
		if err := httpx.ProtoValidate(msg); err == nil {
			t.Errorf("%s: %T accepted, want rejected", name, msg)
		}
	}
}

// 更新请求里不再有登记信息字段：手工改版本 / 文件名 / 摘要 / 签名 / 插件清单在接口层面就不存在。
func TestUpdateBundleRequest_SpecFieldsRemoved(t *testing.T) {
	t.Parallel()
	fields := (&pluginv1.UpdateBundleRequest{}).ProtoReflect().Descriptor().Fields()
	var names []string
	for i := range fields.Len() {
		names = append(names, string(fields.Get(i).Name()))
	}
	if !slices.Equal(names, []string{"id", "limits", "remark"}) {
		t.Fatalf("UpdateBundleRequest fields = %v, want [id limits remark]", names)
	}
}
