package pluginhost

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/plugin"
	"github.com/lanyulei/reborn/backend/kit/plugin/host"
)

// testManifest 测试插件自报的清单。
var testManifest = Manifest{
	Bundle: "alpha_pack", Group: GroupCMDB, Version: "1",
	Plugins: []ManifestPlugin{{Name: "alpha", Title: "测试采集器", Models: []string{"cloud_host"}}},
}

// 测试二进制自身充当插件：plugin.Serve 只在被管理器拉起时才会服务，其余情况立即返回 ErrNotLaunchedByHost。
func TestMain(m *testing.M) {
	err := plugin.Serve(map[string]plugin.Handler{
		"alpha": func(_ context.Context, method string, req []byte) ([]byte, error) {
			if method == "pid" {
				return []byte(strconv.Itoa(os.Getpid())), nil
			}
			return req, nil
		},
	}, plugin.WithMeta(testManifest))
	if !errors.Is(err, plugin.ErrNotLaunchedByHost) {
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// fakeStore 内存里的登记表。
type fakeStore struct {
	mu      sync.Mutex
	desired []Bundle
	err     error
	reports map[string]InstanceState // 包 ID → 最近一次上报
	iso     host.Isolation

	stateWrites  int
	foundWrites  int
	heartbeats   []HostInfo
	conflict     bool
	heartbeatErr error
	found        []Discovery
}

func (s *fakeStore) Desired(context.Context, string) ([]Bundle, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Bundle(nil), s.desired...), s.err
}

func (s *fakeStore) Report(_ context.Context, _, _ string, iso host.Isolation, states []InstanceState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stateWrites++
	s.iso = iso
	s.reports = make(map[string]InstanceState, len(states))
	for _, st := range states {
		s.reports[st.BundleID] = st
	}
	return nil
}

func (s *fakeStore) Heartbeat(_ context.Context, info HostInfo) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.heartbeats = append(s.heartbeats, info)
	return s.conflict, s.heartbeatErr
}

func (s *fakeStore) ReportDiscoveries(_ context.Context, _, _ string, found []Discovery) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.foundWrites++
	s.found = found
	return nil
}

// writes 状态与发现结果各被写了多少次。
func (s *fakeStore) writes() [2]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return [2]int{s.stateWrites, s.foundWrites}
}

func (s *fakeStore) discoveries() []Discovery {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.found
}

func (s *fakeStore) set(bundles ...Bundle) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.desired = bundles
}

func (s *fakeStore) report(t *testing.T, id string) InstanceState {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.reports[id]
	if !ok {
		t.Fatalf("no report for bundle %s: %+v", id, s.reports)
	}
	return st
}

type fixture struct {
	t      *testing.T
	host   *Host
	store  *fakeStore
	m      *host.Manager
	srcDir string
	sum    string
	clock  time.Time
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	// t.TempDir 在 macOS 上太长，放不下 unix socket 路径。
	root, err := os.MkdirTemp("/tmp", "ph")
	if err != nil {
		t.Fatal(err)
	}
	srcDir := filepath.Join(root, "src")
	if err := os.Mkdir(srcDir, 0o700); err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.DiscardHandler)
	m, err := host.NewManager(host.Options{Dir: filepath.Join(root, "work"), Logger: log})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = m.Close(context.Background())
		_ = os.RemoveAll(root)
	})
	f := &fixture{t: t, store: &fakeStore{}, m: m, srcDir: srcDir, clock: time.Now()}
	f.sum = f.install("alpha_v1")
	f.host, err = New(Options{Group: GroupCMDB, InstanceID: "test@host", SourceDir: srcDir, Manager: m, Store: f.store, Logger: log})
	if err != nil {
		t.Fatal(err)
	}
	f.host.now = func() time.Time { return f.clock }
	return f
}

// install 把测试二进制复制成插件目录里的 name，返回它的 SHA-256。
func (f *fixture) install(name string) string {
	f.t.Helper()
	src, err := os.Open(os.Args[0]) //nolint:gosec // 测试二进制自身
	if err != nil {
		f.t.Fatal(err)
	}
	defer func() { _ = src.Close() }()
	dst, err := os.OpenFile(filepath.Join(f.srcDir, name), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o700) //nolint:gosec // 测试自己的临时目录
	if err != nil {
		f.t.Fatal(err)
	}
	defer func() { _ = dst.Close() }()
	h := sha256.New()
	if _, err := io.Copy(io.MultiWriter(dst, h), src); err != nil {
		f.t.Fatal(err)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func (f *fixture) bundle() Bundle {
	return Bundle{
		ID: "id-1", Name: "alpha_pack", Version: "1", FileName: "alpha_v1", SHA256: f.sum,
		Items: testManifest.Plugins, Enabled: true, Revision: 1,
	}
}

func (f *fixture) sync(wantChanges int) {
	f.t.Helper()
	n, err := f.host.Sync(context.Background())
	if err != nil {
		f.t.Fatalf("sync: %v", err)
	}
	if n != wantChanges {
		f.t.Fatalf("sync applied %d changes, want %d", n, wantChanges)
	}
}

func (f *fixture) pid() string {
	f.t.Helper()
	out, err := f.host.Call(context.Background(), "alpha", "pid", nil)
	if err != nil {
		f.t.Fatalf("call: %v", err)
	}
	return string(out)
}

func TestSyncLoadsAndReports(t *testing.T) {
	f := newFixture(t)
	f.store.set(f.bundle())
	f.sync(1)
	// 加载时拉起进程核对清单，通过之后预检进程即停掉：进程在首次调用时才常驻。
	if st := f.store.report(t, "id-1"); st.State != host.StateStopped || st.Starts != 0 || st.Revision != 1 || st.Version != "1" || st.LastError != "" {
		t.Fatalf("report after load = %+v", st)
	}
	if f.store.iso != host.IsolationWatchdog {
		t.Fatalf("reported isolation = %q", f.store.iso)
	}
	_ = f.pid()
	f.sync(0) // 没有变化：不重复加载
	if st := f.store.report(t, "id-1"); st.State != host.StateRunning || st.PID == 0 || st.Starts != 1 {
		t.Fatalf("report while running = %+v", st)
	}
}

func TestLoadFailureIsRetriedWithBackoff(t *testing.T) {
	f := newFixture(t)
	b := f.bundle()
	b.FileName = "not_there_yet"
	f.store.set(b)
	f.sync(0)
	st := f.store.report(t, "id-1")
	if st.State != StateFailed || st.Revision != 0 || !strings.Contains(st.LastError, "open binary") {
		t.Fatalf("report after failed load = %+v", st)
	}
	if _, err := f.host.Call(context.Background(), "alpha", "echo", nil); !errors.Is(err, plugin.ErrNotFound) {
		t.Fatalf("call to a bundle that never loaded: %v", err)
	}

	// 文件到位了，但退避期内不重试。
	f.install("not_there_yet")
	f.sync(0)
	if st := f.store.report(t, "id-1"); st.State != StateFailed {
		t.Fatalf("retried before the backoff elapsed: %+v", st)
	}
	f.clock = f.clock.Add(loadRetryBase)
	f.sync(1)
	if st := f.store.report(t, "id-1"); st.State != host.StateStopped || st.Revision != 1 || st.LastError != "" {
		t.Fatalf("report after retry = %+v", st)
	}
}

func TestNewRevisionIsTriedImmediatelyDespiteBackoff(t *testing.T) {
	f := newFixture(t)
	b := f.bundle()
	b.SHA256 = strings.Repeat("0", 64)
	f.store.set(b)
	f.sync(0)
	// 管理面改正了摘要（规格版本 +1）：不等上一个版本的退避期。
	b.SHA256, b.Revision = f.sum, 2
	f.store.set(b)
	f.sync(1)
	if st := f.store.report(t, "id-1"); st.Revision != 2 || st.LastError != "" {
		t.Fatalf("report = %+v", st)
	}
}

func TestBadUpgradeKeepsRunningRevision(t *testing.T) {
	f := newFixture(t)
	f.store.set(f.bundle())
	f.sync(1)
	before := f.pid()

	bad := f.bundle()
	bad.Revision, bad.SHA256 = 2, strings.Repeat("0", 64)
	f.store.set(bad)
	f.sync(0)
	st := f.store.report(t, "id-1")
	if st.State != host.StateRunning || st.Revision != 1 || st.Version != "1" || !strings.Contains(st.LastError, "sha256 mismatch") {
		t.Fatalf("report after a bad upgrade = %+v", st)
	}
	if got := f.pid(); got != before {
		t.Fatalf("running process was disturbed by a bad upgrade: %s → %s", before, got)
	}

	// 改正后热替换：换了进程，版本号更新。
	good := f.bundle()
	good.Revision, good.FileName = 3, "alpha_v3"
	good.SHA256 = f.install("alpha_v3")
	f.store.set(good)
	f.sync(1)
	if got := f.pid(); got == before {
		t.Fatal("process not replaced by the upgrade")
	}
	if st := f.store.report(t, "id-1"); st.Revision != 3 || st.LastError != "" {
		t.Fatalf("report after upgrade = %+v", st)
	}
}

func TestEnableDisableAndRestart(t *testing.T) {
	f := newFixture(t)
	b := f.bundle()
	b.RestartSeq = 7 // 首次见到时的重启序号只是基线，不触发重启
	f.store.set(b)
	f.sync(1)
	first := f.pid()
	f.sync(0)
	if st := f.store.report(t, "id-1"); st.Starts != 1 {
		t.Fatalf("baseline restart_seq must not restart: %+v", st)
	}

	b.Enabled = false
	f.store.set(b)
	f.sync(1)
	if _, err := f.host.Call(context.Background(), "alpha", "echo", nil); !errors.Is(err, plugin.ErrDisabled) {
		t.Fatalf("call to a disabled bundle: %v", err)
	}
	if st := f.store.report(t, "id-1"); st.State != host.StateDisabled {
		t.Fatalf("report while disabled = %+v", st)
	}
	// 停用期间的重启请求不执行，也不留到启用之后。
	b.RestartSeq = 8
	f.store.set(b)
	f.sync(0)
	b.Enabled = true
	f.store.set(b)
	f.sync(1)
	second := f.pid()
	if second == first {
		t.Fatal("pid unchanged across disable / enable")
	}

	b.RestartSeq = 9
	f.store.set(b)
	f.sync(1)
	if got := f.pid(); got == second {
		t.Fatal("restart request did not replace the process")
	}
	f.sync(0) // 同一个序号只执行一次
}

func TestRemovedAndRecreatedBundles(t *testing.T) {
	f := newFixture(t)
	f.store.set(f.bundle())
	f.sync(1)
	_ = f.pid()

	f.store.set()
	f.sync(1)
	if _, err := f.host.Call(context.Background(), "alpha", "echo", nil); !errors.Is(err, plugin.ErrNotFound) {
		t.Fatalf("call after removal: %v", err)
	}
	if len(f.store.reports) != 0 {
		t.Fatalf("reports after removal: %+v", f.store.reports)
	}

	// 同名重建（新 ID）：按新包加载，状态记在新 ID 下。
	f.store.set(f.bundle())
	f.sync(1)
	recreated := f.bundle()
	recreated.ID = "id-2"
	f.store.set(recreated)
	f.sync(1)
	if st := f.store.report(t, "id-2"); st.Revision != 1 {
		t.Fatalf("report for the recreated bundle = %+v", st)
	}
	if _, ok := f.store.reports["id-1"]; ok {
		t.Fatal("old bundle id still reported")
	}
	_ = f.pid()
}

func TestRegistryOutageKeepsPluginsServing(t *testing.T) {
	f := newFixture(t)
	f.store.set(f.bundle())
	f.sync(1)
	before := f.pid()

	f.store.mu.Lock()
	f.store.err = errors.New("connection refused")
	f.store.mu.Unlock()
	if _, err := f.host.Sync(context.Background()); err == nil {
		t.Fatal("sync must report a registry failure")
	}
	if got := f.pid(); got != before {
		t.Fatalf("plugin disturbed by a registry outage: %s → %s", before, got)
	}
}

func TestInvalidRegistryRowsAreRejected(t *testing.T) {
	f := newFixture(t)
	escape := f.bundle()
	escape.FileName = "../alpha_v1"
	noPlugins := f.bundle()
	noPlugins.ID, noPlugins.Name, noPlugins.Items = "id-2", "empty_pack", nil
	badLimits := f.bundle()
	badLimits.ID, badLimits.Name, badLimits.Limits = "id-3", "greedy_pack", Limits{MemoryMB: 1 << 30}
	f.store.set(escape, noPlugins, badLimits)
	f.sync(0)
	for _, id := range []string{"id-1", "id-2", "id-3"} {
		if st := f.store.report(t, id); st.State != StateFailed || st.LastError == "" {
			t.Fatalf("report for %s = %+v", id, st)
		}
	}
}

func TestNewValidatesOptions(t *testing.T) {
	f := newFixture(t)
	good := Options{Group: GroupCMDB, InstanceID: "x", SourceDir: "/tmp", Manager: f.m, Store: f.store}
	for name, mutate := range map[string]func(*Options){
		"unknown group": func(o *Options) { o.Group = "nope" },
		"no instance":   func(o *Options) { o.InstanceID = "" },
		"no source dir": func(o *Options) { o.SourceDir = "" },
		"no manager":    func(o *Options) { o.Manager = nil },
		"no store":      func(o *Options) { o.Store = nil },
	} {
		o := good
		mutate(&o)
		if _, err := New(o); err == nil {
			t.Errorf("%s: New must fail", name)
		}
	}
}

func TestLimitsValidate(t *testing.T) {
	if err := (Limits{}).Validate(); err != nil {
		t.Fatalf("zero limits: %v", err)
	}
	if err := (Limits{MemoryMB: 512, CPUs: 0.5, PIDs: 64, MaxConcurrency: 8, CallTimeoutMS: 3000, IdleTimeoutS: 600, MaxResponseMB: 16}).Validate(); err != nil {
		t.Fatalf("reasonable limits: %v", err)
	}
	for _, l := range []Limits{{MemoryMB: 8}, {CPUs: 100}, {PIDs: 1}, {MaxConcurrency: 5000}, {CallTimeoutMS: 10}, {IdleTimeoutS: -1}, {MaxResponseMB: 100}} {
		if err := l.Validate(); !errors.Is(err, ErrLimitsInvalid) {
			t.Errorf("%+v: %v", l, err)
		}
	}
}

// 登记信息与程序自报的清单不一致：不加载，原因写清楚；已在运行的版本不受影响。
func TestRegistryMustMatchTheBinary(t *testing.T) {
	cases := map[string]struct {
		mutate func(*Bundle)
		want   string
	}{
		"version": {func(b *Bundle) { b.Version = "9.9.9" }, `version: "9.9.9" vs "1"`},
		"extra plugin": {func(b *Bundle) {
			b.Items = append(slices.Clone(b.Items), ManifestPlugin{Name: "ghost", Models: []string{"cloud_host"}})
		}, `does not provide declared plugin "ghost"`},
		"wrong models": {func(b *Bundle) { b.Items = []ManifestPlugin{{Name: "alpha", Models: []string{"virtual_machine"}}} }, "models of alpha"},
		"renamed":      {func(b *Bundle) { b.Items = []ManifestPlugin{{Name: "beta", Models: []string{"cloud_host"}}} }, `does not provide declared plugin "beta"`},
		"bundle name":  {func(b *Bundle) { b.Name = "other_pack" }, `bundle name: "other_pack" vs "alpha_pack"`},
		"title differs": {func(b *Bundle) {
			b.Items = []ManifestPlugin{{Name: "alpha", Title: "别的展示名", Models: []string{"cloud_host"}}}
		}, ""},
	}
	for name, tc := range cases {
		f := newFixture(t)
		b := f.bundle()
		tc.mutate(&b)
		f.store.set(b)
		_, err := f.host.Sync(context.Background())
		if err != nil {
			t.Fatalf("%s: sync: %v", name, err)
		}
		st := f.store.report(t, "id-1")
		if tc.want == "" {
			if st.State != host.StateStopped || st.Revision != 1 || st.LastError != "" {
				t.Errorf("%s: must load, got %+v", name, st)
			}
			continue
		}
		if st.State != StateFailed || st.Revision != 0 || !strings.Contains(st.LastError, tc.want) {
			t.Errorf("%s: report = %+v, want an error mentioning %q", name, st, tc.want)
		}
		if _, err := f.host.Call(context.Background(), b.Items[0].Name, "echo", nil); !errors.Is(err, plugin.ErrNotFound) {
			t.Errorf("%s: a mismatching bundle must not be callable: %v", name, err)
		}
	}

	// 运行中的版本遇到不匹配的升级：继续服务。
	f := newFixture(t)
	f.store.set(f.bundle())
	f.sync(1)
	before := f.pid()
	bad := f.bundle()
	bad.Version, bad.Revision = "2", 2
	f.store.set(bad)
	f.sync(0)
	if st := f.store.report(t, "id-1"); st.State != host.StateRunning || st.Revision != 1 || !strings.Contains(st.LastError, "registry does not match the binary") {
		t.Fatalf("report after a mismatching upgrade = %+v", st)
	}
	if got := f.pid(); got != before {
		t.Fatalf("running process disturbed: %s → %s", before, got)
	}
}

func TestVerifyHandshake(t *testing.T) {
	want := &testManifest
	meta := func(m Manifest) []byte {
		raw, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	if err := verifyHandshake(want, []string{"alpha"}, plugin.Handshake{Plugins: []string{"alpha"}, Meta: meta(testManifest)}); err != nil {
		t.Fatalf("matching handshake: %v", err)
	}
	// 清单里有这个版本不认识的字段（更新的插件 SDK 加的）：忽略，不影响核对。
	newer := []byte(`{"bundle":"alpha_pack","group":"cmdb","version":"1","plugins":[{"name":"alpha","models":["cloud_host"],"config_schema":{}}],"min_host":"2.0"}`)
	if err := verifyHandshake(want, []string{"alpha"}, plugin.Handshake{Plugins: []string{"alpha"}, Meta: newer}); err != nil {
		t.Fatalf("manifest with unknown fields: %v", err)
	}
	for name, hs := range map[string]plugin.Handshake{
		"no meta":            {Plugins: []string{"alpha"}},
		"malformed meta":     {Plugins: []string{"alpha"}, Meta: []byte(`{"bundle":`)},
		"undeclared handler": {Plugins: []string{"alpha", "hidden"}, Meta: meta(testManifest)},
		"missing handler":    {Plugins: nil, Meta: meta(testManifest)},
		"other group":        {Plugins: []string{"alpha"}, Meta: meta(Manifest{Bundle: "alpha_pack", Group: GroupNotify, Version: "1", Plugins: []ManifestPlugin{{Name: "alpha"}}})},
	} {
		if err := verifyHandshake(want, []string{"alpha"}, hs); err == nil {
			t.Errorf("%s: must be rejected", name)
		}
	}
}

// 心跳：带上安全配置；本进程写过之后才把「别的 boot_id」当冲突（由存储判断），冲突只告警不停工。
func TestHeartbeatAndConflict(t *testing.T) {
	f := newFixture(t)
	f.store.set(f.bundle())
	f.sync(1)
	f.store.mu.Lock()
	f.store.conflict = true
	f.store.mu.Unlock()
	f.sync(0)
	if !f.host.Conflict() {
		t.Fatal("conflict not surfaced")
	}
	_ = f.pid() // 插件照常工作
	hb := f.store.heartbeats
	if len(hb) != 2 || hb[0].Seen || !hb[1].Seen || hb[0].BootID == "" || hb[0].BootID != hb[1].BootID ||
		hb[0].InstanceID != "test@host" || hb[0].Group != GroupCMDB || hb[0].Isolation != host.IsolationWatchdog || hb[0].SignatureRequired {
		t.Fatalf("heartbeats = %+v", hb)
	}
	// 心跳失败不算「写过」：恢复后的第一次仍按首次处理，不误报冲突。
	g := newFixture(t)
	g.store.heartbeatErr = errors.New("db down")
	g.sync(0)
	g.store.heartbeatErr = nil
	g.sync(0)
	if hb := g.store.heartbeats; len(hb) != 2 || hb[1].Seen {
		t.Fatalf("heartbeats after a failed first attempt = %+v", hb)
	}
	other := newFixture(t)
	if other.host.bootID == f.host.bootID {
		t.Fatal("boot ids must differ between hosts")
	}
}

// 每轮比对都上报本机插件目录里的文件；扫描失败不影响已登记插件的加载。
func TestSyncReportsDiscoveries(t *testing.T) {
	f := newFixture(t)
	f.store.set(f.bundle())
	f.sync(1) // 第一轮：文件第一次被看到，还不上报
	if got := f.store.discoveries(); len(got) != 0 {
		t.Fatalf("first round discoveries = %+v", got)
	}
	f.sync(0)
	got := f.store.discoveries()
	if len(got) != 1 || got[0].FileName != "alpha_v1" || got[0].SHA256 != f.sum || !strings.Contains(got[0].ManifestError, "not found") {
		t.Fatalf("discoveries = %+v", got)
	}
	if err := os.RemoveAll(f.srcDir); err != nil {
		t.Fatal(err)
	}
	f.sync(0) // 目录没了：只是扫描失败
	_ = f.pid()
}

// 停用的包不加载：加载要运行它的代码做核对，而停用的意思正是别运行它。
func TestDisabledBundlesAreNeverExecuted(t *testing.T) {
	f := newFixture(t)
	b := f.bundle()
	b.Enabled = false
	f.store.set(b)
	f.sync(0)
	st := f.store.report(t, "id-1")
	if st.State != host.StateDisabled || st.Revision != 0 || st.Starts != 0 || st.LastError != "" {
		t.Fatalf("report for a bundle that is disabled from the start = %+v", st)
	}
	if len(f.m.Status()) != 0 || len(f.host.Loaded()) != 0 {
		t.Fatalf("a disabled bundle reached the manager: %+v, loaded %v", f.m.Status(), f.host.Loaded())
	}
	if _, err := f.host.Call(context.Background(), "alpha", "echo", nil); !errors.Is(err, plugin.ErrNotFound) {
		t.Fatalf("call to a never-loaded disabled bundle: %v", err)
	}
	// 文件有问题的停用包也不报加载失败：根本没去加载。
	b.SHA256 = strings.Repeat("0", 64)
	f.store.set(b)
	f.sync(0)
	if st := f.store.report(t, "id-1"); st.State != host.StateDisabled || st.LastError != "" {
		t.Fatalf("report = %+v", st)
	}

	// 启用了但文件仍有问题：这时是加载失败，不能还报成停用。
	b.Enabled = true
	f.store.set(b)
	f.sync(0)
	if st := f.store.report(t, "id-1"); st.State != StateFailed || !strings.Contains(st.LastError, "sha256 mismatch") {
		t.Fatalf("report for an enabled bundle that fails to load = %+v", st)
	}
	b.Revision = 9 // 改正摘要（新规格版本，立即重试）
	// 启用：这时才加载。
	b.SHA256, b.Enabled = f.sum, true
	f.store.set(b)
	f.sync(1)
	if got := f.host.Loaded(); len(got) != 1 || got[0] != "alpha" {
		t.Fatalf("loaded = %v", got)
	}
	first := f.pid()

	// 运行中停用，同时登记表里换了规格、又请求了重启：只停掉，新规格不加载、重启不执行。
	b.Enabled, b.Revision, b.RestartSeq, b.FileName = false, 10, 5, "alpha_v2"
	f.install("alpha_v2")
	f.store.set(b)
	f.sync(1)
	st = f.store.report(t, "id-1")
	if st.State != host.StateDisabled || st.Revision != 9 || len(f.host.Loaded()) != 0 {
		t.Fatalf("report after disabling a running bundle = %+v, loaded %v", st, f.host.Loaded())
	}
	f.sync(0)

	// 再启用：按当时的规格加载，之前的重启请求不补做。
	b.Enabled = true
	f.store.set(b)
	f.sync(2) // 新规格 + 启用
	if st := f.store.report(t, "id-1"); st.Revision != 10 || st.State == host.StateDisabled {
		t.Fatalf("report after re-enabling = %+v", st)
	}
	if got := f.pid(); got == first {
		t.Fatal("pid unchanged across disable / enable")
	}
	f.sync(0)
	if st := f.store.report(t, "id-1"); st.Starts != 2 {
		t.Fatalf("a restart requested while disabled must not run later: %+v", st)
	}
}

// 分组的缺省上限：登记表里没设置的项取宿主给的缺省值，设置了的以登记表为准。
func TestGroupDefaultLimits(t *testing.T) {
	d := Limits{CallTimeoutMS: 60000, MaxResponseMB: 16}
	if got := (Limits{}).WithDefaults(d); got.CallTimeoutMS != 60000 || got.MaxResponseMB != 16 || got.MemoryMB != 0 {
		t.Fatalf("defaults applied = %+v", got)
	}
	if got := (Limits{CallTimeoutMS: 5000, MemoryMB: 64}).WithDefaults(d); got.CallTimeoutMS != 5000 || got.MaxResponseMB != 16 || got.MemoryMB != 64 {
		t.Fatalf("explicit values must win: %+v", got)
	}
	f := newFixture(t)
	bad := Options{Group: GroupCMDB, InstanceID: "x", SourceDir: "/tmp", Manager: f.m, Store: f.store, Defaults: Limits{PIDs: 1}}
	if _, err := New(bad); !errors.Is(err, ErrLimitsInvalid) {
		t.Fatalf("invalid defaults: %v", err)
	}
}

// 状态与发现结果没有变化时不重写；过了刷新间隔才重写一次（只为更新上报时间）。
func TestReportsAreWrittenOnlyOnChange(t *testing.T) {
	f := newFixture(t)
	f.store.set(f.bundle())
	f.sync(1)
	f.sync(0) // 发现结果在第二轮才出现
	base := f.store.writes()
	for range 3 {
		f.sync(0)
	}
	if got := f.store.writes(); got != base {
		t.Fatalf("unchanged rounds wrote %v, want %v", got, base)
	}
	// 有变化：立即写。
	_ = f.pid()
	f.sync(0)
	if got := f.store.writes(); got[0] != base[0]+1 || got[1] != base[1] {
		t.Fatalf("writes after a state change = %v (base %v)", got, base)
	}
	// 到了刷新间隔：两样都重写一次。
	f.clock = f.clock.Add(reportRefresh)
	f.sync(0)
	if got := f.store.writes(); got[0] != base[0]+2 || got[1] != base[1]+1 {
		t.Fatalf("writes after the refresh interval = %v (base %v)", got, base)
	}
}

// 要求签名的实例：签名覆盖可执行文件与清单，登记信息（含展示名）只要与签名时不同就拒绝加载。
func TestSignedBundleMustMatchItsSignedManifest(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp("/tmp", "ph")
	if err != nil {
		t.Fatal(err)
	}
	srcDir := filepath.Join(root, "src")
	if err := os.Mkdir(srcDir, 0o700); err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.DiscardHandler)
	m, err := host.NewManager(host.Options{Dir: filepath.Join(root, "work"), Logger: log, TrustedKeys: []ed25519.PublicKey{pub}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = m.Close(context.Background())
		_ = os.RemoveAll(root)
	})
	f := &fixture{t: t, store: &fakeStore{}, m: m, srcDir: srcDir, clock: time.Now()}
	f.sum = f.install("alpha_v1")
	f.host, err = New(Options{
		Group: GroupCMDB, InstanceID: "test@host", SourceDir: srcDir, Manager: m, Store: f.store,
		TrustedKeys: []ed25519.PublicKey{pub}, Logger: log,
	})
	if err != nil {
		t.Fatal(err)
	}
	f.host.now = func() time.Time { return f.clock }
	digest, _ := hex.DecodeString(f.sum)
	signature := ed25519.Sign(priv, plugin.SignedMessage(digest, testManifest.Canonical()))

	// 没有签名、只签了摘要的旧式签名：都不加载。
	unsigned := f.bundle()
	f.store.set(unsigned)
	f.sync(0)
	if st := f.store.report(t, "id-1"); st.State != StateFailed || !strings.Contains(st.LastError, "signature is required") {
		t.Fatalf("unsigned bundle = %+v", st)
	}
	legacy := f.bundle()
	legacy.Revision, legacy.Signature = 2, ed25519.Sign(priv, digest)
	f.store.set(legacy)
	f.sync(0)
	if st := f.store.report(t, "id-1"); st.State != StateFailed || !strings.Contains(st.LastError, "signature not verified") {
		t.Fatalf("digest-only signature = %+v", st)
	}

	// 登记表里的展示名被改了（握手核对不看展示名，但签名覆盖它）：拒绝。
	retitled := f.bundle()
	retitled.Revision, retitled.Signature = 3, signature
	retitled.Items = []ManifestPlugin{{Name: "alpha", Title: "被改过的展示名", Models: []string{"cloud_host"}}}
	f.store.set(retitled)
	f.sync(0)
	if st := f.store.report(t, "id-1"); st.State != StateFailed || !strings.Contains(st.LastError, "signature not verified") {
		t.Fatalf("bundle whose registry entry differs from the signed manifest = %+v", st)
	}
	if len(f.m.Status()) != 0 {
		t.Fatalf("a bundle with a bad signature reached the manager: %+v", f.m.Status())
	}

	// 登记信息与签名时的清单一致：加载成功，可调用。
	good := f.bundle()
	good.Revision, good.Signature = 4, signature
	f.store.set(good)
	f.sync(1)
	if st := f.store.report(t, "id-1"); st.Revision != 4 || st.LastError != "" {
		t.Fatalf("signed bundle = %+v", st)
	}
	_ = f.pid()
}
