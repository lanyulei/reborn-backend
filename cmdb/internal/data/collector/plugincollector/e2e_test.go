package plugincollector

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/plugin"
	phost "github.com/lanyulei/reborn/backend/kit/plugin/host"
	"github.com/lanyulei/reborn/backend/kit/pluginhost"
)

// 测试二进制自身充当采集器插件 huawei_ecs：plugin.Serve 只在被管理器拉起时才会服务，
// 其余情况立即返回 ErrNotLaunchedByHost，随后照常跑测试。
//
// 插件行为：配置里的 total 是资源总数，每页 2 条，游标是下一条的序号；凭据不是 "ak:sk" 时报鉴权错误；
// 配置里 crash_at 指定的那一页直接让进程退出。
func TestMain(m *testing.M) {
	err := plugin.Serve(map[string]plugin.Handler{"huawei_ecs": demoCollector}, plugin.WithMeta(e2eManifest))
	if !errors.Is(err, plugin.ErrNotLaunchedByHost) {
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// e2eManifest 测试插件自报的清单（登记信息与它一致才加载得起来）。
var e2eManifest = pluginhost.Manifest{
	Bundle: "huawei_pack", Group: pluginhost.GroupCMDB, Version: "1",
	Plugins: []pluginhost.ManifestPlugin{{Name: "huawei_ecs", Models: []string{"cloud_host"}}},
}

func demoCollector(_ context.Context, method string, body []byte) ([]byte, error) {
	if method != cmdbcontract.PluginMethodDiscover {
		return nil, &plugin.Error{Code: "unknown_method", Message: method}
	}
	var req cmdbcontract.PluginDiscoverRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, &plugin.Error{Code: "bad_request", Message: err.Error()}
	}
	var cfg struct {
		Total   int    `json:"total"`
		CrashAt string `json:"crash_at"`
	}
	if err := json.Unmarshal(req.Config, &cfg); err != nil {
		return nil, &plugin.Error{Code: "bad_config", Message: err.Error()}
	}
	if req.Credential != "ak:sk" {
		// 故意把收到的凭据打到输出里、带进错误信息：宿主应当把它们换成星号。
		fmt.Println("rejected credential:", req.Credential)
		return nil, &plugin.Error{Code: "auth", Message: "invalid access key " + req.Credential}
	}
	if cfg.CrashAt != "" && cfg.CrashAt == req.Cursor {
		os.Exit(3)
	}
	start := 0
	if req.Cursor != "" {
		if _, err := fmt.Sscanf(req.Cursor, "%d", &start); err != nil {
			return nil, &plugin.Error{Code: "bad_cursor", Message: req.Cursor}
		}
	}
	var resp cmdbcontract.PluginDiscoverResponse
	for i := start; i < cfg.Total && i < start+2; i++ {
		id := fmt.Sprintf("i-%03d", i)
		resp.Resources = append(resp.Resources, cmdbcontract.PluginResource{
			ModelCode: "cloud_host", ExternalID: id, Name: req.SourceName + "/" + id,
			Attrs: map[string]any{"instance_id": id, "env": req.Env},
		})
	}
	if start+2 < cfg.Total {
		resp.NextCursor = fmt.Sprintf("%d", start+2)
	}
	return json.Marshal(resp)
}

// registry 内存里的登记表（pluginhost.Store）。
type registry struct {
	bundles []pluginhost.Bundle
	states  []pluginhost.InstanceState
}

func (r *registry) Desired(context.Context, string) ([]pluginhost.Bundle, error) {
	return r.bundles, nil
}

func (r *registry) Report(_ context.Context, _, _ string, _ phost.Isolation, states []pluginhost.InstanceState) error {
	r.states = states
	return nil
}

func (r *registry) Heartbeat(context.Context, pluginhost.HostInfo) (bool, error) { return false, nil }

func (r *registry) ReportDiscoveries(context.Context, string, string, []pluginhost.Discovery) error {
	return nil
}

// newE2E 起一个真实的插件运行时：管理器 + 同步器 + 登记表里的一个包。不预先比对——由采集触发。
func newE2E(t *testing.T) (*Provider, *registry) {
	t.Helper()
	// t.TempDir 在 macOS 上太长，放不下 unix socket 路径。
	root, err := os.MkdirTemp("/tmp", "pc")
	if err != nil {
		t.Fatal(err)
	}
	srcDir := filepath.Join(root, "src")
	if err := os.Mkdir(srcDir, 0o700); err != nil {
		t.Fatal(err)
	}
	self, err := os.Open(os.Args[0]) //nolint:gosec // 测试二进制自身
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = self.Close() }()
	bin, err := os.OpenFile(filepath.Join(srcDir, "huawei"), os.O_CREATE|os.O_WRONLY, 0o700) //nolint:gosec // 测试自己的临时目录
	if err != nil {
		t.Fatal(err)
	}
	h := sha256.New()
	if _, err := io.Copy(io.MultiWriter(bin, h), self); err != nil {
		t.Fatal(err)
	}
	_ = bin.Close()

	log := slog.New(slog.DiscardHandler)
	m, err := phost.NewManager(phost.Options{Dir: filepath.Join(root, "work"), Logger: log})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = m.Close(context.Background())
		_ = os.RemoveAll(root)
	})
	reg := &registry{bundles: []pluginhost.Bundle{{
		ID: "b-1", Name: "huawei_pack", Version: "1", FileName: "huawei", SHA256: hex.EncodeToString(h.Sum(nil)),
		Items: e2eManifest.Plugins, Enabled: true, Revision: 1,
	}}}
	host, err := pluginhost.New(pluginhost.Options{Group: pluginhost.GroupCMDB, InstanceID: "cmdb@test", SourceDir: srcDir, Manager: m, Store: reg, Logger: log})
	if err != nil {
		t.Fatal(err)
	}
	p := &Provider{
		call: host.Call, sync: host.Sync, loaded: host.Loaded,
		models: func(context.Context, string) ([]string, error) { return []string{"cloud_host"}, nil },
	}
	return p, reg
}

func e2eSource(config string) *biz.Source {
	return &biz.Source{ID: "src-1", Name: "华为云华北", Provider: "huawei_ecs", Env: "prod", Config: []byte(config)}
}

// 真实插件进程：首次采集时按登记表加载，分页取完全部资源。
func TestE2EDiscoverThroughRealPluginProcess(t *testing.T) {
	p, reg := newE2E(t)
	sink := &memSink{}
	if err := p.Discover(context.Background(), e2eSource(`{"total":5}`), "ak:sk", sink); err != nil {
		t.Fatal(err)
	}
	if len(sink.got) != 5 {
		t.Fatalf("discovered %d resources, want 5", len(sink.got))
	}
	last := sink.got[4]
	if last.ModelCode != "cloud_host" || last.ExternalID != "i-004" || last.Name != "华为云华北/i-004" || last.Attrs["env"] != "prod" {
		t.Fatalf("last resource = %+v", last)
	}
	// 采集触发的那次比对已经把状态上报了；再比对一轮可见进程在运行。
	if _, err := p.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(reg.states) != 1 || reg.states[0].State != phost.StateRunning || reg.states[0].Revision != 1 || reg.states[0].PID == 0 {
		t.Fatalf("reported states = %+v", reg.states)
	}

	// 空结果是合法的一页。
	sink = &memSink{}
	if err := p.Discover(context.Background(), e2eSource(`{"total":0}`), "ak:sk", sink); err != nil || len(sink.got) != 0 {
		t.Fatalf("empty discovery: %d resources, %v", len(sink.got), err)
	}
}

// 插件返回的业务错误、插件进程中途崩溃：采集失败，宿主不受影响，之后还能再采。
func TestE2EPluginFailuresAreContained(t *testing.T) {
	p, _ := newE2E(t)
	var pe *plugin.Error
	err := p.Discover(context.Background(), e2eSource(`{"total":5}`), "wrong-credential", &memSink{})
	if !errors.As(err, &pe) || pe.Code != "auth" {
		t.Fatalf("auth failure: %v", err)
	}
	// 插件把凭据带进了错误信息：传出来之前已经脱敏（这条信息会写进运行记录）。
	if strings.Contains(err.Error(), "wrong-credential") || !strings.Contains(pe.Message, "******") {
		t.Fatalf("credential leaked through the plugin error: %v", err)
	}

	sink := &memSink{}
	err = p.Discover(context.Background(), e2eSource(`{"total":6,"crash_at":"2"}`), "ak:sk", sink)
	if !errors.Is(err, plugin.ErrUnavailable) {
		t.Fatalf("crash mid-collection: %v", err)
	}
	if len(sink.got) != 2 {
		t.Fatalf("resources before the crash = %d", len(sink.got))
	}

	// 进程被重新拉起（退避期过后），整次采集从头重来。
	var again error
	for range 200 {
		sink = &memSink{}
		if again = p.Discover(context.Background(), e2eSource(`{"total":3}`), "ak:sk", sink); again == nil {
			break
		}
		// 进程刚死、宿主还没回收完时是连接失败，之后是退避中：都属于「暂时不可用」。
		if !errors.Is(again, plugin.ErrUnavailable) {
			t.Fatalf("unexpected error while the plugin restarts: %v", again)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if again != nil || len(sink.got) != 3 {
		t.Fatalf("after restart: %d resources, %v", len(sink.got), again)
	}
}
