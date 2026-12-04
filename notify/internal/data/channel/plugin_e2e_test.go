package channel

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
	"sync"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/notifycontract"
	"github.com/lanyulei/reborn/backend/kit/plugin"
	"github.com/lanyulei/reborn/backend/kit/plugin/host"
	"github.com/lanyulei/reborn/backend/kit/pluginhost"
	"github.com/lanyulei/reborn/backend/notify/internal/biz"
)

// 测试二进制自身充当渠道插件 chat_bot：plugin.Serve 只在被管理器拉起时才会服务，其余情况立即返回
// ErrNotLaunchedByHost，随后照常跑测试。
//
// 插件行为由渠道配置里的 mode 决定：ok 成功；busy 可重试失败（带重试间隔）；reject 不可重试失败；
// crash 进程直接退出；leak 把凭据打到输出里并带进错误信息。
func TestMain(m *testing.M) {
	err := plugin.Serve(map[string]plugin.Handler{"chat_bot": demoChannel}, plugin.WithMeta(e2eManifest))
	if !errors.Is(err, plugin.ErrNotLaunchedByHost) {
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

var e2eManifest = pluginhost.Manifest{
	Bundle: "chat_pack", Group: pluginhost.GroupNotify, Version: "1",
	Plugins: []pluginhost.ManifestPlugin{{Name: "chat_bot", Title: "测试渠道"}},
}

func demoChannel(_ context.Context, method string, body []byte) ([]byte, error) {
	if method != notifycontract.PluginMethodSend {
		return nil, &plugin.Error{Code: "unknown_method", Message: method}
	}
	var req notifycontract.PluginSendRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, &plugin.Error{Code: "bad_request", Message: err.Error()}
	}
	var cfg struct {
		Mode string `json:"mode"`
	}
	_ = json.Unmarshal(req.Channel.Config, &cfg)
	switch cfg.Mode {
	case "busy":
		return json.Marshal(notifycontract.PluginSendResponse{Error: "rate limited", Retryable: true, RetryAfterMS: 2000})
	case "reject":
		return nil, &plugin.Error{Code: "bad_target", Message: "unknown chat " + req.Message.Recipient}
	case "crash":
		os.Exit(3)
	case "leak":
		fmt.Println("debug secret:", req.Secret)
		return nil, &plugin.Error{Code: "auth", Message: "token " + req.Secret + " rejected", Retryable: false}
	}
	// 把收到的关键信息回显在消息标识里，供测试核对请求确实原样到了插件进程。
	return json.Marshal(notifycontract.PluginSendResponse{
		OK: true, ProviderMsgID: strings.Join([]string{req.Channel.ID, req.Message.Recipient, req.Message.SendKey, req.Message.Subject, req.Secret}, "|"),
	})
}

// memRegistry 内存里的登记表（pluginhost.Store）。
type memRegistry struct {
	mu      sync.Mutex
	bundles []pluginhost.Bundle
}

func (r *memRegistry) Desired(context.Context, string) ([]pluginhost.Bundle, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]pluginhost.Bundle(nil), r.bundles...), nil
}

func (r *memRegistry) Report(context.Context, string, string, host.Isolation, []pluginhost.InstanceState) error {
	return nil
}

func (r *memRegistry) Heartbeat(context.Context, pluginhost.HostInfo) (bool, error) {
	return false, nil
}

func (r *memRegistry) ReportDiscoveries(context.Context, string, string, []pluginhost.Discovery) error {
	return nil
}

type logSink struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (l *logSink) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *logSink) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// newPluginE2E 起一个真实的插件运行时（管理器 + 同步器 + 登记表里的一个包），返回接在它上面的适配器。
func newPluginE2E(t *testing.T) (*PluginSender, *pluginhost.Host, *memRegistry, *logSink) {
	t.Helper()
	// t.TempDir 在 macOS 上太长，放不下 unix socket 路径。
	root, err := os.MkdirTemp("/tmp", "nc")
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
	bin, err := os.OpenFile(filepath.Join(srcDir, "chat"), os.O_CREATE|os.O_WRONLY, 0o700) //nolint:gosec // 测试自己的临时目录
	if err != nil {
		t.Fatal(err)
	}
	h := sha256.New()
	if _, err := io.Copy(io.MultiWriter(bin, h), self); err != nil {
		t.Fatal(err)
	}
	_ = bin.Close()

	sink := &logSink{}
	log := slog.New(slog.NewTextHandler(sink, nil))
	m, err := host.NewManager(host.Options{Dir: filepath.Join(root, "work"), Logger: log})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = m.Close(context.Background())
		_ = os.RemoveAll(root)
	})
	reg := &memRegistry{bundles: []pluginhost.Bundle{{
		ID: "b-1", Name: "chat_pack", Version: "1", FileName: "chat", SHA256: hex.EncodeToString(h.Sum(nil)),
		Items: e2eManifest.Plugins, Enabled: true, Revision: 1,
	}}}
	host, err := pluginhost.New(pluginhost.Options{Group: pluginhost.GroupNotify, InstanceID: "notify@test", SourceDir: srcDir, Manager: m, Store: reg, Logger: log})
	if err != nil {
		t.Fatal(err)
	}
	return NewPluginSender(host), host, reg, sink
}

func e2eChannel(mode string) *biz.Channel {
	return &biz.Channel{
		ID: "ch-9", BizID: "default", Type: biz.ChannelTypePlugin, Name: "chat", Enabled: true,
		Plugin: &biz.PluginChannelConfig{Plugin: "chat_bot", Config: json.RawMessage(`{"mode":"` + mode + `"}`)},
		Secret: "bot-token-abcdef",
	}
}

// 真实插件进程：登记表比对之前发不了（任务留着），比对之后送达；各种失败按约定归类，宿主不受影响。
func TestE2EPluginChannelThroughRealProcess(t *testing.T) {
	sender, host, reg, sink := newPluginE2E(t)
	ctx := context.Background()
	msg := pluginMessage()

	// 还没比对过登记表：本实例发不了，不是渠道的问题。
	if _, err := sender.Send(ctx, e2eChannel("ok"), msg); !errors.Is(err, biz.ErrChannelNotReady) {
		t.Fatalf("before the first registry sync: %v", err)
	}
	if n, err := host.Sync(ctx); err != nil || n != 1 {
		t.Fatalf("sync = %d, %v", n, err)
	}
	res, err := sender.Send(ctx, e2eChannel("ok"), msg)
	if err != nil || res.ProviderMsgID != "ch-9|$bot|k-1|S|bot-token-abcdef" {
		t.Fatalf("send through the plugin process = %+v, %v", res, err)
	}

	res, err = sender.Send(ctx, e2eChannel("busy"), msg)
	if err == nil || !res.Retryable || res.RetryAfter != 2*time.Second || !strings.Contains(err.Error(), "rate limited") {
		t.Fatalf("retryable failure = %+v, %v", res, err)
	}
	res, err = sender.Send(ctx, e2eChannel("reject"), msg)
	if err == nil || res.Retryable || errors.Is(err, biz.ErrChannelNotReady) || !strings.Contains(err.Error(), "unknown chat $bot") {
		t.Fatalf("permanent failure = %+v, %v", res, err)
	}

	// 插件把凭据打到输出里、带进错误信息：日志和错误里都是星号（错误会落进投递明细与死信）。
	_, err = sender.Send(ctx, e2eChannel("leak"), msg)
	if err == nil || strings.Contains(err.Error(), "bot-token-abcdef") || !strings.Contains(err.Error(), "******") {
		t.Fatalf("credential leaked through the plugin error: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for !strings.Contains(sink.String(), "debug secret:") && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if out := sink.String(); !strings.Contains(out, "debug secret:") || strings.Contains(out, "bot-token-abcdef") {
		t.Fatalf("credential leaked into the host log:\n%s", out)
	}

	// 进程崩溃：这一次是可重试失败；重新拉起之后照常发送。
	res, err = sender.Send(ctx, e2eChannel("crash"), msg)
	if err == nil || !res.Retryable || errors.Is(err, biz.ErrChannelNotReady) {
		t.Fatalf("crash = %+v, %v", res, err)
	}
	var again error
	for range 200 {
		if _, again = sender.Send(ctx, e2eChannel("ok"), msg); again == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if again != nil {
		t.Fatalf("after the plugin restarted: %v", again)
	}

	// 登记表里停用：又是「本实例发不了」，任务留着；启用后恢复。
	reg.mu.Lock()
	reg.bundles[0].Enabled = false
	reg.mu.Unlock()
	if _, err := host.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := sender.Send(ctx, e2eChannel("ok"), msg); !errors.Is(err, biz.ErrChannelNotReady) {
		t.Fatalf("disabled bundle: %v", err)
	}
	reg.mu.Lock()
	reg.bundles[0].Enabled = true
	reg.mu.Unlock()
	if _, err := host.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := sender.Send(ctx, e2eChannel("ok"), msg); err != nil {
		t.Fatalf("after re-enabling: %v", err)
	}
}
