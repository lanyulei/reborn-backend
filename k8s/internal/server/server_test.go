package server

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/k8s/internal/conf"
	"github.com/lanyulei/reborn/backend/k8s/internal/service"
	"github.com/lanyulei/reborn/backend/kit/httpx"
	"github.com/lanyulei/reborn/backend/kit/k8scontract"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
	"github.com/lanyulei/reborn/backend/kit/planeid"
	"github.com/lanyulei/reborn/backend/kit/throttle"
)

type pinger struct{}

func (pinger) Ping() error { return nil }

// 内部接口监听的身份校验失败限量：同一来源连续 20 次没有（或带错误的）身份头之后，第 21 次 429；窗口过后恢复为 401。
func TestInternalAuthFailureLimit(t *testing.T) {
	t.Parallel()
	logger := slog.New(slog.DiscardHandler)
	key := service.InternalKey{Keys: planeid.KeyringOf([]byte(strings.Repeat("k", planeid.MinInternalKeyBytes)))}
	internal := service.NewInternalService(key, nil, nil, logger)
	gov := service.NewGovService(internal, nil, nil)
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	window := throttle.NewWindow(throttle.WindowOptions{Per: httpx.AuthFailureWindow, MaxFailures: httpx.AuthFailureLimit, Now: func() time.Time { return now }})
	srv := NewHTTPServer(&conf.Server{}, Roles{RoleAPI: {}}, logger, pinger{}, internal, gov, GovSetup{}, window)
	ts := httptest.NewServer(srv)
	defer ts.Close()

	post := func() int {
		t.Helper()
		resp, err := http.Post(ts.URL+k8scontract.InternalOpPath+"clusters", "application/json", strings.NewReader(`{}`))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		_, _ = io.Copy(io.Discard, resp.Body)
		return resp.StatusCode
	}
	for i := range httpx.AuthFailureLimit {
		if code := post(); code != http.StatusUnauthorized {
			t.Fatalf("failure %d: status %d, want 401", i+1, code)
		}
	}
	if code := post(); code != http.StatusTooManyRequests {
		t.Fatalf("21st request: status %d, want 429", code)
	}
	// /healthz 在同一监听上：被封的来源同样拿到 429（监听级过滤器），这是有意的——来源已被判定为在枚举密钥。
	now = now.Add(httpx.AuthFailureWindow)
	if code := post(); code != http.StatusUnauthorized {
		t.Fatalf("after the window: status %d, want 401", code)
	}
}

// 登记地址：优先 server.advertise_addr；只写了旧键 server.http.advertise_addr 时沿用并 WARN 提示迁移（此前被静默丢弃、
// 回落成主机名）；两者皆空由主机名与监听端口推出。
func TestNewRegistryOptionsAdvertiseAddr(t *testing.T) {
	t.Parallel()
	newLogger := func() (*slog.Logger, *bytes.Buffer) {
		var buf bytes.Buffer
		return slog.New(slog.NewTextHandler(&buf, nil)), &buf
	}
	plane := &conf.Plane{}

	logger, buf := newLogger()
	opts, err := NewRegistryOptions(&conf.Server{AdvertiseAddr: "http://k8s-a:8060/", Http: &kitconf.HTTP{Addr: ":8060"}}, plane, logger)
	if err != nil || opts.Addr != "http://k8s-a:8060" || buf.Len() != 0 {
		t.Fatalf("new key: addr=%q err=%v log=%q", opts.Addr, err, buf.String())
	}

	logger, buf = newLogger()
	opts, err = NewRegistryOptions(&conf.Server{Http: &kitconf.HTTP{Addr: ":8060", AdvertiseAddr: "http://k8s-legacy:8060"}}, plane, logger)
	if err != nil || opts.Addr != "http://k8s-legacy:8060" {
		t.Fatalf("legacy key: addr=%q err=%v", opts.Addr, err)
	}
	if !strings.Contains(buf.String(), "level=WARN") || !strings.Contains(buf.String(), "server.http.advertise_addr is deprecated") {
		t.Fatalf("legacy key must warn about migration: %q", buf.String())
	}

	logger, buf = newLogger()
	opts, err = NewRegistryOptions(&conf.Server{AdvertiseAddr: "http://k8s-a:8060", Http: &kitconf.HTTP{Addr: ":8060", AdvertiseAddr: "http://k8s-old:8060"}}, plane, logger)
	if err != nil || opts.Addr != "http://k8s-a:8060" || !strings.Contains(buf.String(), "is ignored") {
		t.Fatalf("both keys: addr=%q err=%v log=%q", opts.Addr, err, buf.String())
	}

	logger, buf = newLogger()
	opts, err = NewRegistryOptions(&conf.Server{Http: &kitconf.HTTP{Addr: "0.0.0.0:9999"}}, plane, logger)
	if err != nil || !strings.HasPrefix(opts.Addr, "http://") || !strings.HasSuffix(opts.Addr, ":9999") || buf.Len() != 0 {
		t.Fatalf("derived: addr=%q err=%v log=%q", opts.Addr, err, buf.String())
	}
	if _, err := NewRegistryOptions(&conf.Server{Http: &kitconf.HTTP{Addr: "no-port"}}, plane, logger); err == nil {
		t.Fatal("unparsable listen address must fail assembly")
	}
}
