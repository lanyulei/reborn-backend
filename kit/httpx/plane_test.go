package httpx

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/kitconf"

	"github.com/go-kratos/kratos/v3/transport"
)

func get(t *testing.T, url string) (int, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, strings.TrimSpace(string(body))
}

// /healthz 按序跑探针：任一失败 503，应答只有固定文案，错误原文只进日志；/livez 与 /metrics 恒在；
// 配置没开 pprof 时没有 /debug/pprof/*。
func TestNewPlaneServer_Endpoints(t *testing.T) {
	t.Parallel()
	var logged strings.Builder
	logger := slog.New(slog.NewTextHandler(&logged, nil))
	dbErr := errors.New(`failed to connect to "host=10.1.2.3 user=svc database=reborn": connection refused`)
	var dbDown, cfgStale bool
	srv := NewPlaneServer(&kitconf.HTTP{}, PlaneOptions{Logger: logger, Probes: []Probe{
		{Name: "config", Failure: "config refresh stale", Check: func(context.Context) error {
			if cfgStale {
				return errors.New("stale since 2026")
			}
			return nil
		}},
		{Name: "database", Check: func(context.Context) error {
			if dbDown {
				return dbErr
			}
			return nil
		}},
	}})
	ts := httptest.NewServer(srv)
	defer ts.Close()
	if code, body := get(t, ts.URL+"/healthz"); code != http.StatusOK || body != "ok" {
		t.Fatalf("healthz = %d %q", code, body)
	}
	dbDown = true
	if code, body := get(t, ts.URL+"/healthz"); code != http.StatusServiceUnavailable || body != "database unreachable" {
		t.Fatalf("healthz with a dead database = %d %q", code, body)
	}
	if !strings.Contains(logged.String(), "10.1.2.3") || !strings.Contains(logged.String(), `probe=database`) {
		t.Fatalf("the driver error must go to the log: %s", logged.String())
	}
	cfgStale = true
	if code, body := get(t, ts.URL+"/healthz"); code != http.StatusServiceUnavailable || body != "config refresh stale" {
		t.Fatalf("probes run in order with their own text: %d %q", code, body)
	}
	if code, body := get(t, ts.URL+"/livez"); code != http.StatusOK || body != "ok" {
		t.Fatalf("livez must not depend on probes: %d %q", code, body)
	}
	if code, _ := get(t, ts.URL+"/metrics"); code != http.StatusOK {
		t.Fatalf("metrics = %d", code)
	}
	if code, _ := get(t, ts.URL+"/debug/pprof/"); code != http.StatusNotFound {
		t.Fatalf("pprof must be off by default, got %d", code)
	}
	if srv.ReadHeaderTimeout != ReadHeaderTimeout || srv.IdleTimeout != IdleTimeout {
		t.Fatal("server must be hardened")
	}
}

// 配置打开 pprof 后只应答回环地址；ReadTimeout / 缺省地址 / 缺省超时按选项生效。
func TestNewPlaneServer_PprofAndDefaults(t *testing.T) {
	t.Parallel()
	srv := NewPlaneServer(&kitconf.HTTP{Pprof: true}, PlaneOptions{ReadTimeout: 7 * time.Second, DefaultTimeout: 9 * time.Second, DefaultAddr: "127.0.0.1:0"})
	if srv.ReadTimeout != 7*time.Second {
		t.Fatalf("ReadTimeout = %v", srv.ReadTimeout)
	}
	ts := httptest.NewServer(srv) // httptest 的客户端走 127.0.0.1：回环地址放行。
	defer ts.Close()
	if code, _ := get(t, ts.URL+"/debug/pprof/"); code != http.StatusOK {
		t.Fatalf("pprof from loopback = %d", code)
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/debug/pprof/heap", nil)
	req.RemoteAddr = "10.0.0.9:4321"
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("pprof from a non-loopback address = %d, want 403", rec.Code)
	}
}

type fakeServer struct {
	stopped chan struct{}
}

func (f *fakeServer) Start(context.Context) error { return nil }
func (f *fakeServer) Stop(context.Context) error {
	close(f.stopped)
	return nil
}

// StopAfter 先等 wait 再停被包住的 Server；StopHook 的 Start 阻塞到 Stop，Stop 执行收尾。
func TestStopAfterAndStopHook(t *testing.T) {
	t.Parallel()
	inner := &fakeServer{stopped: make(chan struct{})}
	waited := false
	wrapped := StopAfter(inner, func(context.Context) {
		select {
		case <-inner.stopped:
			t.Error("inner server must not stop before wait returns")
		default:
		}
		waited = true
	})
	if err := wrapped.Stop(context.Background()); err != nil || !waited {
		t.Fatalf("Stop = %v, waited = %v", err, waited)
	}
	if u, ok := wrapped.(interface{ Unwrap() transport.Server }); !ok || u.Unwrap() != transport.Server(inner) {
		t.Fatal("Unwrap must return the wrapped server")
	}
	select {
	case <-inner.stopped:
	default:
		t.Fatal("inner server must be stopped after wait")
	}

	ran := make(chan struct{})
	hook := StopHook(func(context.Context) { close(ran) })
	started := make(chan error, 1)
	go func() { started <- hook.Start(context.Background()) }()
	select {
	case err := <-started:
		t.Fatalf("Start must block until Stop, returned %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	if err := hook.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	<-ran
	if err := <-started; err != nil {
		t.Fatal(err)
	}
}
