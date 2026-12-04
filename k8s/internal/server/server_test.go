package server

import (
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
