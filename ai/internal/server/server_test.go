package server

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/ai/internal/conf"
	"github.com/lanyulei/reborn/backend/ai/internal/data"
	"github.com/lanyulei/reborn/backend/ai/internal/service"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/httpx"
	"github.com/lanyulei/reborn/backend/kit/planeid"
	"github.com/lanyulei/reborn/backend/kit/throttle"
)

// 内部接口监听的身份校验失败限量：同一来源连续 20 次没有（或带错误的）身份头之后，第 21 次 429；窗口过后恢复为 401。
func TestInternalAuthFailureLimit(t *testing.T) {
	t.Parallel()
	logger := slog.New(slog.DiscardHandler)
	key := service.InternalKey{Keys: planeid.KeyringOf([]byte(strings.Repeat("k", planeid.MinInternalKeyBytes)))}
	internal := service.NewInternalService(service.InternalDeps{Key: key, Log: logger})
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	window := throttle.NewWindow(throttle.WindowOptions{Per: httpx.AuthFailureWindow, MaxFailures: httpx.AuthFailureLimit, Now: func() time.Time { return now }})
	srv := NewHTTPServer(&conf.Server{}, Roles{RoleAPI: {}}, logger, data.NewHealth(nil), internal, window)
	ts := httptest.NewServer(srv)
	defer ts.Close()

	get := func() int {
		t.Helper()
		resp, err := http.Get(ts.URL + aicontract.InternalStatusPath)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		_, _ = io.Copy(io.Discard, resp.Body)
		return resp.StatusCode
	}
	for i := range httpx.AuthFailureLimit {
		if code := get(); code != http.StatusUnauthorized {
			t.Fatalf("failure %d: status %d, want 401", i+1, code)
		}
	}
	if code := get(); code != http.StatusTooManyRequests {
		t.Fatalf("21st request: status %d, want 429", code)
	}
	now = now.Add(httpx.AuthFailureWindow)
	if code := get(); code != http.StatusUnauthorized {
		t.Fatalf("after the window: status %d, want 401", code)
	}
}
