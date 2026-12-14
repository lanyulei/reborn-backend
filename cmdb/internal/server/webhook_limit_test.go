package server

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/cmdb/internal/conf"
	"github.com/lanyulei/reborn/backend/cmdb/internal/service"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/httpx"
	"github.com/lanyulei/reborn/backend/kit/secretbox"
	"github.com/lanyulei/reborn/backend/kit/throttle"
)

// webhookRepoStub 一个启用的采集源，令牌 "good"。
type webhookRepoStub struct{ touched int }

func (s *webhookRepoStub) GetWebhook(context.Context, string) (*biz.WebhookTarget, error) {
	return &biz.WebhookTarget{ID: "src", Enabled: true, TokenHash: secretbox.HashToken("good")}, nil
}

func (s *webhookRepoStub) TouchWebhook(context.Context, string, time.Duration) (bool, error) {
	s.touched++
	return true, nil
}

func (s *webhookRepoStub) EnqueueTask(context.Context, string, string) (string, bool, error) {
	return "task", true, nil
}

// 回调入口的认证失败限量：同一来源连续 20 次令牌错误后，第 21 次 429（不再进入鉴权，也不触发 TouchWebhook）；
// 窗口过后恢复；令牌正确的请求照常入队。
func TestWebhookAuthFailureLimit(t *testing.T) {
	t.Setenv("SERVER_ROLES", "")
	repo := &webhookRepoStub{}
	roles, err := NewRoles(&conf.Server{Roles: []string{RoleWebhook}}, nil, testLogger())
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	window := throttle.NewWindow(throttle.WindowOptions{Per: httpx.AuthFailureWindow, MaxFailures: httpx.AuthFailureLimit, Now: func() time.Time { return now }})
	srv := NewHTTPServer(&conf.Server{}, roles, testLogger(), pinger{}, service.NewWebhookService(biz.NewWebhookUsecase(repo, nil)), window)
	ts := httptest.NewServer(srv)
	defer ts.Close()

	post := func(token string) int {
		t.Helper()
		req, _ := http.NewRequest(http.MethodPost, ts.URL+cmdbcontract.WebhookPath("018f0000-0000-7000-8000-000000000001"), strings.NewReader(`{}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(cmdbcontract.WebhookTokenHeader, token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		_, _ = io.Copy(io.Discard, resp.Body)
		return resp.StatusCode
	}
	for i := range httpx.AuthFailureLimit {
		if code := post("bad"); code != http.StatusUnauthorized {
			t.Fatalf("failure %d: status %d, want 401", i+1, code)
		}
	}
	if code := post("good"); code != http.StatusTooManyRequests {
		t.Fatalf("21st request: status %d, want 429 even with the right token", code)
	}
	if repo.touched != 0 {
		t.Fatalf("TouchWebhook ran %d times before any successful authentication", repo.touched)
	}
	now = now.Add(httpx.AuthFailureWindow)
	if code := post("good"); code != http.StatusOK || repo.touched != 1 {
		t.Fatalf("after the window: status %d, touched %d", code, repo.touched)
	}
}
