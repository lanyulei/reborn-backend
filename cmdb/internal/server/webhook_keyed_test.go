package server

import (
	"context"
	"fmt"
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

// keyedWebhookRepo 两个启用的采集源（令牌各自不同）；其余 ID 不存在。
type keyedWebhookRepo struct {
	lookups int
}

const (
	keyedSrcA = "018f0000-0000-7000-8000-00000000000a"
	keyedSrcB = "018f0000-0000-7000-8000-00000000000b"
)

func (s *keyedWebhookRepo) GetWebhook(_ context.Context, id string) (*biz.WebhookTarget, error) {
	s.lookups++
	switch id {
	case keyedSrcA:
		return &biz.WebhookTarget{ID: id, Enabled: true, TokenHash: secretbox.HashToken("token-a")}, nil
	case keyedSrcB:
		return &biz.WebhookTarget{ID: id, Enabled: true, TokenHash: secretbox.HashToken("token-b")}, nil
	}
	return nil, biz.ErrWebhookSourceNotFound
}

func (s *keyedWebhookRepo) TouchWebhook(context.Context, string, time.Duration) (bool, error) {
	return true, nil
}

func (s *keyedWebhookRepo) EnqueueTask(context.Context, string, string) (string, bool, error) {
	return "task", true, nil
}

// 认证失败按（来源地址, 采集源）计而不是只按地址：同一出口地址后面的两个源，其中一个令牌配错后刷满 401，另一个照常工作；
// 被刷的源自己（即使换回正确令牌）被封；伪造的源 ID 不给单独的桶——轮换伪造 ID 全部落在地址的共用桶里，窗口的表也不随之增长。
func TestWebhookAuthFailureKeyedBySource(t *testing.T) {
	t.Setenv("SERVER_ROLES", "")
	repo := &keyedWebhookRepo{}
	roles, err := NewRoles(&conf.Server{Roles: []string{RoleWebhook}}, nil, testLogger())
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	window := throttle.NewWindow(throttle.WindowOptions{Per: httpx.AuthFailureWindow, MaxFailures: httpx.AuthFailureLimit, Now: func() time.Time { return now }})
	srv := NewHTTPServer(&conf.Server{}, roles, testLogger(), pinger{}, service.NewWebhookService(biz.NewWebhookUsecase(repo, nil)), window)
	ts := httptest.NewServer(srv)
	defer ts.Close()

	post := func(id, token string) int {
		t.Helper()
		req, _ := http.NewRequest(http.MethodPost, ts.URL+cmdbcontract.WebhookPath(id), strings.NewReader(`{}`))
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
	// 源 A 的令牌配错：401 × 20，之后 A 被封（即使令牌正确）；同一地址的源 B 不受影响。
	for i := range httpx.AuthFailureLimit {
		if code := post(keyedSrcA, "wrong"); code != http.StatusUnauthorized {
			t.Fatalf("source A failure %d: status %d, want 401", i+1, code)
		}
	}
	if code := post(keyedSrcA, "token-a"); code != http.StatusTooManyRequests {
		t.Fatalf("source A after 20 failures: status %d, want 429 even with the right token", code)
	}
	if code := post(keyedSrcB, "token-b"); code != http.StatusOK {
		t.Fatalf("source B from the same address must not be throttled: status %d", code)
	}
	// 「源存在」的结论有缓存：A 的 20 多次请求不应每次都为分桶多查一次库（处理器本身每次查一次）。
	if repo.lookups > 3*httpx.AuthFailureLimit {
		t.Fatalf("GetWebhook ran %d times for ~%d requests: the known-source cache is not working", repo.lookups, httpx.AuthFailureLimit+2)
	}
	// 伪造的源 ID：处理器应答 404（不计失败），分桶也不给单独的桶，窗口的表不增长。
	keys := window.Keys()
	for i := range 30 {
		fake := fmt.Sprintf("018f0000-0000-7000-8000-%012x", 0x100+i)
		if code := post(fake, "x"); code != http.StatusNotFound {
			t.Fatalf("fake source %d: status %d, want 404", i+1, code)
		}
	}
	if got := window.Keys(); got > keys+1 {
		t.Fatalf("window keys grew from %d to %d: fake source ids must share the address bucket", keys, got)
	}
	// 源 B 用错令牌刷满后，B 被封、A 依旧被封，但地址本身（伪造 ID）的桶与它们各自独立。
	now = now.Add(httpx.AuthFailureWindow)
	if code := post(keyedSrcA, "token-a"); code != http.StatusOK {
		t.Fatalf("source A after the window: status %d, want 200", code)
	}
}
