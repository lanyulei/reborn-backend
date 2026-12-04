package service

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/k8s/internal/biz"
	"github.com/lanyulei/reborn/backend/kit/httpx"
	"github.com/lanyulei/reborn/backend/kit/k8scontract"
	"github.com/lanyulei/reborn/backend/kit/throttle"
)

type denyTokens struct{ calls int }

func (d *denyTokens) Exchange(context.Context, string, string) (biz.AgentGrant, error) {
	d.calls++
	return biz.AgentGrant{}, biz.ErrAgentToken
}

func (d *denyTokens) Verify(context.Context, string, string) (biz.AgentGrant, error) {
	d.calls++
	return biz.AgentGrant{}, biz.ErrAgentToken
}

func (d *denyTokens) Alive(context.Context, []string) (map[string]struct{}, error) { return nil, nil }

type noTunnels struct{}

func (noTunnels) Serve(context.Context, string, string, string, net.Conn) error { return nil }

func do(t *testing.T, h http.Handler, method, path, auth, body string) (int, string) {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	out, _ := io.ReadAll(rec.Body)
	return rec.Code, string(out)
}

// 格式不对的令牌、不存在的令牌：应答完全相同；入口只有两个路径。
func TestAgentEntryUniformRejection(t *testing.T) {
	t.Parallel()
	tokens := &denyTokens{}
	h := NewAgentService(tokens, noTunnels{}, slog.New(slog.DiscardHandler)).Handler()
	wellFormed := "018f3e1a-0cd1-7000-8000-000000000001." + strings.Repeat("a", 43)

	c1, b1 := do(t, h, http.MethodGet, k8scontract.AgentConnectPath, "Bearer garbage", "")
	c2, b2 := do(t, h, http.MethodGet, k8scontract.AgentConnectPath, "Bearer "+wellFormed, "")
	c3, b3 := do(t, h, http.MethodGet, k8scontract.AgentConnectPath, "", "")
	if c1 != 401 || c2 != 401 || c3 != 401 || b1 != b2 || b2 != b3 {
		t.Fatalf("connect rejections differ: %d %q / %d %q / %d %q", c1, b1, c2, b2, c3, b3)
	}
	r1, rb1 := do(t, h, http.MethodPost, k8scontract.AgentRegisterPath, "", `{"token":"garbage"}`)
	r2, rb2 := do(t, h, http.MethodPost, k8scontract.AgentRegisterPath, "", `{"token":"`+wellFormed+`"}`)
	if r1 != 401 || r2 != 401 || rb1 != rb2 {
		t.Fatalf("register rejections differ: %d %q / %d %q", r1, rb1, r2, rb2)
	}
	if tokens.calls != 2 {
		t.Fatalf("malformed tokens must not reach the database: calls = %d", tokens.calls)
	}
	if c, _ := do(t, h, http.MethodPost, k8scontract.AgentRegisterPath, "", strings.Repeat("x", agentRegisterBodyLimit+10)); c != 400 {
		t.Fatalf("oversized register body: %d", c)
	}
	for _, p := range []string{"/", "/internal/v1/op/list", "/metrics", "/healthz", "/agent/v1/other"} {
		if c, _ := do(t, h, http.MethodGet, p, "", ""); c != 404 {
			t.Errorf("%s: status %d, want 404", p, c)
		}
	}
}

func TestClientIP(t *testing.T) {
	t.Parallel()
	s := NewAgentService(&denyTokens{}, noTunnels{}, slog.New(slog.DiscardHandler))
	req := httptest.NewRequest(http.MethodGet, k8scontract.AgentConnectPath, nil)
	req.RemoteAddr = "10.1.1.1:5555"
	req.Header.Set("X-Forwarded-For", "6.6.6.6, 7.7.7.7")
	if got := s.clientIP(req); got != "10.1.1.1" {
		t.Fatalf("without trusted proxies X-Forwarded-For must be ignored, got %s", got)
	}
	if err := s.TrustProxies([]string{"10.0.0.0/8"}); err != nil {
		t.Fatal(err)
	}
	if got := s.clientIP(req); got != "7.7.7.7" {
		t.Fatalf("behind a trusted proxy the last hop is the client, got %s", got)
	}
	req.RemoteAddr = "8.8.8.8:1"
	if got := s.clientIP(req); got != "8.8.8.8" {
		t.Fatalf("an untrusted peer cannot supply its own address, got %s", got)
	}
	if err := s.TrustProxies([]string{"not-a-cidr"}); err == nil {
		t.Fatal("invalid CIDR must be rejected")
	}
}

// 令牌 ID 不是 UUID：与其他无效令牌应答相同，且不查库。集群被停用：403，与令牌无效区分。
func TestAgentEntryTokenShapes(t *testing.T) {
	t.Parallel()
	tokens := &denyTokens{}
	h := NewAgentService(tokens, noTunnels{}, slog.New(slog.DiscardHandler)).Handler()
	notUUID := strings.Repeat("z", 36) + "." + strings.Repeat("a", 43)
	upper := "018F3E1A-0CD1-7000-8000-000000000001." + strings.Repeat("a", 43)
	for _, tok := range []string{notUUID, upper} {
		if c, _ := do(t, h, http.MethodGet, k8scontract.AgentConnectPath, "Bearer "+tok, ""); c != 401 {
			t.Fatalf("token %q: status %d, want 401", tok[:8], c)
		}
	}
	if tokens.calls != 0 {
		t.Fatalf("malformed token ids must not reach the database: calls = %d", tokens.calls)
	}
	disabled := NewAgentService(&disabledTokens{}, noTunnels{}, slog.New(slog.DiscardHandler)).Handler()
	wellFormed := "018f3e1a-0cd1-7000-8000-000000000001." + strings.Repeat("a", 43)
	if c, _ := do(t, disabled, http.MethodGet, k8scontract.AgentConnectPath, "Bearer "+wellFormed, ""); c != http.StatusForbidden {
		t.Fatalf("disabled cluster: status %d, want 403", c)
	}
}

type disabledTokens struct{ denyTokens }

func (*disabledTokens) Verify(context.Context, string, string) (biz.AgentGrant, error) {
	return biz.AgentGrant{}, biz.ErrAgentClusterDisabled
}

// 隧道入口的认证失败限量：同一来源连续 20 次令牌无效后，第 21 次 429（不再查库）；集群停用（403）不计失败；
// 窗口过后恢复；单个来源认证之前的并发也有上限。
func TestAgentEntryRateLimited(t *testing.T) {
	t.Parallel()
	tokens := &denyTokens{}
	s := NewAgentService(tokens, noTunnels{}, slog.New(slog.DiscardHandler))
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	s.failures = throttle.NewWindow(throttle.WindowOptions{Per: httpx.AuthFailureWindow, MaxFailures: httpx.AuthFailureLimit, Now: func() time.Time { return now }})
	h := s.Handler()
	wellFormed := "018f3e1a-0cd1-7000-8000-000000000001." + strings.Repeat("a", 43)
	for i := range httpx.AuthFailureLimit {
		if c, _ := do(t, h, http.MethodGet, k8scontract.AgentConnectPath, "Bearer "+wellFormed, ""); c != http.StatusUnauthorized {
			t.Fatalf("failure %d: status %d", i+1, c)
		}
	}
	calls := tokens.calls
	if c, _ := do(t, h, http.MethodGet, k8scontract.AgentConnectPath, "Bearer "+wellFormed, ""); c != http.StatusTooManyRequests || tokens.calls != calls {
		t.Fatalf("21st request: status %d, token lookups %d → %d; want 429 without a lookup", c, calls, tokens.calls)
	}
	now = now.Add(httpx.AuthFailureWindow)
	if c, _ := do(t, h, http.MethodGet, k8scontract.AgentConnectPath, "Bearer "+wellFormed, ""); c != http.StatusUnauthorized {
		t.Fatalf("after the window: status %d", c)
	}

	disabled := NewAgentService(&disabledTokens{}, noTunnels{}, slog.New(slog.DiscardHandler)).Handler()
	for range httpx.AuthFailureLimit + 1 {
		if c, _ := do(t, disabled, http.MethodGet, k8scontract.AgentConnectPath, "Bearer "+wellFormed, ""); c != http.StatusForbidden {
			t.Fatalf("a disabled cluster must keep answering 403: %d", c)
		}
	}

	// 认证前并发：同一来源第 agentMaxPerIP+1 个在途请求被拒。
	gated := NewAgentService(tokens, noTunnels{}, slog.New(slog.DiscardHandler))
	key := httpx.LimitKey("192.0.2.1")
	var leaves []func()
	for range agentMaxPerIP {
		leave, err := gated.inflight.Enter(context.Background(), key)
		if err != nil {
			t.Fatal(err)
		}
		leaves = append(leaves, leave)
	}
	req := httptest.NewRequest(http.MethodGet, k8scontract.AgentConnectPath, nil)
	req.RemoteAddr = "192.0.2.1:9"
	rec := httptest.NewRecorder()
	gated.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("concurrency gate: status %d", rec.Code)
	}
	for _, leave := range leaves {
		leave()
	}
}
