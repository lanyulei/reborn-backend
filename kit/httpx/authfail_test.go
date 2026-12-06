package httpx

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/throttle"
)

// 连续认证失败 AuthFailureLimit 次后，第 21 次 429（不进处理器）；别的来源不受影响；窗口过后恢复；
// 不在 statuses 里的状态码不计失败；成功的请求不计。
func TestAuthFailureFilter(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	window := throttle.NewWindow(throttle.WindowOptions{Per: AuthFailureWindow, MaxFailures: AuthFailureLimit, Now: func() time.Time { return now }})
	calls := 0
	h := AuthFailureFilter(window, nil, http.StatusUnauthorized)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		switch r.URL.Path {
		case "/ok", "/healthz", "/livez", "/metrics":
			_, _ = w.Write([]byte("ok"))
		case "/forbidden":
			http.Error(w, "no", http.StatusForbidden)
		default:
			http.Error(w, "bad token", http.StatusUnauthorized)
		}
	}))
	do := func(remote, path string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, path, nil)
		req.RemoteAddr = remote
		h.ServeHTTP(rec, req)
		return rec
	}
	for i := range AuthFailureLimit {
		if rec := do("10.0.0.1:1000", "/auth"); rec.Code != http.StatusUnauthorized {
			t.Fatalf("failure %d: status %d", i+1, rec.Code)
		}
	}
	rec := do("10.0.0.1:1001", "/ok")
	if rec.Code != http.StatusTooManyRequests || calls != AuthFailureLimit {
		t.Fatalf("21st request: status %d, handler calls %d; want 429 without reaching the handler", rec.Code, calls)
	}
	// 探活 / 指标端点对被封来源仍直通（探针常与客户端共用出口）。
	for _, p := range []string{"/healthz", "/livez", "/metrics"} {
		if rec := do("10.0.0.1:1002", p); rec.Code != http.StatusOK {
			t.Fatalf("%s from a blocked source = %d, want 200 passthrough", p, rec.Code)
		}
	}
	if calls != AuthFailureLimit+3 {
		t.Fatalf("probe paths must reach the handler: calls = %d", calls)
	}
	if !strings.Contains(rec.Body.String(), `"reason":"RATELIMIT"`) || rec.Header().Get("Retry-After") != "60" {
		t.Fatalf("429 body / headers: %s %v", rec.Body.String(), rec.Header())
	}
	if rec := do("10.0.0.2:1000", "/ok"); rec.Code != http.StatusOK {
		t.Fatalf("other source: status %d", rec.Code)
	}
	now = now.Add(AuthFailureWindow)
	if rec := do("10.0.0.1:1002", "/ok"); rec.Code != http.StatusOK {
		t.Fatalf("after the window: status %d", rec.Code)
	}
	// 403 不在本过滤器的 statuses 里：不计失败。
	for range AuthFailureLimit + 1 {
		if rec := do("10.0.0.3:1", "/forbidden"); rec.Code != http.StatusForbidden {
			t.Fatalf("forbidden must pass through: %d", rec.Code)
		}
	}
	// 缺省 statuses：401 与 403 都计。
	both := AuthFailureFilter(window, nil)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "no", http.StatusForbidden) }))
	for range AuthFailureLimit {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.RemoteAddr = "10.0.0.4:1"
		both.ServeHTTP(rec, req)
	}
	rec = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.RemoteAddr = "10.0.0.4:2"
	both.ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("403 must count by default: %d", rec.Code)
	}
}

// 被接管的连接（WebSocket 升级）按成功计；Unwrap 让 ResponseController 的 SetReadDeadline 到达底层连接。
func TestAuthFailureFilter_Hijack(t *testing.T) {
	t.Parallel()
	window := NewAuthFailureWindow()
	var deadlineErr error
	srv := httptest.NewServer(AuthFailureFilter(window, nil)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		deadlineErr = http.NewResponseController(w).SetReadDeadline(time.Now().Add(time.Second))
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Errorf("hijack: %v", err)
			return
		}
		_, _ = conn.Write([]byte("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\n\r\n"))
		_ = conn.Close()
	})))
	defer srv.Close()
	for range AuthFailureLimit + 1 {
		resp, err := http.Get(srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusSwitchingProtocols {
			t.Fatalf("status %d", resp.StatusCode)
		}
		_ = resp.Body.Close()
	}
	if deadlineErr != nil {
		t.Fatalf("SetReadDeadline through the wrapper: %v", deadlineErr)
	}
}

func TestSourceKeyAndClientIP(t *testing.T) {
	t.Parallel()
	if LimitKey("2001:db8:1:2:aaaa::1") != LimitKey("2001:db8:1:2:bbbb::2") {
		t.Fatal("addresses in one IPv6 /64 must share a key")
	}
	if LimitKey("2001:db8:1:2::1") == LimitKey("2001:db8:1:3::1") || LimitKey("10.0.0.1") == LimitKey("10.0.0.2") {
		t.Fatal("different /64s and different IPv4 addresses are keyed apart")
	}
	if LimitKey("::ffff:10.0.0.1") != "10.0.0.1" || LimitKey("fe80::1%eth0") != LimitKey("fe80::2") {
		t.Fatal("IPv4-mapped and zoned addresses are normalized")
	}
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.RemoteAddr = "10.1.1.1:5555"
	req.Header.Set("X-Forwarded-For", "6.6.6.6, 7.7.7.7")
	if got := ClientIP(req, nil); got != "10.1.1.1" {
		t.Fatalf("without trusted proxies the peer address wins: %s", got)
	}
	trusted, err := ParseTrustedProxies([]string{" 10.1.0.0/16 ", ""})
	if err != nil {
		t.Fatal(err)
	}
	if got := ClientIP(req, trusted); got != "7.7.7.7" {
		t.Fatalf("behind a trusted proxy the last hop wins: %s", got)
	}
	req.Header.Set("X-Forwarded-For", "garbage")
	if got := ClientIP(req, trusted); got != "10.1.1.1" {
		t.Fatalf("unparseable hop falls back to the peer: %s", got)
	}
	req.RemoteAddr = "10.2.1.1:1"
	req.Header.Set("X-Forwarded-For", "6.6.6.6")
	if got := SourceKey(trusted)(req); got != "10.2.1.1" {
		t.Fatalf("peer outside the trusted ranges: %s", got)
	}
	req.RemoteAddr = "pipe"
	if got := SourceKey(nil)(req); got != "" {
		t.Fatalf("no address = no key: %q", got)
	}
	if _, err := ParseTrustedProxies([]string{"10.1.1.1"}); err == nil {
		t.Fatal("a bare address is not a CIDR")
	}
}
