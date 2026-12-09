package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// 认证失败来源键：没带 / 解析不出令牌按地址；令牌里的节点 ID 真实存在才按 node:<id>@<addr> 计，伪造的 ID 按地址。
func TestRunnerSourceKey(t *testing.T) {
	t.Parallel()
	const id = "018f0000-0000-7000-8000-0000000000a1"
	const unknown = "018f0000-0000-7000-8000-0000000000ff"
	known := func(_ context.Context, got string) bool { return got == id }
	key := runnerSourceKey(known)
	req := httptest.NewRequest(http.MethodPost, "/x", nil)
	req.RemoteAddr = "203.0.113.9:4000"
	if got := key(req); got != "203.0.113.9" {
		t.Fatalf("no token: key = %q, want the source address", got)
	}
	req.Header.Set("Authorization", "Bearer not-a-token")
	if got := key(req); got != "203.0.113.9" {
		t.Fatalf("unparsable token: key = %q, want the source address", got)
	}
	req.Header.Set("Authorization", "bearer "+unknown+"."+strings.Repeat("s", 43))
	if got := key(req); got != "203.0.113.9" {
		t.Fatalf("unknown runner id: key = %q, want the source address", got)
	}
	req.Header.Set("Authorization", "bearer "+id+"."+strings.Repeat("s", 43))
	if got := key(req); got != "node:"+id+"@203.0.113.9" {
		t.Fatalf("runner token: key = %q", got)
	}
	if got := runnerSourceKey(nil)(req); got != "203.0.113.9" {
		t.Fatalf("without a lookup: key = %q, want the source address", got)
	}
	req.RemoteAddr = ""
	if got := key(req); got != "node:"+id {
		t.Fatalf("runner token without address: key = %q", got)
	}
}
