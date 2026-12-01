package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/notifycontract"
)

func send(t *testing.T, cfg string, secret string) notifycontract.PluginSendResponse {
	t.Helper()
	body, _ := json.Marshal(notifycontract.PluginSendRequest{ //nolint:gosec // 测试用的假凭据
		Channel: notifycontract.PluginSendChannel{ID: "c1", Config: json.RawMessage(cfg)},
		Secret:  secret,
		Message: notifycontract.PluginSendMessage{Subject: "S", Body: "B", SendKey: "k-1"},
	})
	out, err := handle(context.Background(), notifycontract.PluginMethodSend, body)
	if err != nil {
		t.Fatalf("handle: %v", err)
	}
	var resp notifycontract.PluginSendResponse
	if err := json.Unmarshal(out, &resp); err != nil {
		t.Fatalf("response %q: %v", out, err)
	}
	return resp
}

func TestHandleClassifiesEndpointAnswers(t *testing.T) {
	var got struct {
		auth, key, body string
	}
	status, retryAfter := http.StatusOK, ""
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got.auth, got.key, got.body = r.Header.Get("Authorization"), r.Header.Get("Idempotency-Key"), string(b)
		if retryAfter != "" {
			w.Header().Set("Retry-After", retryAfter)
		}
		w.Header().Set("X-Request-Id", "req-9")
		w.WriteHeader(status)
	}))
	defer srv.Close()
	client = srv.Client()
	cfg := `{"url":"` + srv.URL + `/hook/secret-path","username":"reborn"}`

	if resp := send(t, cfg, "tok"); !resp.OK || resp.ProviderMsgID != "req-9" {
		t.Fatalf("2xx: %+v", resp)
	}
	if got.auth != "Bearer tok" || got.key != "k-1" || got.body != `{"text":"S\nB","username":"reborn"}` {
		t.Fatalf("outbound request: %+v", got)
	}
	status, retryAfter = http.StatusTooManyRequests, "7"
	if resp := send(t, cfg, ""); resp.OK || !resp.Retryable || resp.RetryAfterMS != 7000 {
		t.Fatalf("429: %+v", resp)
	}
	status, retryAfter = http.StatusBadGateway, ""
	if resp := send(t, cfg, ""); resp.OK || !resp.Retryable || resp.RetryAfterMS != 0 {
		t.Fatalf("502: %+v", resp)
	}
	status = http.StatusNotFound
	if resp := send(t, cfg, ""); resp.OK || resp.Retryable {
		t.Fatalf("404: %+v", resp)
	}

	// 连接不上：可重试，错误里不带地址（路径里常有令牌）。
	srv.Close()
	if resp := send(t, cfg, ""); resp.OK || !resp.Retryable || strings.Contains(resp.Error, "secret-path") {
		t.Fatalf("connection failure: %+v", resp)
	}
	// 配置有问题：不可重试，也不发请求。
	for _, bad := range []string{`{"url":"http://plain.example.com/x"}`, `{"url":""}`, `[1]`} {
		if resp := send(t, bad, ""); resp.OK || resp.Retryable {
			t.Errorf("config %s: %+v", bad, resp)
		}
	}
	if _, err := handle(context.Background(), "other", nil); err == nil {
		t.Fatal("unknown method must be an error")
	}
	if manifest.Validate() != nil {
		t.Fatalf("manifest: %v", manifest.Validate())
	}
}
