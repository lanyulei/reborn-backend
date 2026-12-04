package planeid

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

var (
	testSecret = strings.Repeat("k", 32)
	testKeys   = KeyringOf([]byte(testSecret))
)

func newVerifier(now time.Time) *Verifier {
	v := NewVerifier(testKeys)
	v.Now = func() time.Time { return now }
	return v
}

func signedRequest(t *testing.T, method, target string, body []byte, id Identity) *http.Request {
	t.Helper()
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req := httptest.NewRequest(method, target, rd)
	if err := NewSigner(testKeys).SignRequest(req, id, body); err != nil {
		t.Fatalf("SignRequest: %v", err)
	}
	return req
}

func TestSignVerifyRoundTrip(t *testing.T) {
	now := time.Now()
	in := Identity{UserID: "u1", Username: "alice", Service: "core", IssuedAt: now.Unix()}
	req := signedRequest(t, http.MethodPost, "http://plane/internal/v1/op?x=1", []byte(`{"a":1}`), in)
	var out Identity
	if err := newVerifier(now).Verify(req, &out); err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if out.UserID != "u1" || out.Username != "alice" || out.Service != "core" {
		t.Fatalf("round trip = %+v", out)
	}
	// 请求体核对后放回，处理器照常读到。
	got, _ := io.ReadAll(req.Body)
	if string(got) != `{"a":1}` {
		t.Fatalf("body after verify = %q", got)
	}
}

func TestVerifyFailures(t *testing.T) {
	now := time.Now()
	id := Identity{UserID: "u1", IssuedAt: now.Unix()}
	var out Identity

	// 过期 / 时钟超前。
	req := signedRequest(t, http.MethodGet, "http://plane/status", []byte{}, id)
	if err := newVerifier(now.Add(TTL+time.Second)).Verify(req, &out); !errors.Is(err, ErrExpired) {
		t.Fatalf("expired: %v", err)
	}
	if err := newVerifier(now.Add(-MaxClockSkew-time.Second)).Verify(req, &out); !errors.Is(err, ErrExpired) {
		t.Fatalf("future: %v", err)
	}
	// 另一把密钥：kid 不认识。
	other := NewVerifier(KeyringOf([]byte(strings.Repeat("x", 32))))
	other.Now = func() time.Time { return now }
	if err := other.Verify(req, &out); !errors.Is(err, ErrInvalid) {
		t.Fatalf("wrong key: %v", err)
	}
	// 没有头。
	if err := newVerifier(now).Verify(httptest.NewRequest(http.MethodGet, "http://plane/status", nil), &out); !errors.Is(err, ErrMissing) {
		t.Fatalf("missing: %v", err)
	}
	// 短密钥不能签；空身份不能签。
	if _, err := ParseKeyring("short"); !errors.Is(err, ErrInternalKey) {
		t.Fatalf("short key: %v", err)
	}
	if err := NewSigner(Keyring{}).Sign(http.Header{}, id, http.MethodGet, "/", NoBody); !errors.Is(err, ErrInternalKey) {
		t.Fatalf("empty keyring: %v", err)
	}
	if err := NewSigner(testKeys).Sign(http.Header{}, Identity{IssuedAt: now.Unix()}, http.MethodGet, "/", NoBody); err == nil {
		t.Fatal("empty identity must not sign")
	}
}

func TestVerifyRejectsTampering(t *testing.T) {
	now := time.Now()
	id := Identity{UserID: "u1", IssuedAt: now.Unix()}
	var out Identity

	// 换身份、保留旧签名。
	req := signedRequest(t, http.MethodPost, "http://plane/op", []byte(`{}`), id)
	forged := signedRequest(t, http.MethodPost, "http://plane/op", []byte(`{}`), Identity{UserID: "u1", IsAdmin: true, IssuedAt: now.Unix()})
	req.Header.Set(IdentityHeader, forged.Header.Get(IdentityHeader))
	if err := newVerifier(now).Verify(req, &out); !errors.Is(err, ErrInvalid) {
		t.Fatalf("tampered identity accepted: %v", err)
	}
	// 同一个头换到别的接口 / 别的方法 / 别的查询串。
	for _, target := range []string{"http://plane/other", "http://plane/op?admin=1"} {
		req = signedRequest(t, http.MethodPost, "http://plane/op", []byte(`{}`), id)
		moved := httptest.NewRequest(http.MethodPost, target, bytes.NewReader([]byte(`{}`)))
		moved.Header = req.Header
		if err := newVerifier(now).Verify(moved, &out); !errors.Is(err, ErrInvalid) {
			t.Fatalf("moved to %s accepted: %v", target, err)
		}
	}
	req = signedRequest(t, http.MethodPost, "http://plane/op", []byte(`{}`), id)
	moved := httptest.NewRequest(http.MethodDelete, "http://plane/op", bytes.NewReader([]byte(`{}`)))
	moved.Header = req.Header
	if err := newVerifier(now).Verify(moved, &out); !errors.Is(err, ErrInvalid) {
		t.Fatalf("method change accepted: %v", err)
	}
	// 换请求体。
	req = signedRequest(t, http.MethodPost, "http://plane/op", []byte(`{"n":1}`), id)
	swapped := httptest.NewRequest(http.MethodPost, "http://plane/op", bytes.NewReader([]byte(`{"n":2}`)))
	swapped.Header = req.Header
	if err := newVerifier(now).Verify(swapped, &out); !errors.Is(err, ErrInvalid) {
		t.Fatalf("body swap accepted: %v", err)
	}
	// 声明绑定了请求体的签名改成不绑定。
	req = signedRequest(t, http.MethodPost, "http://plane/op", []byte(`{}`), id)
	parts := strings.Split(req.Header.Get(SignatureHeader), ":")
	parts[3] = "-"
	req.Header.Set(SignatureHeader, strings.Join(parts, ":"))
	if err := newVerifier(now).Verify(req, &out); !errors.Is(err, ErrInvalid) {
		t.Fatalf("unbinding body accepted: %v", err)
	}
}

func TestVerifyRejectsReplay(t *testing.T) {
	now := time.Now()
	v := newVerifier(now)
	id := Identity{UserID: "u1", IssuedAt: now.Unix()}
	req := signedRequest(t, http.MethodPost, "http://plane/op", []byte(`{}`), id)
	again := httptest.NewRequest(http.MethodPost, "http://plane/op", bytes.NewReader([]byte(`{}`)))
	again.Header = req.Header.Clone()
	var out Identity
	if err := v.Verify(req, &out); err != nil {
		t.Fatalf("first: %v", err)
	}
	if err := v.Verify(again, &out); !errors.Is(err, ErrReplay) {
		t.Fatalf("replay: %v", err)
	}
	// 另一个进程（另一个 Verifier）没见过它：只能靠 TTL 兜底。
	if err := newVerifier(now).Verify(again, &out); err != nil {
		t.Fatalf("fresh verifier: %v", err)
	}
	// 窗口过去两代后记忆清空（此时也早已过期，这里只验证记忆本身）。
	var c nonceCache
	if !c.remember("n", now) || c.remember("n", now) {
		t.Fatal("nonce cache first/second")
	}
	if c.remember("n", now.Add(TTL)) { // 仍在上一代
		t.Fatal("nonce survived into previous generation but was accepted")
	}
	if !c.remember("n", now.Add(3*(TTL+MaxClockSkew))) {
		t.Fatal("nonce cache never forgets")
	}
}

func TestUnboundBodyAndProxyForm(t *testing.T) {
	now := time.Now()
	id := Identity{UserID: "u1", IssuedAt: now.Unix()}
	// 不绑定请求体（反向代理 / WebSocket）：请求体任意，但方法与 URI 仍受保护。
	h := http.Header{}
	if err := NewSigner(testKeys).Sign(h, id, http.MethodPut, "/internal/kube/api/v1/pods?watch=1", NoBody); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPut, "http://plane/internal/kube/api/v1/pods?watch=1", strings.NewReader("stream"))
	req.Header = h
	var out Identity
	if err := newVerifier(now).Verify(req, &out); err != nil {
		t.Fatalf("unbound: %v", err)
	}
	// 绝对形式的请求行（经正向代理）归一为路径形式。
	req = httptest.NewRequest(http.MethodPut, "http://plane/internal/kube/api/v1/pods?watch=1", nil)
	req.RequestURI = "http://plane/internal/kube/api/v1/pods?watch=1"
	req.Header = http.Header{}
	_ = NewSigner(testKeys).Sign(req.Header, id, http.MethodPut, "/internal/kube/api/v1/pods?watch=1", NoBody)
	if err := newVerifier(now).Verify(req, &out); err != nil {
		t.Fatalf("absolute form: %v", err)
	}
	// 请求体超过上限不读完、不放行。
	big := bytes.Repeat([]byte("a"), 64)
	req = signedRequest(t, http.MethodPost, "http://plane/op", big, id)
	v := newVerifier(now)
	v.MaxBody = 16
	if err := v.Verify(req, &out); !errors.Is(err, ErrBodyTooLarge) {
		t.Fatalf("too large: %v", err)
	}
}

func TestKeyringRotation(t *testing.T) {
	now := time.Now()
	id := Identity{Service: "core", IssuedAt: now.Unix()}
	oldSpec, newSpec := strings.Repeat("o", 32), strings.Repeat("n", 32)
	both, err := ParseKeyring(" " + newSpec + " , " + oldSpec + ",")
	if err != nil || both.Len() != 2 {
		t.Fatalf("ParseKeyring: %v / %d", err, both.Len())
	}
	oldOnly, _ := ParseKeyring(oldSpec)
	newOnly, _ := ParseKeyring(newSpec)
	verify := func(keys Keyring, req *http.Request) error {
		v := NewVerifier(keys)
		v.Now = func() time.Time { return now }
		var out Identity
		return v.Verify(req, &out)
	}
	// 老签名方（只有旧密钥）→ 已升级的校验方（新,旧）：仍通过。
	req := httptest.NewRequest(http.MethodGet, "http://plane/status", nil)
	_ = NewSigner(oldOnly).SignRequest(req, id, []byte{})
	if err := verify(both, req); err != nil {
		t.Fatalf("old signer vs both: %v", err)
	}
	// 升级后的签名方用新密钥签 → 只有旧密钥的校验方：拒绝（所以要先两边都配成「新,旧」）。
	req = httptest.NewRequest(http.MethodGet, "http://plane/status", nil)
	_ = NewSigner(both).SignRequest(req, id, []byte{})
	if err := verify(oldOnly, req); !errors.Is(err, ErrInvalid) {
		t.Fatalf("new signer vs old-only: %v", err)
	}
	if err := verify(newOnly, req); err != nil {
		t.Fatalf("new signer vs new-only: %v", err)
	}
	if kr, err := ParseKeyring(""); err != nil || !kr.Empty() {
		t.Fatalf("empty spec: %v %v", kr, err)
	}
}
