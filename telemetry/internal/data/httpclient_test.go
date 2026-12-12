package data

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/netguard"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
)

func target(url string) *biz.Target {
	return &biz.Target{
		Spec:    tc.DatasourceSpec{Connection: tc.Connection{URL: url, AuthType: tc.AuthBasic, Username: "reader"}},
		Secret:  "s3cr3t-pass",
		Headers: map[string]string{"X-Scope-OrgID": "tenant-key"},
	}
}

func TestClient(t *testing.T) {
	t.Parallel()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, pass, _ := r.BasicAuth()
		switch {
		case user != "reader" || pass != "s3cr3t-pass" || r.Header.Get("X-Scope-OrgID") != "tenant-key":
			w.WriteHeader(http.StatusUnauthorized)
		case r.URL.Path == "/base/redirect":
			http.Redirect(w, r, "http://elsewhere.invalid/", http.StatusFound)
		case r.URL.Path == "/base/bad":
			http.Error(w, "parse error\n at line 1", http.StatusBadRequest)
		default:
			_ = json.NewEncoder(w).Encode(map[string]string{"path": r.URL.Path, "q": r.URL.Query().Get("q")})
		}
	}))
	defer ts.Close()
	// 测试后端在回环地址上：策略显式放行。
	c := NewClient(netguard.Policy{}, nil)
	ctx := context.Background()

	var out struct{ Path, Q string }
	if err := c.DoJSON(ctx, target(ts.URL+"/base"), Call{Path: "/api/x", Query: map[string][]string{"q": {"a b"}}}, &out); err != nil || out.Path != "/base/api/x" || out.Q != "a b" {
		t.Fatalf("DoJSON = %+v, %v", out, err)
	}
	// 跳转不跟随（凭据不会被带到别的主机）：3xx 当作后端异常。
	if err := c.DoJSON(ctx, target(ts.URL+"/base"), Call{Path: "/redirect"}, nil); tc.ReasonOf(err) != tc.ReasonDatasourceUnreachable {
		t.Fatalf("redirect = %v", err)
	}
	if err := c.DoJSON(ctx, target(ts.URL+"/base"), Call{Path: "/bad"}, nil); tc.ReasonOf(err) != tc.ReasonQueryInvalid || !strings.Contains(err.Error(), "parse error at line 1") {
		t.Fatalf("400 = %v", err)
	}
	// 连不上：错误里不带凭据、URL 与后端地址，只有错误类别；地址只进日志。
	ts.Close()
	var logged strings.Builder
	c = NewClient(netguard.Policy{}, slog.New(slog.NewTextHandler(&logged, nil)))
	tgt := target(ts.URL + "/base")
	err := c.DoJSON(ctx, tgt, Call{Path: "/api/x", Query: map[string][]string{"q": {"keyword"}}}, nil)
	if tc.ReasonOf(err) != tc.ReasonDatasourceUnreachable || !strings.Contains(err.Error(), "connection refused") {
		t.Fatalf("closed server = %v", err)
	}
	host := strings.TrimPrefix(ts.URL, "http://") // 127.0.0.1:port
	_, port, _ := strings.Cut(host, ":")
	for _, leak := range []string{"s3cr3t-pass", "tenant-key", "keyword", "/api/x", host, "127.0.0.1", port, "dial tcp"} {
		if strings.Contains(err.Error(), leak) {
			t.Fatalf("error leaks %q: %v", leak, err)
		}
	}
	if !strings.Contains(logged.String(), host) {
		t.Fatalf("the backend address must be logged for operators: %s", logged.String())
	}
	for _, leak := range []string{"s3cr3t-pass", "tenant-key"} {
		if strings.Contains(logged.String(), leak) {
			t.Fatalf("log leaks %q: %s", leak, logged.String())
		}
	}
	// 出站策略拒绝的地址。
	strict := NewClient(netguard.Strict(), nil)
	if err := strict.DoJSON(ctx, tgt, Call{}, nil); tc.ReasonOf(err) != tc.ReasonDatasourceAddressBlocked {
		t.Fatalf("blocked = %v", err)
	}
}

// 传输层错误的说明只有类别：原文里的地址、主机名、端口一个都不能出现。
func TestTransportCategory(t *testing.T) {
	t.Parallel()
	dial := func(err error) error {
		return &net.OpError{Op: "dial", Net: "tcp", Addr: &net.TCPAddr{IP: net.ParseIP("10.1.2.3"), Port: 9200}, Err: err}
	}
	cases := []struct {
		err  error
		want string
	}{
		{dial(syscall.ECONNREFUSED), "connection refused"},
		{dial(syscall.EHOSTUNREACH), "unreachable"},
		{&net.DNSError{Err: "no such host", Name: "es.internal.corp", Server: "10.0.0.2:53", IsNotFound: true}, "DNS"},
		{&tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}}, "certificate verification failed"},
		{x509.HostnameError{Host: "es.internal.corp"}, "certificate verification failed"},
		{tls.RecordHeaderError{Msg: "first record does not look like a TLS handshake"}, "TLS handshake failed"},
		{errors.New("http: server gave HTTP response to HTTPS client"), "TLS handshake failed"},
		{dial(syscall.ECONNRESET), "connection closed"},
		{io.ErrUnexpectedEOF, "connection closed"},
		{fmt.Errorf("something about 10.1.2.3:9200 and es.internal.corp"), "connection failed"},
	}
	for _, c := range cases {
		got := transportCategory(c.err)
		if !strings.Contains(got, c.want) {
			t.Errorf("transportCategory(%v) = %q, want it to mention %q", c.err, got, c.want)
		}
		for _, leak := range []string{"10.1.2.3", "9200", "es.internal.corp", "10.0.0.2", "dial tcp"} {
			if strings.Contains(got, leak) {
				t.Errorf("transportCategory(%v) = %q leaks %q", c.err, got, leak)
			}
		}
	}
}
