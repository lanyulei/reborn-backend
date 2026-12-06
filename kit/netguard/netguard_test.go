package netguard

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/kitconf"
)

func TestBlockedIP(t *testing.T) {
	t.Parallel()
	blocked := []string{
		"127.0.0.1", "127.255.255.254", "::1", "10.0.0.1", "172.16.5.5", "172.31.255.255", "192.168.1.1", "fc00::1", "fd12::1",
		"169.254.169.254", "fe80::1", "224.0.0.1", "ff02::1", "0.0.0.0", "::", "100.64.0.9", "100.127.255.255",
		"0.1.2.3", "198.18.0.1", "198.19.255.255", "240.0.0.1", "255.255.255.255",
		"64:ff9b::a00:1", "2002:a00:1::1",
		"::ffff:10.0.0.1", "::ffff:127.0.0.1", "::ffff:100.64.0.1",
		"fd00:ec2::254", "100.100.100.200", "192.0.0.192",
	}
	for _, s := range blocked {
		if !BlockedIP(net.ParseIP(s)) {
			t.Errorf("%s must be blocked", s)
		}
	}
	allowed := []string{"8.8.8.8", "1.1.1.1", "100.128.0.1", "172.32.0.1", "198.17.255.255", "198.20.0.1", "2606:4700::1111", "::ffff:8.8.8.8", "2001:db9::1", "64:ff9b::808:808"}
	for _, s := range allowed {
		if BlockedIP(net.ParseIP(s)) {
			t.Errorf("%s must be allowed", s)
		}
	}
	if !BlockedIP(nil) {
		t.Error("nil must be blocked")
	}
}

func TestUnsafeHost(t *testing.T) {
	t.Parallel()
	for _, h := range []string{"", "localhost", "LOCALHOST.", "a.localhost", "127.0.0.1", "[::1]", "::1", "10.0.0.1", "64:ff9b::7f00:1", "0.0.0.0"} {
		if !UnsafeHost(h) {
			t.Errorf("%q must be unsafe", h)
		}
	}
	for _, h := range []string{"hooks.example.com", "notlocalhost", "8.8.8.8", "2606:4700::1111", "localhost.example.com"} {
		if UnsafeHost(h) {
			t.Errorf("%q must be allowed", h)
		}
	}
}

// 策略按类放行：放私网不放回环、放回环不放链路本地；放行清单优先于一切；元数据地址只能经地址段放行。
func TestPolicyCategories(t *testing.T) {
	t.Parallel()
	private := Policy{BlockLoopback: true, BlockLinkLocal: true}
	if private.Blocked(net.ParseIP("10.0.0.1")) || private.Blocked(net.ParseIP("100.64.0.1")) || private.Blocked(net.ParseIP("fd12::1")) {
		t.Error("private addresses must pass when BlockPrivate is off")
	}
	if !private.Blocked(net.ParseIP("127.0.0.1")) || !private.Blocked(net.ParseIP("169.254.169.254")) || !private.Blocked(net.ParseIP("fd00:ec2::254")) {
		t.Error("loopback / link-local / metadata must still be blocked")
	}
	if !private.UnsafeHost("localhost") || private.UnsafeHost("10.0.0.1") {
		t.Error("literal check must follow the same policy")
	}
	loop := Policy{BlockPrivate: true, BlockLinkLocal: true}
	if loop.Blocked(net.ParseIP("::1")) || loop.UnsafeHost("localhost") || !loop.Blocked(net.ParseIP("192.168.1.1")) {
		t.Error("loopback policy")
	}
	open := Policy{}
	for _, s := range []string{"0.0.0.0", "224.0.0.1", "255.255.255.255", "198.18.0.1"} {
		if !open.Blocked(net.ParseIP(s)) {
			t.Errorf("%s must be blocked under any policy", s)
		}
	}
	allow := Strict()
	allow.Allow = []netip.Prefix{netip.MustParsePrefix("10.1.0.0/16"), netip.MustParsePrefix("169.254.169.254/32")}
	allow.AllowHosts = []string{"Registry.Internal."}
	if allow.Blocked(net.ParseIP("10.1.2.3")) || allow.Blocked(net.ParseIP("::ffff:10.1.2.3")) || allow.Blocked(net.ParseIP("169.254.169.254")) {
		t.Error("allow-listed prefixes must pass, including the metadata address when listed explicitly")
	}
	if !allow.Blocked(net.ParseIP("10.2.0.1")) || !allow.Blocked(net.ParseIP("169.254.169.253")) {
		t.Error("addresses outside the allow list stay blocked")
	}
	if allow.UnsafeHost("registry.internal") || !allow.UnsafeHost("other.localhost") {
		t.Error("allow-listed host names skip the literal check")
	}
}

func TestFromConf(t *testing.T) {
	t.Parallel()
	p, err := FromConf(nil)
	if err != nil || !p.BlockPrivate || !p.BlockLoopback || !p.BlockLinkLocal || len(p.Allow)+len(p.AllowHosts) != 0 {
		t.Fatalf("nil conf must be Strict: %+v, %v", p, err)
	}
	p, err = FromConf(&kitconf.Outbound{AllowPrivate: true, AllowLoopback: true, AllowCidrs: []string{" 169.254.0.0/16 ", ""}, AllowHosts: []string{"Hooks.Local."}})
	if err != nil {
		t.Fatal(err)
	}
	if p.BlockPrivate || p.BlockLoopback || !p.BlockLinkLocal {
		t.Errorf("flags = %+v", p)
	}
	if p.Blocked(net.ParseIP("169.254.169.254")) || p.Blocked(net.ParseIP("127.0.0.1")) || p.Blocked(net.ParseIP("10.0.0.1")) {
		t.Error("relaxed policy must pass private, loopback and the listed link-local range")
	}
	if !p.HostAllowed("hooks.local") {
		t.Error("allow_hosts must be normalized")
	}
	if _, err := FromConf(&kitconf.Outbound{AllowCidrs: []string{"10.0.0.0"}}); err == nil {
		t.Error("a bare address is not a CIDR and must fail assembly")
	}
}

// Provide：配置段缺失时仍是 Strict，但记一条 WARN；配置了就不提示。
func TestProvide(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	p, err := Provide(nil, logger)
	if err != nil || !p.BlockPrivate || !p.BlockLoopback || !p.BlockLinkLocal || len(p.Allow)+len(p.AllowHosts) != 0 {
		t.Fatalf("nil conf must still be Strict: %+v, %v", p, err)
	}
	if !strings.Contains(buf.String(), "level=WARN") || !strings.Contains(buf.String(), "outbound 未配置") {
		t.Fatalf("missing warning for unconfigured outbound: %q", buf.String())
	}
	buf.Reset()
	if _, err := Provide(&kitconf.Outbound{AllowPrivate: true}, logger); err != nil || buf.Len() != 0 {
		t.Fatalf("configured outbound must not warn: err=%v log=%q", err, buf.String())
	}
	if _, err := Provide(nil, nil); err != nil {
		t.Fatal(err)
	}
}

// Transport 遇到第三方库预置的 DialTLSContext（govmomi 的做法：直接 tls.Dial，不经 DialContext）时必须把它也换掉：
// Strict 策略下连回环 https 服务要被策略拒绝，而不是 TLS 失败或连上。
func TestTransportReplacesPresetDialTLS(t *testing.T) {
	t.Parallel()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }))
	defer srv.Close()
	bypass := func(_ context.Context, network, addr string) (net.Conn, error) {
		return tls.Dial(network, addr, &tls.Config{InsecureSkipVerify: true}) //nolint:gosec // 模拟库自带的绕过拨号
	}
	tr := &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, DialTLSContext: bypass} //nolint:gosec // 测试服务器自签证书
	NewDialer(Strict(), time.Second).Transport(tr)
	if _, err := (&http.Client{Transport: tr, Timeout: 3 * time.Second}).Get(srv.URL); !errors.Is(err, ErrHostBlocked) {
		t.Fatalf("strict transport with preset DialTLSContext: error = %v, want ErrHostBlocked", err)
	}
	// 放行策略下照常握手成功（TLSClientConfig 被沿用）。
	open := &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, DialTLSContext: bypass} //nolint:gosec // 同上
	NewDialer(Policy{}, time.Second).Transport(open)
	resp, err := (&http.Client{Transport: open, Timeout: 3 * time.Second}).Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.TLS == nil {
		t.Fatal("response must have come over TLS")
	}
	// 没有预置时不碰 DialTLSContext（标准库自己经 DialContext 建连再握手）。
	plain := NewDialer(Strict(), time.Second).Transport(&http.Transport{})
	if plain.DialTLSContext != nil {
		t.Fatal("DialTLSContext must stay nil when the base did not set it")
	}
	// 证书校验：ServerName 按目标主机补齐，对自签证书不跳过校验时握手必须失败于证书，而不是连不上。
	verify := &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12}, DialTLSContext: bypass}
	NewDialer(Policy{}, time.Second).Transport(verify)
	var certErr *tls.CertificateVerificationError
	if _, err := (&http.Client{Transport: verify, Timeout: 3 * time.Second}).Get(srv.URL); !errors.As(err, &certErr) {
		t.Fatalf("self-signed server with verification on: error = %v, want certificate verification error", err)
	}
}

type fakeResolver map[string][]net.IP

func (f fakeResolver) LookupIPAddr(_ context.Context, host string) ([]net.IPAddr, error) {
	out := make([]net.IPAddr, 0, len(f[host]))
	for _, ip := range f[host] {
		out = append(out, net.IPAddr{IP: ip})
	}
	return out, nil
}

func TestDialer(t *testing.T) {
	t.Parallel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cerr := ln.Close(); cerr != nil {
			t.Errorf("close listener: %v", cerr)
		}
	}()
	_, port, _ := net.SplitHostPort(ln.Addr().String())
	ctx := context.Background()

	d := NewDialer(Strict(), time.Second)
	d.Resolver = fakeResolver{
		"rebind.example.com": {net.ParseIP("127.0.0.1")},
		// 混合记录：有一个内网地址就整体拒绝，不去连那个公网地址。
		"mixed.example.com": {net.ParseIP("8.8.8.8"), net.ParseIP("10.0.0.1")},
		"nat64.example.com": {net.ParseIP("64:ff9b::7f00:1")},
		"empty.example.com": nil,
		"allowed.local":     {net.ParseIP("127.0.0.1")},
	}
	for _, host := range []string{"rebind.example.com", "mixed.example.com", "nat64.example.com"} {
		if _, err := d.DialContext(ctx, "tcp", net.JoinHostPort(host, port)); !errors.Is(err, ErrHostBlocked) {
			t.Errorf("%s: error = %v, want ErrHostBlocked", host, err)
		}
	}
	// 字面 IP 同样经解析器校验（标准解析器对字面 IP 原样返回）。
	d2 := NewDialer(Strict(), time.Second)
	if _, err := d2.DialContext(ctx, "tcp", net.JoinHostPort("127.0.0.1", port)); !errors.Is(err, ErrHostBlocked) {
		t.Errorf("literal loopback: error = %v, want ErrHostBlocked", err)
	}
	if _, err := d.DialContext(ctx, "tcp", net.JoinHostPort("empty.example.com", port)); err == nil || errors.Is(err, ErrHostBlocked) {
		t.Errorf("no address: error = %v, want a plain error", err)
	}
	if _, err := d.DialContext(ctx, "tcp", "no-port"); err == nil {
		t.Error("malformed address must fail")
	}
	// 放宽的策略：回环放行后能连上；主机名在放行清单里时不判定解析结果。
	relaxed := NewDialer(Policy{BlockPrivate: true, BlockLinkLocal: true}, time.Second)
	conn, err := relaxed.DialContext(ctx, "tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("relaxed dial error = %v", err)
	}
	_ = conn.Close()
	d.Policy.AllowHosts = []string{"allowed.local"}
	// 放行的主机名走系统解析（allowed.local 解析不到）：只要不是 ErrHostBlocked 就说明没有被策略拦下。
	if _, err := d.DialContext(ctx, "tcp", net.JoinHostPort("allowed.local", port)); errors.Is(err, ErrHostBlocked) {
		t.Errorf("allow-listed host must not be blocked: %v", err)
	}
	d.AllowInsecure = true
	conn, err = d.DialContext(ctx, "tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("AllowInsecure dial error = %v", err)
	}
	_ = conn.Close()
}

// NewClient / Transport：拨号经策略；跳转不跟随；代理被清掉。
func TestNewClient(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }))
	defer srv.Close()
	strict := NewClient(Strict(), time.Second)
	if _, err := strict.Get(srv.URL); !errors.Is(err, ErrHostBlocked) {
		t.Fatalf("strict client to loopback: error = %v, want ErrHostBlocked", err)
	}
	open := NewClient(Policy{}, time.Second)
	resp, err := open.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	tr, ok := open.Transport.(*http.Transport)
	if !ok || tr.Proxy != nil || tr.DialContext == nil {
		t.Fatal("transport must have no proxy and a guarded dialer")
	}
	base := &http.Transport{Proxy: http.ProxyFromEnvironment, MaxIdleConns: 3}
	if got := Transport(Strict(), base); got != base || got.Proxy == nil || got.MaxIdleConns != 3 || got.DialContext == nil {
		t.Fatal("Transport must keep base settings (including the caller's proxy) and only replace the dialer")
	}
}
