// Package netguard 出站请求的目标地址防护（SSRF）：服务端按用户 / 管理员配置的地址发起请求时
// （Webhook 回调、通知渠道、Helm 仓库、监控数据源、云采集 endpoint、模型接口、S3……），不允许指向
// 本机、内网或经转换前缀可绕到内网的地址。
//
// 规则由 Policy 表达（拒私网 / 拒回环 / 拒链路本地，外加按地址段与主机名的放行清单），一份策略两道门：
// 保存配置时校验字面量（Policy.UnsafeHost）；每次连接时对解析出的真实地址再校验（Dialer.DialContext，
// 免疫 DNS 重绑定）。各服务的策略由配置 kitconf.Outbound 经 FromConf 得到，缺省 Strict（三类全拒）。
// 平台内部地址（core ↔ 数据面、执行节点 → 引擎）不套本包。
package netguard

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/kitconf"
)

// ErrHostBlocked 目标解析到不允许的地址：确定性失败，重试无益。
var ErrHostBlocked = errors.New("host resolves to a private or local address")

// DefaultDialTimeout Transport / NewClient 的建连超时（AGENTS §7：出站 ≤3s 的口径只约束整次请求，
// 建连给到 5s 以容忍跨地域的 TLS 对端）。
const DefaultDialTimeout = 5 * time.Second

// Policy 出站地址策略。零值 = 只拒绝任何策略下都不允许的地址（未指定、组播、保留段），其余全放。
type Policy struct {
	// BlockPrivate 拒绝私网：10/8、172.16/12、192.168/16、100.64/10（运营商级 NAT）、fc00::/7。
	BlockPrivate bool
	// BlockLoopback 拒绝回环：127/8、::1 以及字面量 localhost / *.localhost。
	BlockLoopback bool
	// BlockLinkLocal 拒绝链路本地：169.254/16（含云元数据 169.254.169.254）、fe80::/10，以及不在链路本地段里的
	// 云元数据地址（fd00:ec2::254、100.100.100.200、192.0.0.192）。
	BlockLinkLocal bool
	// Allow 显式放行的地址段，优先于全部拒绝规则。
	Allow []netip.Prefix
	// AllowHosts 显式放行的主机名（不区分大小写、忽略结尾的点）：字面量校验与连接时校验都跳过。
	AllowHosts []string // 放行的主机名：**解析到任何地址都放行**（连接时不再按解析结果判定），只给完全可控的内网域名用
}

// Strict 用户 / 管理员可配置地址的缺省策略：私网、回环、链路本地全拒。
func Strict() Policy { return Policy{BlockPrivate: true, BlockLoopback: true, BlockLinkLocal: true} }

// FromConf 以 Strict 为底，按配置放宽：allow_private / allow_loopback 分别放行私网与回环，allow_cidrs /
// allow_hosts 进放行清单。链路本地与云元数据地址只能经 allow_cidrs 放行。地址段写错即装配失败。
func FromConf(o *kitconf.Outbound) (Policy, error) {
	p := Strict()
	if o.GetAllowPrivate() {
		p.BlockPrivate = false
	}
	if o.GetAllowLoopback() {
		p.BlockLoopback = false
	}
	for _, raw := range o.GetAllowCidrs() {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		prefix, err := netip.ParsePrefix(raw)
		if err != nil {
			return Policy{}, fmt.Errorf("outbound.allow_cidrs: %q is not a CIDR", raw)
		}
		p.Allow = append(p.Allow, prefix.Masked())
	}
	for _, h := range o.GetAllowHosts() {
		if h = normalizeHost(h); h != "" {
			p.AllowHosts = append(p.AllowHosts, h)
		}
	}
	return p, nil
}

// UnconfiguredWarning 配置里没有 outbound 段时各服务启动打出的提示（Provide 使用；各服务 README 的升级说明用同一句）。
const UnconfiguredWarning = "outbound 未配置：出站只允许公网地址，内网 SMTP / 时序库 / Chart 仓库 / vCenter / 模型服务 / 对象存储要在 outbound 里放行"

// Provide 各服务 wire 注入 Policy 的 provider：同 FromConf，另在配置段缺失（o == nil）时记一条 WARN——缺省口径
// 不变（Strict），但「没写 outbound」在升级后会让原本连得上的内网目标被拒，静默变严不好排查。logger 为 nil 时不记。
func Provide(o *kitconf.Outbound, logger *slog.Logger) (Policy, error) {
	if o == nil && logger != nil {
		logger.Warn(UnconfiguredWarning)
	}
	return FromConf(o)
}

// 任何策略下都不允许的地址段：不是可路由的公网单播地址，也不是任何合法的内网部署会用到的段。
var alwaysBlocked = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),     // 「本网络」
	netip.MustParsePrefix("198.18.0.0/15"), // 基准测试
	netip.MustParsePrefix("240.0.0.0/4"),   // 保留（含广播）
}

// 不在链路本地段里的云元数据服务地址：AWS IMDS 的 IPv6 地址、阿里云、Oracle Cloud。
var metadataAddrs = []netip.Addr{
	netip.MustParseAddr("fd00:ec2::254"),
	netip.MustParseAddr("100.100.100.200"),
	netip.MustParseAddr("192.0.0.192"),
}

var (
	cgnat      = netip.MustParsePrefix("100.64.0.0/10")
	nat64      = netip.MustParsePrefix("64:ff9b::/96") // RFC 6052：末 4 字节是被映射的 IPv4 地址
	sixToFour  = netip.MustParsePrefix("2002::/16")    // RFC 3056：第 3–6 字节是被映射的 IPv4 地址
	maxUnwraps = 2
)

// Check 判定一个解析出的地址；nil = 允许。IPv4 映射 / NAT64 / 6to4 地址按其内含的 IPv4 地址判定
// （否则经这些前缀能绕到内网）。返回的错误包着 ErrHostBlocked。
func (p Policy) Check(ip net.IP) error {
	addr, ok := netip.AddrFromSlice(ip)
	if !ok {
		return fmt.Errorf("%w: invalid address", ErrHostBlocked)
	}
	return p.check(addr.Unmap(), 0)
}

func (p Policy) check(addr netip.Addr, depth int) error {
	if addr.Is6() && depth < maxUnwraps {
		b := addr.As16()
		switch {
		case nat64.Contains(addr):
			return p.check(netip.AddrFrom4([4]byte(b[12:16])), depth+1)
		case sixToFour.Contains(addr):
			return p.check(netip.AddrFrom4([4]byte(b[2:6])), depth+1)
		}
	}
	for _, prefix := range p.Allow {
		if prefix.Contains(addr) {
			return nil
		}
	}
	switch {
	case addr.IsUnspecified():
		return fmt.Errorf("%w: %s is the unspecified address", ErrHostBlocked, addr)
	case addr.IsMulticast() || addr.IsInterfaceLocalMulticast():
		return fmt.Errorf("%w: %s is a multicast address", ErrHostBlocked, addr)
	case containsAny(alwaysBlocked, addr):
		return fmt.Errorf("%w: %s is a reserved address", ErrHostBlocked, addr)
	case addr.IsLoopback():
		if p.BlockLoopback {
			return fmt.Errorf("%w: %s is a loopback address", ErrHostBlocked, addr)
		}
	case addr.IsLinkLocalUnicast() || isMetadata(addr):
		if p.BlockLinkLocal {
			return fmt.Errorf("%w: %s is a link-local or metadata address", ErrHostBlocked, addr)
		}
	case addr.IsPrivate() || cgnat.Contains(addr):
		if p.BlockPrivate {
			return fmt.Errorf("%w: %s is a private address", ErrHostBlocked, addr)
		}
	}
	return nil
}

func containsAny(prefixes []netip.Prefix, addr netip.Addr) bool {
	for _, prefix := range prefixes {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

func isMetadata(addr netip.Addr) bool {
	for _, m := range metadataAddrs {
		if m == addr {
			return true
		}
	}
	return false
}

// Blocked 报告地址是否不允许作为出站请求的目标（Check 的布尔形态）。nil 视为不允许。
func (p Policy) Blocked(ip net.IP) bool { return p.Check(ip) != nil }

// HostAllowed 报告主机名是否在放行清单里。
func (p Policy) HostAllowed(host string) bool {
	h := normalizeHost(host)
	for _, a := range p.AllowHosts {
		if a == h {
			return true
		}
	}
	return false
}

// UnsafeHost 对主机名做字面量校验（保存配置时的第一道门）：空不允许；localhost / *.localhost 按回环；
// 字面 IP 按 Check；放行清单里的主机名放行。其它主机名不在这里解析——解析结果在连接时校验。
func (p Policy) UnsafeHost(host string) bool {
	h := normalizeHost(host)
	if h == "" {
		return true
	}
	if p.HostAllowed(h) {
		return false
	}
	if h == "localhost" || strings.HasSuffix(h, ".localhost") {
		return p.BlockLoopback
	}
	if addr, err := netip.ParseAddr(strings.Trim(h, "[]")); err == nil {
		return p.check(addr.Unmap().WithZone(""), 0) != nil
	}
	return false
}

func normalizeHost(host string) string {
	return strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
}

// BlockedIP 报告地址在 Strict 策略下是否不允许（兼容入口；新代码用 Policy.Blocked）。
func BlockedIP(ip net.IP) bool { return Strict().Blocked(ip) }

// UnsafeHost 在 Strict 策略下做字面量校验（兼容入口；新代码用 Policy.UnsafeHost）。
func UnsafeHost(host string) bool { return Strict().UnsafeHost(host) }

// Resolver 域名解析（*net.Resolver 满足；测试可替换）。
type Resolver interface {
	LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error)
}

// Dialer 带地址防护的拨号器：先解析、按 Policy 逐地址校验，再连接。任一解析地址不允许即整体拒绝
// （不能「挑一个公网地址连」——对端可返回混合记录诱导）。零值不可用，经 NewDialer 构造。
type Dialer struct {
	// Policy 地址策略。
	Policy Policy
	// Resolver 域名解析器。
	Resolver Resolver
	// AllowInsecure 跳过地址校验（仅测试脚手架使用）。
	AllowInsecure bool
	// Check 可选的额外检查：策略放行之后，以每个解析出的地址调用；返回非 nil 即拒绝整次连接
	// （错误包成 ErrHostBlocked）。给调用方叠加自己的规则或在测试里观察解析结果。可能被并发调用。
	Check func(ip net.IP) error

	dialer *net.Dialer
}

// NewDialer 构造拨号器；timeout 为单次建连超时（≤0 取 DefaultDialTimeout）。
func NewDialer(p Policy, timeout time.Duration) *Dialer {
	if timeout <= 0 {
		timeout = DefaultDialTimeout
	}
	return &Dialer{Policy: p, Resolver: net.DefaultResolver, dialer: &net.Dialer{Timeout: timeout, KeepAlive: 30 * time.Second}}
}

// DialContext 可直接用作 http.Transport.DialContext。目标不允许时返回的错误包着
// ErrHostBlocked，信息里带主机名与命中的地址（不含 URL 的路径 / 查询串）。
func (d *Dialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	if d.AllowInsecure || d.Policy.HostAllowed(host) {
		return d.dialer.DialContext(ctx, network, addr)
	}
	ips, err := d.Resolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, err
	}
	if len(ips) == 0 {
		return nil, fmt.Errorf("host %q resolves to no address", host)
	}
	for _, ip := range ips {
		if err := d.Policy.Check(ip.IP); err != nil {
			return nil, fmt.Errorf("%w (%s)", err, host)
		}
		if d.Check != nil {
			if err := d.Check(ip.IP); err != nil {
				return nil, fmt.Errorf("%w: %v (%s)", ErrHostBlocked, err, host)
			}
		}
	}
	var last error
	for _, ip := range ips {
		conn, err := d.dialer.DialContext(ctx, network, net.JoinHostPort(ip.IP.String(), port))
		if err == nil {
			return conn, nil
		}
		last = err
	}
	return nil, last
}

// DialTLSContext 经本拨号器建 TCP 连接后在其上完成 TLS 握手（随 ctx 取消）：给需要自管 TLS 拨号的
// 调用方（Transport 里被第三方库预置了 DialTLSContext 的场合）。cfg 为握手配置；ServerName 为空时按
// addr 的主机名补上（证书校验与 SNI 都要它，addr 是「host:port」）。cfg 不被修改。
func (d *Dialer) DialTLSContext(ctx context.Context, network, addr string, cfg *tls.Config) (net.Conn, error) {
	raw, err := d.DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	if cfg == nil {
		cfg = &tls.Config{MinVersion: tls.VersionTLS12}
	} else {
		cfg = cfg.Clone()
	}
	if cfg.ServerName == "" {
		if host, _, err := net.SplitHostPort(addr); err == nil {
			cfg.ServerName = host
		}
	}
	conn := tls.Client(raw, cfg)
	if err := conn.HandshakeContext(ctx); err != nil {
		_ = raw.Close()
		return nil, err
	}
	return conn, nil
}

// Transport 把 base 的 DialContext 换成本拨号器（base 为 nil 时给一份保守缺省：不读环境变量代理、
// 连接复用上限、握手 / 响应头超时），返回 base 本身。base 上若已被预置了 DialTLS / DialTLSContext
// （govmomi 等库在构造 Transport 时会设），http.Transport 对 https 目标只走它、不经 DialContext——
// 这里一并换成「本拨号器建连 + 按 base.TLSClientConfig 握手」，否则 https 出站整个绕开策略。
func (d *Dialer) Transport(base *http.Transport) *http.Transport {
	if base == nil {
		base = &http.Transport{
			Proxy:                 nil,
			MaxIdleConns:          16,
			MaxIdleConnsPerHost:   4,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   DefaultDialTimeout,
			ResponseHeaderTimeout: 30 * time.Second,
			ForceAttemptHTTP2:     true,
		}
	}
	base.DialContext = d.DialContext
	if base.DialTLS != nil || base.DialTLSContext != nil { //nolint:staticcheck // DialTLS 已弃用，但第三方库仍可能设它
		base.DialTLS = nil //nolint:staticcheck // 同上
		base.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			return d.DialTLSContext(ctx, network, addr, base.TLSClientConfig)
		}
	}
	// 注意：base.Proxy 原样保留。经代理出站时由代理解析并连接目标，本拨号器判定的是代理的地址——
	// 需要走代理的出站（模型 / embedding 接口）应当在代理上做目标地址限制。缺省 Transport 不读环境变量代理。
	return base
}

// Transport 以策略 p 与缺省建连超时包装 base（见 Dialer.Transport）。
func Transport(p Policy, base *http.Transport) *http.Transport {
	return NewDialer(p, DefaultDialTimeout).Transport(base)
}

// NewClient 按策略构造出站客户端：不跟随跳转（跳转目标可能换主机，凭据会被带走；需要跳转的调用方自己设
// CheckRedirect——跳转后的连接同样经过本拨号器）、整次请求超时 timeout（≤0 = 不限，由调用方 ctx 约束）。
func NewClient(p Policy, timeout time.Duration) *http.Client {
	return &http.Client{
		Transport:     Transport(p, nil),
		Timeout:       max(timeout, 0),
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}
