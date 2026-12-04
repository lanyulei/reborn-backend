// Package clientip 从 TCP 对端地址与 X-Forwarded-For 判定客户端来源地址：登录失败限速、匿名接口限速、
// 审计来源与集群代理入口共用同一口径。
//
// 可信代理清单来自配置 server.trusted_proxies（环境变量 REBORN_TRUSTED_PROXIES 经占位符注入），由 wire 构造
// 一个 *Proxies 注入传输层：HTTP 过滤器对每个请求判定一次并把结果放进 ctx（WithIP），service 层用 FromContext
// 读取；本包不读环境变量、没有进程级单例。
package clientip

import (
	"context"
	"log/slog"
	"net"
	"net/netip"
	"strings"
)

// configKey 日志里标注清单来源的配置键。
const configKey = "server.trusted_proxies"

// Proxies 可信代理清单；nil / 空清单表示未启用严格模式。构造后只读，可并发使用。
type Proxies struct {
	nets []netip.Prefix
}

// New 由配置项 server.trusted_proxies 构造清单：每一项是 CIDR 或单个 IP，一项里也可以是逗号分隔的多个
// （环境变量一次给出整份清单时的写法）。解析不了的条目记 WARN 后忽略；没有任何有效条目时返回 nil
// （不启用严格模式）——严格模式下清单为空等于谁的 X-Forwarded-For 都不信，反向代理后面的全部用户会并成同一个
// 限速键、一人打满全员被拒，宁可退回既有口径并在日志里说明。
func New(entries []string, logger *slog.Logger) *Proxies {
	return Parse(strings.Join(entries, ","), logger)
}

// Parse 解析逗号分隔的清单（New 的纯解析部分）。
func Parse(raw string, logger *slog.Logger) *Proxies {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	ctx := context.Background() // 启动期日志，没有请求上下文
	tp := &Proxies{}
	for item := range strings.SplitSeq(raw, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		if p, err := netip.ParsePrefix(item); err == nil {
			// 规整成网络地址并去掉 IPv4-mapped 形态，与 contains 里对地址的处理一致。
			tp.nets = append(tp.nets, netip.PrefixFrom(p.Addr().Unmap(), unmappedBits(p)).Masked())
			continue
		}
		if a, err := netip.ParseAddr(item); err == nil {
			a = a.Unmap()
			tp.nets = append(tp.nets, netip.PrefixFrom(a, a.BitLen()))
			continue
		}
		logger.WarnContext(ctx, "ignoring invalid trusted proxy entry", "config", configKey, "entry", item)
	}
	if len(tp.nets) == 0 {
		logger.WarnContext(ctx, "no valid trusted proxy entry, X-Forwarded-For handling stays in legacy mode", "config", configKey)
		return nil
	}
	logger.InfoContext(ctx, "X-Forwarded-For is trusted only from the configured proxies", "config", configKey, "entries", len(tp.nets))
	return tp
}

// unmappedBits 前缀长度：::ffff:a.b.c.d/N（N ≥ 96）换算成 IPv4 的 N-96，其余原样。
func unmappedBits(p netip.Prefix) int {
	if p.Addr().Is4In6() && p.Bits() >= 96 {
		return p.Bits() - 96
	}
	return p.Bits()
}

// contains 地址是否属于可信代理。
func (tp *Proxies) contains(a netip.Addr) bool {
	a = a.Unmap()
	for _, n := range tp.nets {
		if n.Contains(a) {
			return true
		}
	}
	return false
}

// ClientIP 请求的来源地址（限速的键，也是审计来源）。nil 接收者 = 未配置可信代理。
//
// 未配置可信代理：按 Legacy（对端是回环 / 私网地址时取 X-Forwarded-For 最右一跳）。配置后：对端不在清单里 → 忽略 X-Forwarded-For，取对端地址——直连的调用方伪造该头换不来新的
// 限速键；对端在清单里 → 从右往左跳过可信代理，取第一个非可信跳（它是最外层可信代理亲眼看到的对端，客户端
// 伪造不了）。遇到解析不了的跳、或整条链都是可信代理，退回对端地址。
func (tp *Proxies) ClientIP(remoteAddr string, forwardedFor []string) string {
	if tp == nil || len(tp.nets) == 0 {
		return Legacy(remoteAddr, forwardedFor)
	}
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		host = remoteAddr
	}
	peer, ok := parseHop(host)
	if !ok {
		return ""
	}
	if !tp.contains(peer) {
		return peer.String()
	}
	hops := strings.Split(strings.Join(forwardedFor, ","), ",")
	for i := len(hops) - 1; i >= 0; i-- {
		hop, ok := parseHop(hops[i])
		if !ok {
			break
		}
		if !tp.contains(hop) {
			return hop.String()
		}
	}
	return peer.String()
}

// parseHop 解析一跳地址（去空白、兼容 "[v6]"、去掉 zone 与 IPv4-mapped 形态）。
func parseHop(s string) (netip.Addr, bool) {
	s = strings.TrimSpace(s)
	s = strings.TrimSuffix(strings.TrimPrefix(s, "["), "]")
	a, err := netip.ParseAddr(s)
	if err != nil {
		return netip.Addr{}, false
	}
	return a.Unmap().WithZone(""), true
}

// Legacy 未配置可信代理时的判定：缺省取对端地址；仅当对端是回环 / 内网地址（即前置反向代理）时才采信
// X-Forwarded-For，且只取最右一段——那是最近一跳代理追加的对端地址，客户端无法伪造；最左段由客户端任意
// 填写，采信它等于允许伪造审计 IP 并绕过按 IP 限速。公网直连时 X-Forwarded-For 整体不可信，忽略。
// 多级代理下取到的是上一级代理的地址（须配置可信代理清单才能取到真实来源）。解析不了的按未取到（空串）。
func Legacy(remoteAddr string, forwardedFor []string) string {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		host = remoteAddr
	}
	peer := legacyIP(host)
	if p := net.ParseIP(peer); p != nil && (p.IsLoopback() || p.IsPrivate()) {
		// 多个头按出现顺序拼接，最右段恒为最近一跳代理追加。
		hops := strings.Split(strings.Join(forwardedFor, ","), ",")
		if ip := legacyIP(hops[len(hops)-1]); ip != "" {
			return ip
		}
	}
	return peer
}

// legacyIP 解析并规范化 IP 字面量（去空白；兼容 "[v6]"）；非法返回空串。
func legacyIP(s string) string {
	s = strings.TrimSpace(s)
	s = strings.TrimSuffix(strings.TrimPrefix(s, "["), "]")
	ip := net.ParseIP(s)
	if ip == nil {
		return ""
	}
	return ip.String()
}

type ctxKey struct{}

// WithIP 把传输层判定好的来源地址放进 ctx（空串也放：表示「判定过但取不到」，service 层不再二次判定）。
func WithIP(ctx context.Context, ip string) context.Context {
	return context.WithValue(ctx, ctxKey{}, ip)
}

// FromContext 取传输层判定的来源地址；ok 为 false 表示请求没有经过判定（非 HTTP 传输、测试）。
func FromContext(ctx context.Context) (ip string, ok bool) {
	ip, ok = ctx.Value(ctxKey{}).(string)
	return ip, ok
}
