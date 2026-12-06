package httpx

import (
	"bufio"
	"encoding/json"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/throttle"
)

// 机器入口按来源的认证失败窗口（与 core 的开放接口 / 终端票据同一口径）：同一来源一分钟内认证失败
// AuthFailureLimit 次，之后的一分钟内该来源一律 429 RATELIMIT；不限请求数。全部数据面只用这一份常量。
const (
	AuthFailureLimit  = 20
	AuthFailureWindow = time.Minute
	// AuthFailureReason 429 应答的 reason（与 core 一致）。
	AuthFailureReason = "RATELIMIT"
)

// NewAuthFailureWindow 构造按上面口径计数的窗口（每个监听 / 入口一份，进程内、单实例口径）。
func NewAuthFailureWindow() *throttle.Window {
	return throttle.NewWindow(throttle.WindowOptions{Per: AuthFailureWindow, MaxFailures: AuthFailureLimit})
}

// AuthFailureFilter 认证失败限量的 http 过滤器（可直接作 kratos 的 khttp.FilterFunc）：先查来源是否已被封
// （封了即 429，不进处理器），处理器以 statuses 之一结束时给来源记一次失败。statuses 为空 = 401 与 403；
// 403 在某些入口是「令牌正确但对象被停用」的信号（执行节点、Agent 据此停止重试），这类入口只传 401。
// keyFn 取来源键（空 = 不限）；nil 取 SourceKey(nil)。被接管的连接（WebSocket 升级）按成功计。
func AuthFailureFilter(window *throttle.Window, keyFn func(*http.Request) string, statuses ...int) func(http.Handler) http.Handler {
	if keyFn == nil {
		keyFn = SourceKey(nil)
	}
	if len(statuses) == 0 {
		statuses = []int{http.StatusUnauthorized, http.StatusForbidden}
	}
	failed := func(code int) bool {
		for _, s := range statuses {
			if s == code {
				return true
			}
		}
		return false
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// 探活 / 指标端点不计数也不封：探针或抓取器常与客户端共用出口（hostNetwork、sidecar、NAT），被封来源的
			// 就绪不应因此抖动；这些端点本身不做认证，也不会产生 401 / 403。
			if probePath(r.URL.Path) {
				next.ServeHTTP(w, r)
				return
			}
			key := keyFn(r)
			if !window.Allow(key) {
				writeThrottled(w)
				return
			}
			sw := &statusWriter{ResponseWriter: w}
			next.ServeHTTP(sw, r)
			if failed(sw.status) {
				window.Fail(key)
			}
		})
	}
}

// writeThrottled 429 应答：kratos 错误体形态（code / reason / message），带 Retry-After。
func writeThrottled(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Retry-After", strconv.Itoa(int(AuthFailureWindow/time.Second)))
	w.WriteHeader(http.StatusTooManyRequests)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"code": http.StatusTooManyRequests, "reason": AuthFailureReason,
		"message": "too many failed requests from this source, please try again later", "metadata": map[string]string{},
	})
}

// statusWriter 记录处理器写出的状态码；透传 Flush / Hijack（WebSocket 升级）并暴露 Unwrap 给 http.ResponseController。
type statusWriter struct {
	http.ResponseWriter
	status int
}

// WriteHeader implements http.ResponseWriter.
func (w *statusWriter) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

// Write implements http.ResponseWriter.
func (w *statusWriter) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(b)
}

// Unwrap 供 http.NewResponseController 找到底层连接的能力（SetReadDeadline 等）。
func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// Flush implements http.Flusher.
func (w *statusWriter) Flush() {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	_ = http.NewResponseController(w.ResponseWriter).Flush()
}

// Hijack implements http.Hijacker（连接被接管 = 升级成功，不算失败）。
func (w *statusWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err == nil && w.status == 0 {
		w.status = http.StatusSwitchingProtocols
	}
	return conn, rw, err
}

// ParseTrustedProxies 解析可信前置代理网段（CIDR 列表，空项忽略）。
func ParseTrustedProxies(cidrs []string) ([]netip.Prefix, error) {
	var out []netip.Prefix
	for _, c := range cidrs {
		if c = strings.TrimSpace(c); c == "" {
			continue
		}
		p, err := netip.ParsePrefix(c)
		if err != nil {
			return nil, err
		}
		out = append(out, p.Masked())
	}
	return out, nil
}

// SourceKey 来源键：缺省只认连接的对端地址（X-Forwarded-For 可被伪造，按它限量等于不限）；对端落在可信代理
// 网段里时取它追加的那一跳（最后一个 X-Forwarded-For 头的最后一项）。IPv4 按地址、IPv6 按 /64（一个用户通常
// 拥有整个 /64，按地址限等于不限）。取不到地址返回空（不限）。
func SourceKey(trusted []netip.Prefix) func(*http.Request) string {
	return func(r *http.Request) string {
		return LimitKey(ClientIP(r, trusted))
	}
}

// ClientIP 来源地址字符串（见 SourceKey 的规则）；取不到返回空。
func ClientIP(r *http.Request, trusted []netip.Prefix) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	peer, err := netip.ParseAddr(host)
	if err != nil {
		return ""
	}
	peer = peer.Unmap().WithZone("")
	if len(trusted) == 0 {
		return peer.String()
	}
	for _, n := range trusted {
		if !n.Contains(peer) {
			continue
		}
		xff := r.Header.Values("X-Forwarded-For")
		if len(xff) == 0 {
			break
		}
		parts := strings.Split(xff[len(xff)-1], ",")
		if last, err := netip.ParseAddr(strings.TrimSpace(parts[len(parts)-1])); err == nil {
			return last.Unmap().WithZone("").String()
		}
		break
	}
	return peer.String()
}

// LimitKey 把来源地址规整成限量键：IPv4 原样，IPv6 取 /64；不是地址的原样返回。
func LimitKey(host string) string {
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return host
	}
	addr = addr.Unmap().WithZone("")
	if addr.Is4() {
		return addr.String()
	}
	return netip.PrefixFrom(addr, 64).Masked().String()
}

// probePath 探活 / 指标 / 诊断端点（AuthFailureFilter 直通）。
func probePath(p string) bool {
	return p == "/healthz" || p == "/livez" || p == "/metrics" || strings.HasPrefix(p, "/debug/pprof/")
}
