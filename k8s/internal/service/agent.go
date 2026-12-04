package service

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/lanyulei/reborn/backend/k8s/internal/biz"
	"github.com/lanyulei/reborn/backend/kit/httpx"
	"github.com/lanyulei/reborn/backend/kit/k8scontract"
	"github.com/lanyulei/reborn/backend/kit/throttle"

	"github.com/coder/websocket"
)

// TunnelServer 在一条已认证的连接上承载隧道（data/tunnel.Hub 实现）；阻塞到隧道结束。
type TunnelServer interface {
	Serve(ctx context.Context, clusterID, tokenID, version string, conn net.Conn) error
}

// Agent 隧道入口的限制。入口对所有集群开放，认证之前的每一步都要便宜且有上限。按来源的限量是
// kit/httpx.AuthFailureFilter（认证失败 20 次 / 分钟 / 来源，之后一分钟内 429）与 kit/throttle.Gate（单个来源
// 同时处于认证之前阶段的请求数上限）；认证通过的请求不计入任何限额。
const (
	// agentMaxPending 同时处于认证阶段（查库比对令牌）的请求数上限。
	agentMaxPending = 64
	// agentRegisterBodyLimit 注册请求体上限。
	agentRegisterBodyLimit = 4 << 10
	agentAuthTimeout       = 5 * time.Second
	agentVersionMax        = 32
)

// agentBodyDeadline 注册请求体的读取时限；agentMaxPerIP 单个来源同时处于认证之前阶段的请求数上限。
const (
	agentBodyDeadline = 3 * time.Second
	agentMaxPerIP     = 8
)

// AgentService Agent 隧道入口：只有注册与连接两个路径。不记录请求日志——头里有令牌。
type AgentService struct {
	tokens  biz.AgentTokenRepo
	tunnels TunnelServer
	log     *slog.Logger
	// failures 按来源的认证失败窗口（kit/httpx 口径）；gate 按来源的认证前并发闸。
	failures *throttle.Window
	inflight *throttle.Gate
	pending  chan struct{}
	// trusted 可信的前置代理网段：对端地址落在其中时，来源 IP 取 X-Forwarded-For 的最后一跳。
	trusted []netip.Prefix
}

// NewAgentService new an AgentService.
func NewAgentService(tokens biz.AgentTokenRepo, tunnels TunnelServer, log *slog.Logger) *AgentService {
	return &AgentService{
		tokens: tokens, tunnels: tunnels, log: log,
		failures: httpx.NewAuthFailureWindow(), inflight: throttle.NewGate(throttle.GateOptions{MaxInflight: agentMaxPerIP}),
		pending: make(chan struct{}, agentMaxPending),
	}
}

// TrustProxies 设置可信的前置代理网段（启动期调用）。隧道入口前面有负载均衡或 TLS 终结时必须设置：
// 否则所有 Agent 共用代理的地址，一个来源的限额就是全体的限额。
func (s *AgentService) TrustProxies(cidrs []string) error {
	trusted, err := httpx.ParseTrustedProxies(cidrs)
	if err != nil {
		return errors.New("server.tunnel.trusted_proxies: " + err.Error())
	}
	s.trusted = trusted
	return nil
}

// Handler 隧道入口的全部路由；其余路径一律 404。最外层是按来源的认证失败窗口：只计 401（令牌无效）；
// 403 是令牌正确但集群被停用，Agent 据此保留令牌、稍后重连，不算失败。
func (s *AgentService) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc(k8scontract.AgentRegisterPath, s.gate(s.serveRegister))
	mux.HandleFunc(k8scontract.AgentConnectPath, s.gate(s.serveConnect))
	// 来源键在请求时取：TrustProxies 在 Handler 之后才被调用。
	return httpx.AuthFailureFilter(s.failures, func(r *http.Request) string { return httpx.LimitKey(s.clientIP(r)) }, http.StatusUnauthorized)(mux)
}

// admission 一次请求在认证之前占用的来源并发名额；认证结束（或连接被接管）后释放。
type admission struct {
	leave func()
	once  sync.Once
}

func (a *admission) release() { a.once.Do(a.leave) }

// slot 占一个「正在查库比对令牌」的名额；满了返回 false。只包住查库那一步：请求体读取等慢动作不占它，
// 否则几十条慢连接就能让所有 Agent 认证不了。
func (s *AgentService) slot() (func(), bool) {
	select {
	case s.pending <- struct{}{}:
		var once sync.Once
		return func() { once.Do(func() { <-s.pending }) }, true
	default:
		return nil, false
	}
}

// gate 认证之前的并发闸：单个来源同时处于认证之前阶段的请求数有上限（kit/throttle.Gate，不排队，满了即拒）。
func (s *AgentService) gate(next func(http.ResponseWriter, *http.Request, *admission)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		leave, err := s.inflight.Enter(r.Context(), httpx.LimitKey(s.clientIP(r)))
		if err != nil {
			http.Error(w, "too many requests", http.StatusTooManyRequests)
			return
		}
		adm := &admission{leave: leave}
		defer adm.release()
		next(w, r, adm)
	}
}

// clientIP 来源地址（kit/httpx.ClientIP）：默认只认连接的对端地址——X-Forwarded-For 可被伪造，用它限速等于不限；
// 对端是配置的可信代理时，取它追加的那一跳（X-Forwarded-For 的最后一项）。
func (s *AgentService) clientIP(r *http.Request) string { return httpx.ClientIP(r, s.trusted) }

// unauthorized 令牌不存在、已过期、密钥不对、集群已停用：应答完全相同。
func unauthorized(w http.ResponseWriter) {
	http.Error(w, "invalid agent token", http.StatusUnauthorized)
}

func cleanVersion(v string) string {
	v = strings.TrimSpace(v)
	if len(v) > agentVersionMax {
		v = v[:agentVersionMax]
	}
	for _, c := range v {
		if c < 0x20 || c > 0x7e {
			return "unknown"
		}
	}
	return v
}

// tokenIDPattern 令牌 ID 的形态（小写 UUID）。不合形态的直接按无效应答，不进数据库
// （否则 uuid 转换失败会变成 500 与一条错误日志，既刷日志又与「无效」的应答不一致）。
var tokenIDPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func parseToken(raw string) (id, secret string, ok bool) {
	id, secret, ok = k8scontract.ParseToken(raw)
	if !ok || !tokenIDPattern.MatchString(id) {
		return "", "", false
	}
	return id, secret, true
}

func (s *AgentService) serveRegister(w http.ResponseWriter, r *http.Request, adm *admission) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	// 请求体很小：给读取单独设一个短时限（慢速发送的连接不该占着处理协程 15 秒）。
	_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(agentBodyDeadline))
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, agentRegisterBodyLimit))
	var req k8scontract.AgentRegisterRequest
	if err != nil || json.Unmarshal(body, &req) != nil {
		http.Error(w, "malformed request", http.StatusBadRequest)
		return
	}
	tokenID, secret, ok := parseToken(req.Token)
	if !ok {
		unauthorized(w)
		return
	}
	free, ok := s.slot()
	if !ok {
		http.Error(w, "server busy", http.StatusServiceUnavailable)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), agentAuthTimeout)
	grant, err := s.tokens.Exchange(ctx, tokenID, secret)
	cancel()
	free()
	if errors.Is(err, biz.ErrAgentToken) {
		unauthorized(w)
		return
	}
	if err != nil {
		s.log.Error("agent register failed", "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	s.log.Info("agent registered", "cluster", grant.ClusterName, "agent_version", cleanVersion(req.Version))
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, k8scontract.AgentRegisterResponse{Token: grant.Token, ClusterName: grant.ClusterName})
}

func (s *AgentService) serveConnect(w http.ResponseWriter, r *http.Request, adm *admission) {
	if r.Method != http.MethodGet {
		http.Error(w, "GET required", http.StatusMethodNotAllowed)
		return
	}
	bearer, found := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	tokenID, secret, ok := parseToken(bearer)
	if !found || !ok {
		unauthorized(w)
		return
	}
	free, ok := s.slot()
	if !ok {
		http.Error(w, "server busy", http.StatusServiceUnavailable)
		return
	}
	actx, cancel := context.WithTimeout(r.Context(), agentAuthTimeout)
	grant, err := s.tokens.Verify(actx, tokenID, secret)
	cancel()
	free()
	if errors.Is(err, biz.ErrAgentClusterDisabled) {
		// 令牌是对的，只是集群被停用：与「令牌无效」区分开，Agent 据此保留令牌、稍后重连。
		http.Error(w, "cluster is disabled", http.StatusForbidden)
		return
	}
	if errors.Is(err, biz.ErrAgentToken) {
		unauthorized(w)
		return
	}
	if err != nil {
		s.log.Error("agent token check failed", "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	// 认证通过：不再占认证之前的并发名额（限额只约束认证不过的请求，一批 Agent 经同一个出口重连时不互相挤占）。
	adm.release()
	// 来的是 Agent 而不是浏览器（凭 Bearer 令牌认证，浏览器发不出这个头）：不做 Origin 校验。
	ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		Subprotocols: []string{k8scontract.AgentSubprotocol}, InsecureSkipVerify: true,
		CompressionMode: websocket.CompressionDisabled,
	})
	if err != nil {
		return
	}
	if ws.Subprotocol() != k8scontract.AgentSubprotocol {
		_ = ws.Close(websocket.StatusPolicyViolation, "subprotocol required")
		return
	}
	// yamux 自己做流控与分帧，单条消息可达一个流窗口：解除 WebSocket 的消息大小上限。
	ws.SetReadLimit(-1)
	// 隧道的生命周期与本次请求的 ctx 脱钩（服务器关停时由 Hub.Close 结束）。
	ctx := context.WithoutCancel(r.Context())
	conn := websocket.NetConn(ctx, ws, websocket.MessageBinary)
	if err := s.tunnels.Serve(ctx, grant.ClusterID, grant.TokenID, cleanVersion(r.Header.Get(k8scontract.AgentVersionHeader)), conn); err != nil {
		s.log.Warn("agent tunnel ended with error", "cluster", grant.ClusterName, "error", err)
	}
}
