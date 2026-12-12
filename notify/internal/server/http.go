package server

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/netip"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/httpx"
	"github.com/lanyulei/reborn/backend/kit/throttle"
	ingressv1 "github.com/lanyulei/reborn/backend/notify/api/ingress/v1"
	"github.com/lanyulei/reborn/backend/notify/internal/biz"
	"github.com/lanyulei/reborn/backend/notify/internal/conf"
	"github.com/lanyulei/reborn/backend/notify/internal/service"
	"github.com/lanyulei/reborn/backend/notify/pkg/ingressauth"

	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/go-kratos/kratos/v3/middleware/logging"
	"github.com/go-kratos/kratos/v3/middleware/selector"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
)

// ingressOperations 需 HMAC 鉴权的操作集（proto full method，HTTP/gRPC 同名）。
var ingressOperations = map[string]struct{}{
	ingressv1.OperationNotifyIngressServiceSendEvent: {},
	ingressv1.OperationNotifyIngressServiceBatchSend: {},
}

// ingressFailureKey ingress 认证失败窗口的键。只按来源地址计时，同一出口（自带网关、NAT）后面的全部生产者共用
// 一份额度：一个配错令牌的生产者一分钟失败 20 次，其余生产者跟着 429。所以 Authorization 头里声明的生产者是
// 已登记的生产者时，按（来源地址, 生产者）单独计；头解析不出来、或声明的 ID 不存在，一律落在该地址的共用桶里——
// 单独的桶只给真实存在的生产者，轮换伪造 ID 换不来新额度，一个地址的桶数也以生产者数 + 1 为界。
// 对任何一个（地址, 生产者）而言额度与原先相同（20 次 / 分钟）。
func ingressFailureKey(trusted []netip.Prefix, known func(producerID string) bool) func(*http.Request) string {
	source := httpx.SourceKey(trusted)
	return func(r *http.Request) string {
		addr := source(r)
		if addr == "" {
			return ""
		}
		if cred, err := ingressauth.Parse(r.Header.Get("Authorization")); err == nil && known(cred.ProducerID) {
			return addr + "|" + cred.ProducerID
		}
		return addr
	}
}

// parseTrustedProxies 解析 server.trusted_proxies：每项是 CIDR 或单个 IP（按 /32、/128 计），一项里也可以写逗号
// 分隔的多个（与 core 共用环境变量 REBORN_TRUSTED_PROXIES）；空项忽略，写错的报错而不是悄悄忽略。
func parseTrustedProxies(items []string) ([]netip.Prefix, error) {
	var cidrs []string
	for _, item := range items {
		for c := range strings.SplitSeq(item, ",") {
			c = strings.TrimSpace(c)
			if addr, err := netip.ParseAddr(c); err == nil {
				c = netip.PrefixFrom(addr, addr.BitLen()).String()
			}
			cidrs = append(cidrs, c)
		}
	}
	return httpx.ParseTrustedProxies(cidrs)
}

// ingressAuthFailureFilter ingress 的认证失败限量：只计 401（验签失败、重放）；403 是验签通过但事件不在生产者
// scope 内，不算。来源地址缺省是连接对端；server.trusted_proxies 声明了前置代理时取它追加的 X-Forwarded-For 最后一跳。
func ingressAuthFailureFilter(window *throttle.Window, trusted []netip.Prefix, known func(producerID string) bool) khttp.FilterFunc {
	return httpx.AuthFailureFilter(window, ingressFailureKey(trusted, known), http.StatusUnauthorized)
}

// NewHTTPServer HTTP 服务器（kit/httpx.NewPlaneServer：/healthz /livez /metrics、限体、超时加固、pprof 开关）；
// ingress 接口仅 api 角色。中间件：recovery → tracing → logging（ingress 操作走采样日志）→ validate →
// rate-limit → hmac（仅 ingress 操作）；过滤器：按来源的认证失败窗口 → 限体。
func NewHTTPServer(c *conf.Server, roles Roles, logger *slog.Logger, auth *biz.ProducerAuth,
	ingress *service.IngressService, metrics *Metrics, health *Health, receipts *biz.ReceiptUsecase,
) (*khttp.Server, error) {
	trusted, err := parseTrustedProxies(c.GetTrustedProxies())
	if err != nil {
		return nil, errors.New("server.trusted_proxies: " + err.Error())
	}
	isIngress := func(_ context.Context, operation string) bool {
		_, ok := ingressOperations[operation]
		return ok
	}
	srv := httpx.NewPlaneServer(c.GetHttp(), httpx.PlaneOptions{
		Logger: logger,
		AccessLog: middleware.Chain(
			selector.Server(logging.Server(logger)).Match(func(ctx context.Context, operation string) bool { return !isIngress(ctx, operation) }).Build(),
			selector.Server(ingressLogging(logger, ingressLogSampleEvery, metrics.ObserveIngressRequest)).Match(isIngress).Build(),
		),
		Middleware: []middleware.Middleware{selector.Server(hmacMiddleware(auth)).Match(isIngress).Build()},
		// 认证失败窗口（kit/httpx：20 次 / 分钟，之后一分钟内 429），按（来源地址, 生产者）计，见 ingressFailureKey。
		// 语音回调入口另有一份窗口（按来源地址，只计 403），与 ingress 互不影响。
		Filters: []khttp.FilterFunc{
			ingressAuthFailureFilter(httpx.NewAuthFailureWindow(), trusted, auth.KnownProducer),
			callbackFailureFilter(httpx.NewAuthFailureWindow(), trusted),
		},
		Probes: health.Probes(),
	})
	if roles.Has(RoleAPI) {
		ingressv1.RegisterNotifyIngressServiceHTTPServer(srv, ingress)
		// 语音供应商回调（匿名入口，凭地址里的令牌认证）：与 ingress 一样只在 api 角色上开。
		srv.HandlePrefix(callbackPrefix, voiceCallbackHandler(receipts.WithObserver(metrics), logger))
	}
	return srv, nil
}

// Health /healthz 的就绪探针：配置快照已加载、刷新未长期失败、数据库可达、骨干可达即 200。
type Health struct {
	cfg        *biz.ConfigCache
	ping       func() error
	backbone   biz.Backbone
	staleAfter time.Duration
	now        func() time.Time
	log        *slog.Logger
}

// configStaleAfter 配置刷新连续失败超过此时长视为不健康（10s 轮询 × 12）：
// 实例还在用旧快照发送，但渠道停用/路由变更已无法到达它。
const configStaleAfter = 2 * time.Minute

// NewHealth new a Health.
func NewHealth(cfg *biz.ConfigCache, pinger biz.Pinger, backbone biz.Backbone, logger *slog.Logger) *Health {
	return &Health{cfg: cfg, ping: pinger.Ping, backbone: backbone, staleAfter: configStaleAfter, now: time.Now, log: logger}
}

// Probes 按序返回探针（任一失败即 503，应答只有固定文案，细节进日志）。
func (h *Health) Probes() []httpx.Probe {
	probes := []httpx.Probe{
		{Name: "config", Failure: "config snapshot not loaded", Check: func(context.Context) error {
			if h.cfg.Current() == nil {
				return errors.New("config snapshot not loaded")
			}
			return nil
		}},
		{Name: "config", Failure: "config refresh stale", Check: func(context.Context) error {
			if st := h.cfg.Status(); !st.LastOK.IsZero() && h.now().Sub(st.LastOK) > h.staleAfter {
				return errors.New("config refresh stale since " + st.LastOK.UTC().Format(time.RFC3339))
			}
			return nil
		}},
		{Name: "database", Check: func(context.Context) error { return h.ping() }},
	}
	if h.backbone != nil {
		probes = append(probes, httpx.Probe{Name: h.backbone.Name() + " backbone", Check: h.backbone.Ping})
	}
	return probes
}

// ServeHTTP implements http.Handler（= httpx.Healthz 跑 Probes；测试用）。
func (h *Health) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	httpx.Healthz(h.log, h.Probes()...).ServeHTTP(w, r)
}
