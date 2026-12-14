// Package server 构造传输层与后台 worker 的装配：角色门控（SERVER_ROLES）、HTTP
// （/healthz /livez /metrics 与 webhook 回调）、指标。数据面不暴露管理接口。
package server

import (
	"context"
	"log/slog"
	"net/http"
	"strings"
	"time"

	webhookv1 "github.com/lanyulei/reborn/backend/cmdb/api/webhook/v1"
	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/cmdb/internal/conf"
	"github.com/lanyulei/reborn/backend/cmdb/internal/service"
	"github.com/lanyulei/reborn/backend/cmdb/internal/worker"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/httpx"
	"github.com/lanyulei/reborn/backend/kit/loop"
	"github.com/lanyulei/reborn/backend/kit/obs"
	kitroles "github.com/lanyulei/reborn/backend/kit/roles"
	"github.com/lanyulei/reborn/backend/kit/throttle"

	"github.com/go-kratos/kratos/v3/transport"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"github.com/google/wire"
)

// ProviderSet is server providers.
var ProviderSet = wire.NewSet(NewRoles, NewMetrics, wire.Bind(new(loop.Recorder), new(*Metrics)), httpx.NewAuthFailureWindow, NewHTTPServer, NewServers)

// 角色名。
const (
	RoleScheduler = "scheduler"
	RoleWorker    = "worker"
	RoleWebhook   = "webhook"
)

// allRoles 全部角色（固定顺序，日志用）。
var allRoles = []string{RoleScheduler, RoleWorker, RoleWebhook}

// Roles 启用的角色集合（kit/roles.Set）。
type Roles = kitroles.Set

// NewRoles 解析角色：环境变量 SERVER_ROLES 优先，其次 server.roles（旧键 sync.roles 仍被读取、启动 WARN），
// 全部为空 = 全部角色；未知角色名直接装配失败。
func NewRoles(s *conf.Server, c *conf.Sync, logger *slog.Logger) (Roles, error) {
	set, _, err := kitroles.Resolve(kitroles.Legacy(logger, s.GetRoles(), c.GetRoles(), "sync.roles"), allRoles...)
	if err != nil {
		return nil, err
	}
	return set, nil
}

// Metrics 数据面可观测指标（OTel → Prometheus /metrics）：
//   - cmdb_loop_runs_total{loop,result} / cmdb_loop_items_total{loop}（kit/obs.Meter）：各后台循环的迭代次数与处理条数；
//   - cmdb_table_rows_estimate{table}：只增不删的表的估算行数（观察增长趋势用，不是精确计数）。
type Metrics struct {
	*obs.Meter
}

// NewMetrics 构造指标与导出器。表增长观测指标在每次抓取时现查（一条只读系统目录的估算查询），
// 查询失败则本次不上报该指标（不让抓取整体失败）。
func NewMetrics(stats biz.TableStats) (*Metrics, func(), error) {
	base, cleanup, err := obs.NewMeter("cmdb")
	if err != nil {
		return nil, nil, err
	}
	if err := registerTableRows(base.Meter(), stats); err != nil {
		return nil, nil, err
	}
	return &Metrics{Meter: base}, cleanup, nil
}

// webhookFailureKey 回调监听认证失败窗口的键。来源 = 连接对端地址（回调监听前没有可信代理的配置）。只按地址计时，
// 同一出口（NAT、自带网关）后面的全部采集源共用一份额度：一个配错令牌的源一分钟失败 20 次，其余源跟着 429。所以
// 路径里的源 ID 是真实存在且启用了回调的源时，按（来源地址, 源）单独计；源不存在 / 未启用（它们只会得到 404，本就不计
// 失败）或 ID 形态不对，一律落在该地址的共用桶里——单独的桶只给真实的源，轮换伪造 ID 换不来新额度、也撑不满窗口的表。
// known 为 nil（未启用 webhook 角色）时只按地址计。
func webhookFailureKey(known func(ctx context.Context, sourceID string) bool) func(*http.Request) string {
	source := httpx.SourceKey(nil)
	return func(r *http.Request) string {
		addr := source(r)
		if addr == "" || known == nil {
			return addr
		}
		id, ok := strings.CutPrefix(r.URL.Path, cmdbcontract.WebhookPathPrefix)
		id = strings.TrimSuffix(id, cmdbcontract.PushPathSuffix)
		if !ok || id == "" || strings.Contains(id, "/") {
			return addr
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if known(ctx, id) {
			return addr + "|" + id
		}
		return addr
	}
}

// webhookAuthFailureFilter 认证失败窗口过滤器（kit/httpx：20 次 / 分钟 / 键，之后一分钟内 429）；键见 webhookFailureKey。
func webhookAuthFailureFilter(window *throttle.Window, known func(ctx context.Context, sourceID string) bool) khttp.FilterFunc {
	return httpx.AuthFailureFilter(window, webhookFailureKey(known), http.StatusUnauthorized)
}

// NewHTTPServer HTTP 服务器（kit/httpx.NewPlaneServer：/healthz /livez /metrics、限体、超时加固、pprof 开关）；
// 回调接入仅 webhook 角色。中间件：recovery → tracing → logging → validate → rate-limit；过滤器：认证失败窗口 → 限体。
func NewHTTPServer(c *conf.Server, roles Roles, logger *slog.Logger, pinger biz.Pinger, webhook *service.WebhookService, authFailures *throttle.Window) *khttp.Server {
	var known func(ctx context.Context, sourceID string) bool
	if webhook != nil && roles.Has(RoleWebhook) {
		known = webhook.Known
	}
	srv := httpx.NewPlaneServer(c.GetHttp(), httpx.PlaneOptions{
		Logger: logger,
		// 回调令牌的认证失败窗口（kit/httpx：20 次 / 分钟 / 来源，之后一分钟内 429）：只计 401（令牌不匹配）；
		// 404（源不存在 / 未启用）与 429（触发过于频繁）不算。来源键见 webhookFailureKey（真实的源单独计）。
		Filters: []khttp.FilterFunc{webhookAuthFailureFilter(authFailures, known)},
		Probes:  []httpx.Probe{{Name: "database", Check: func(context.Context) error { return pinger.Ping() }}},
	})
	if roles.Has(RoleWebhook) {
		webhookv1.RegisterCmdbWebhookServiceHTTPServer(srv, webhook)
	}
	return srv
}

// NewServers 按角色装配 kratos 托管的全部 Server：HTTP 恒有；调度器与执行器按角色门控。
func NewServers(roles Roles, logger *slog.Logger, hs *khttp.Server, workers *worker.Set) []transport.Server {
	servers := []transport.Server{hs}
	if roles.Has(RoleScheduler) {
		servers = append(servers, workers.Scheduler, workers.Maintenance)
	}
	if roles.Has(RoleWorker) {
		for _, w := range workers.Workers {
			servers = append(servers, w)
		}
		if workers.Plugins != nil {
			servers = append(servers, workers.Plugins)
		}
	}
	logger.Info("cmdb sync roles enabled", "roles", roles.List(allRoles...), "workers", len(workers.Workers))
	return servers
}
