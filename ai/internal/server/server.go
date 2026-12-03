// Package server AI 数据面的传输层与后台组件装配：内部接口监听（core → ai）、探活与指标、角色门控。
package server

import (
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/lanyulei/reborn/backend/ai/internal/conf"
	"github.com/lanyulei/reborn/backend/ai/internal/data"
	"github.com/lanyulei/reborn/backend/ai/internal/service"
	"github.com/lanyulei/reborn/backend/ai/internal/worker"
	"github.com/lanyulei/reborn/backend/kit/httpx"
	kitroles "github.com/lanyulei/reborn/backend/kit/roles"

	"github.com/go-kratos/kratos/v3/middleware/recovery"
	"github.com/go-kratos/kratos/v3/transport"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"github.com/google/wire"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// ProviderSet is server providers.
var ProviderSet = wire.NewSet(NewRoles, NewMetrics, NewHTTPServer, NewServers)

// 进程角色。
const (
	RoleAPI    = "api"
	RoleWorker = "worker"
	// RolesEnv 环境变量优先于 server.roles。
	RolesEnv = "SERVER_ROLES"
)

// Roles 本进程启用的角色。
type Roles kitroles.Set

// Has 是否启用。
func (r Roles) Has(role string) bool { return kitroles.Set(r).Has(role) }

// NewRoles 解析角色：SERVER_ROLES 优先，其次 server.roles，两者皆空 = 全部。
func NewRoles(c *conf.Server, logger *slog.Logger) (Roles, error) {
	set, _, err := kitroles.ResolveFrom(RolesEnv, c.GetRoles(), RoleAPI, RoleWorker)
	if err != nil {
		return nil, err
	}
	logger.Info("server roles enabled", "roles", set.List(RoleAPI, RoleWorker))
	return Roles(set), nil
}

const (
	defaultHTTPAddr    = "0.0.0.0:8070"
	defaultHTTPTimeout = 30 * time.Second
	// readTimeout 读完整个请求（头 + 体）的上限：信封不超过 1MiB，慢速客户端不该占住连接。
	readTimeout = 30 * time.Second
)

// NewHTTPServer 内部接口监听：/healthz、/metrics 与 /internal/v1/ai/*（只在 api 角色下注册）。
// 不挂请求日志中间件——信封里有委托令牌与对话内容；审计由业务层写库。
func NewHTTPServer(c *conf.Server, roles Roles, health *data.Health, internal *service.InternalService) *khttp.Server {
	addr := c.GetHttp().GetAddr()
	if addr == "" {
		addr = defaultHTTPAddr
	}
	timeout := defaultHTTPTimeout
	if d := c.GetHttp().GetTimeout().AsDuration(); d > 0 {
		timeout = d
	}
	opts := []khttp.ServerOption{
		khttp.Address(addr),
		khttp.Timeout(timeout),
		khttp.Middleware(recovery.Recovery()),
		khttp.Filter(service.KeepConnContext, httpx.LimitRequestBody),
	}
	if c.GetHttp().GetNetwork() != "" {
		opts = append(opts, khttp.Network(c.GetHttp().GetNetwork()))
	}
	srv := khttp.NewServer(opts...)
	httpx.HardenServer(srv)
	srv.ReadTimeout = readTimeout
	srv.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := health.Ping(r.Context()); err != nil {
			http.Error(w, "database unreachable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		body := "ok"
		if err := health.BusHealthy(); err != nil {
			body += "\nbus: " + err.Error()
		}
		_, _ = w.Write([]byte(body))
	})
	srv.Handle("/metrics", promhttp.Handler())
	registerPprof(srv)
	if roles.Has(RoleAPI) {
		internal.Register(srv.HandlePrefix, srv.Handle)
	}
	return srv
}

// NewServers 装配 kratos 托管的全部组件：HTTP 服务器恒有；后台循环与总线消费者只在 worker 角色下启动。
func NewServers(hs *khttp.Server, roles Roles, workers *worker.Set, backlog *data.Backlog, metrics *Metrics, logger *slog.Logger) ([]transport.Server, error) {
	if err := metrics.observe(backlog); err != nil {
		return nil, fmt.Errorf("register backlog metrics: %w", err)
	}
	servers := []transport.Server{hs}
	if roles.Has(RoleWorker) {
		servers = append(servers, workers.Servers()...)
	} else {
		logger.Warn("background loops are disabled in this process; make sure another process runs the worker role")
	}
	logger.Info("ai data plane starting", "roles", kitroles.Set(roles).List(RoleAPI, RoleWorker), "loops", len(workers.Servers()))
	return servers, nil
}
