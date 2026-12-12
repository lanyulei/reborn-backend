// Package server 日志链路数据面的传输层与后台组件装配：内部接口监听（core → telemetry）、探活与指标、角色门控。
package server

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/lanyulei/reborn/backend/kit/httpx"
	kitroles "github.com/lanyulei/reborn/backend/kit/roles"
	"github.com/lanyulei/reborn/backend/kit/throttle"
	"github.com/lanyulei/reborn/backend/telemetry/internal/conf"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data"
	"github.com/lanyulei/reborn/backend/telemetry/internal/service"
	"github.com/lanyulei/reborn/backend/telemetry/internal/worker"

	"github.com/go-kratos/kratos/v3/transport"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"github.com/google/wire"
)

// ProviderSet is server providers.
var ProviderSet = wire.NewSet(NewRoles, NewMetrics, httpx.NewAuthFailureWindow, NewHTTPServer, NewServers)

// 进程角色：api 提供内部查询接口；worker 跑数据源探活。
const (
	RoleAPI    = "api"
	RoleWorker = "worker"
)

// allRoles 全部角色（固定顺序，日志用）。
var allRoles = []string{RoleAPI, RoleWorker}

// Roles 本进程启用的角色（kit/roles.Set）。
type Roles = kitroles.Set

// NewRoles 解析角色：SERVER_ROLES 优先，其次 server.roles，两者皆空 = 全部。
func NewRoles(c *conf.Server, logger *slog.Logger) (Roles, error) {
	set, _, err := kitroles.Resolve(c.GetRoles(), allRoles...)
	if err != nil {
		return nil, err
	}
	logger.Info("server roles enabled", "roles", set.List(allRoles...))
	return set, nil
}

const (
	defaultHTTPAddr = "0.0.0.0:8090"
	// defaultHTTPTimeout 比单次查询的硬上限（30s）略长：超时由用例层按数据源给出契约错误，而不是被这里掐断。
	defaultHTTPTimeout = 35 * time.Second
	// readTimeout 读完整个请求（头 + 体）的上限：信封不超过 1MiB，慢速客户端不该占住连接。
	readTimeout = 30 * time.Second
)

// NewHTTPServer 内部接口监听（kit/httpx.NewPlaneServer）：/healthz、/livez、/metrics 恒有；/internal/telemetry/v1/*
// 只在 api 角色下注册（原生 http 处理器，不经 kratos 中间件——信封里有查询内容，审计由 core 写）。
// 过滤器：按来源的身份校验失败窗口（20 次 / 分钟 / 来源，之后一分钟内 429），只计 401。
func NewHTTPServer(c *conf.Server, roles Roles, logger *slog.Logger, health *data.Health, internal *service.InternalService, authFailures *throttle.Window) *khttp.Server {
	srv := httpx.NewPlaneServer(c.GetHttp(), httpx.PlaneOptions{
		Logger:         logger,
		DefaultAddr:    defaultHTTPAddr,
		DefaultTimeout: defaultHTTPTimeout,
		ReadTimeout:    readTimeout,
		Filters:        []khttp.FilterFunc{httpx.AuthFailureFilter(authFailures, httpx.SourceKey(nil), http.StatusUnauthorized)},
		Probes:         []httpx.Probe{{Name: "database", Check: health.Ping}},
	})
	if roles.Has(RoleAPI) {
		internal.Register(srv.HandlePrefix)
	}
	return srv
}

// NewServers 装配 kratos 托管的全部组件：HTTP 服务器恒有；后台循环只在 worker 角色下启动。
func NewServers(hs *khttp.Server, roles Roles, workers *worker.Set, logger *slog.Logger) ([]transport.Server, error) {
	servers := []transport.Server{hs}
	if roles.Has(RoleWorker) {
		servers = append(servers, workers.Servers()...)
	} else {
		logger.Warn("background loops are disabled in this process; make sure another process runs the worker role")
	}
	logger.Info("telemetry data plane starting", "roles", roles.List(allRoles...), "loops", len(workers.Servers()))
	return servers, nil
}
