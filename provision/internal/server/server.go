// Package server 构造传输层与后台组件的装配：角色门控（SERVER_ROLES）、健康检查 / 指标监听、
// 引擎面向执行节点的协议监听、指标。
package server

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/httpx"
	"github.com/lanyulei/reborn/backend/kit/loop"
	"github.com/lanyulei/reborn/backend/kit/obs"
	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/throttle"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"
	"github.com/lanyulei/reborn/backend/provision/internal/conf"
	"github.com/lanyulei/reborn/backend/provision/internal/service"
	"github.com/lanyulei/reborn/backend/provision/internal/worker"

	"github.com/go-kratos/kratos/v3/transport"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"github.com/google/wire"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// ProviderSet is server providers.
var ProviderSet = wire.NewSet(
	conf.NewRoles, NewMetrics, wire.Bind(new(loop.Recorder), new(*Metrics)), wire.Bind(new(biz.Observer), new(*Metrics)),
	httpx.NewAuthFailureWindow, NewHTTPServer, NewRunnerAPIServer, NewRunner, NewServers,
)

const (
	// defaultRunnerAPIAddr 执行节点协议监听的缺省地址。
	defaultRunnerAPIAddr = "0.0.0.0:8101"
	// defaultRunnerAPITimeout 执行节点协议单个请求的处理超时：状态文件与计划文件至多 32MiB，要解析、压缩、加密并写库。
	defaultRunnerAPITimeout = 60 * time.Second
	// 连接级读写超时：请求体至多约 80MiB（结束请求带计划文件），领取应答至多约 45MiB（带着计划文件），
	// 慢连接不得长期占住处理协程。
	runnerAPIReadTimeout  = 120 * time.Second
	runnerAPIWriteTimeout = 120 * time.Second
)

// Metrics 引擎可观测指标（OTel → Prometheus /metrics），指标名前缀 provision_。标签只有固定枚举值，
// 不含运行 ID、栈 ID、节点 ID 等高基数或敏感内容。底座 kit/obs.Meter 提供 provision_loop_runs_total /
// provision_loop_items_total（loop.Recorder）。
type Metrics struct {
	*obs.Meter
	calls metric.Int64Counter
	runs  metric.Int64Counter
}

var _ biz.Observer = (*Metrics)(nil)

// NewMetrics 构造指标与导出器。
func NewMetrics() (*Metrics, func(), error) {
	base, cleanup, err := obs.NewMeter("provision")
	if err != nil {
		return nil, nil, err
	}
	meter := base.Meter()
	m := &Metrics{Meter: base}
	if m.calls, err = meter.Int64Counter("provision_runner_api_requests_total", metric.WithDescription("runner protocol requests by operation and result")); err != nil {
		return nil, nil, err
	}
	if m.runs, err = meter.Int64Counter("provision_runs_total", metric.WithDescription("run and state events by event")); err != nil {
		return nil, nil, err
	}
	return m, cleanup, nil
}

// ObserveCall implements biz.Observer.
func (m *Metrics) ObserveCall(ctx context.Context, op, result string) {
	m.calls.Add(ctx, 1, metric.WithAttributes(attribute.String("op", op), attribute.String("result", result)))
}

// AddRuns implements biz.Observer.
func (m *Metrics) AddRuns(ctx context.Context, event string, n int) {
	m.runs.Add(ctx, int64(n), metric.WithAttributes(attribute.String("event", event)))
}

// NewHTTPServer 健康检查 / 指标监听（kit/httpx.NewPlaneServer）：只有 /healthz（就绪：数据库可达；失败时应答只有
// 笼统说明，驱动的错误原文只进日志）、/livez（存活：不查数据库——用 /healthz 做存活探针，数据库一抖动所有实例都会
// 被重启）与 /metrics，没有业务路由；两种角色都启动。
func NewHTTPServer(c *conf.Server, logger *slog.Logger, pinger biz.Pinger) *khttp.Server {
	return httpx.NewPlaneServer(c.GetHttp(), httpx.PlaneOptions{
		Logger: logger,
		Probes: []httpx.Probe{{Name: "database", Check: func(context.Context) error { return pinger.Ping() }}},
	})
}

// runnerSourceKey 执行节点协议监听的认证失败来源键。Bearer 令牌能解析出节点 ID 且该节点真实存在（known）时按节点计：
// node:<id>@<来源地址>（同一节点 ID 只能被它自己的地址封住，别处伪造 ID 狂刷不会把真节点锁在门外）；解析不出来
// 或节点不存在，退回按连接对端地址计——轮换伪造的节点 ID 换不来额度，也撑不大窗口的有界表。
func runnerSourceKey(known func(ctx context.Context, id string) bool) func(*http.Request) string {
	source := httpx.SourceKey(nil)
	return func(r *http.Request) string {
		ip := source(r)
		const prefix = "bearer "
		h := r.Header.Get("Authorization")
		if len(h) <= len(prefix) || !strings.EqualFold(h[:len(prefix)], prefix) {
			return ip
		}
		id, _, ok := provisioncontract.ParseRunnerToken(strings.TrimSpace(h[len(prefix):]))
		if !ok || known == nil {
			return ip
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if !known(ctx, id) {
			return ip
		}
		if ip == "" {
			return "node:" + id
		}
		return "node:" + id + "@" + ip
	}
}

// RunnerAPIServer 引擎面向执行节点的协议监听（独立端口，可单独对执行节点所在网络开放）。
type RunnerAPIServer struct {
	*khttp.Server
}

// NewRunnerAPIServer 构造执行节点协议监听：只注册 kit/provisioncontract 的路径；连接级超时加固；配置了证书则
// 启用 TLS（1.2+），否则必须显式 allow_plaintext 才明文监听（仅限开发或已有外层 TLS 终结）。
// 这是机器入口，三道限量：监听层按来源计认证失败（kit/httpx.AuthFailureFilter：20 次 / 分钟 / 来源，之后一分钟内 429）；
// 每个处理器先鉴权（Bearer 接入令牌）再按接口限请求体；带大请求体的接口另有按节点的并发闸（service 层，kit/throttle.Gate）。
// 不挂请求日志中间件——请求与应答里有凭据与状态。未启用 engine 角色时返回 nil（不监听、不读证书）。
func NewRunnerAPIServer(roles conf.Roles, c *conf.Server, svc *service.RunnerService, logger *slog.Logger, authFailures *throttle.Window) (*RunnerAPIServer, error) {
	if !roles.Has(conf.RoleEngine) {
		return nil, nil
	}
	rc := c.GetRunner()
	addr := rc.GetAddr()
	if addr == "" {
		addr = defaultRunnerAPIAddr
	}
	timeout := defaultRunnerAPITimeout
	if d := rc.GetTimeout().AsDuration(); d > 0 {
		timeout = d
	}
	opts := []khttp.ServerOption{
		khttp.Address(addr),
		khttp.Timeout(timeout),
		// 切断 kratos 对未匹配路径回退到 http.DefaultServeMux 的行为：进程里 kit/httpx import 了 net/http/pprof，
		// 不切断的话这个对执行节点开放的端口会不经鉴权暴露 /debug/pprof/*。
		khttp.NotFoundHandler(http.NotFoundHandler()),
		khttp.MethodNotAllowedHandler(http.NotFoundHandler()),
		// 只计 401；403 是令牌正确但节点被停用，节点据此停止领取，不算失败。
		khttp.Filter(httpx.AuthFailureFilter(authFailures, runnerSourceKey(svc.KnownRunner), http.StatusUnauthorized)),
	}
	if rc.GetNetwork() != "" {
		opts = append(opts, khttp.Network(rc.GetNetwork()))
	}
	cert, key := rc.GetCertFile(), rc.GetKeyFile()
	switch {
	case cert != "" && key != "":
		pair, err := tls.LoadX509KeyPair(cert, key)
		if err != nil {
			return nil, fmt.Errorf("load runner api tls certificate: %w", err)
		}
		opts = append(opts, khttp.TLSConfig(&tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{pair}}))
	case cert != "" || key != "":
		return nil, errors.New("server.runner.cert_file and server.runner.key_file must be set together")
	case !rc.GetAllowPlaintext():
		return nil, errors.New("server.runner: no TLS certificate configured; set server.runner.cert_file/key_file, or set server.runner.allow_plaintext=true only when TLS is terminated in front of it (runner tokens, cloud credentials and state files travel on this port)")
	default:
		logger.Warn("runner api serves plain HTTP (server.runner.allow_plaintext=true): runner tokens, cloud credentials and state files travel unencrypted; make sure TLS is terminated in front of it")
	}
	srv := khttp.NewServer(opts...)
	httpx.HardenServer(srv)
	srv.ReadTimeout = runnerAPIReadTimeout
	srv.WriteTimeout = runnerAPIWriteTimeout
	for path, h := range svc.Routes() {
		srv.HandleFunc(path, h)
	}
	return &RunnerAPIServer{Server: srv}, nil
}

// NewServers 按角色装配 kratos 托管的全部 Server：健康检查 / 指标监听恒有；engine 角色加执行节点
// 协议监听与后台循环；runner 角色加执行节点。
func NewServers(roles conf.Roles, logger *slog.Logger, hs *khttp.Server, api *RunnerAPIServer, workers *worker.Set, rn *RunnerNode) []transport.Server {
	servers := []transport.Server{hs}
	loops := 0
	if roles.Has(conf.RoleEngine) && api != nil {
		// 两种角色同在一个进程：停机时先等本进程的节点停完（它收尾时还要向这个监听上报），再关闭监听。
		if roles.Has(conf.RoleRunner) && rn != nil {
			servers = append(servers, httpx.StopAfter(api, rn.Wait))
		} else {
			servers = append(servers, api)
		}
		for _, l := range workers.Engine {
			servers = append(servers, l)
		}
		loops = len(workers.Engine)
	}
	if roles.Has(conf.RoleRunner) && rn != nil {
		servers = append(servers, rn)
	}
	logger.Info("provision roles enabled", "roles", roles.List(conf.AllRoles()...), "engine_loops", loops)
	return servers
}
