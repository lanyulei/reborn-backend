// Package server 构造传输层与后台组件的装配：角色门控（SERVER_ROLES）、健康检查 / 指标监听、
// 引擎面向执行节点的协议监听、指标。
package server

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/cicd/internal/biz"
	"github.com/lanyulei/reborn/backend/cicd/internal/conf"
	"github.com/lanyulei/reborn/backend/cicd/internal/runner"
	"github.com/lanyulei/reborn/backend/cicd/internal/service"
	"github.com/lanyulei/reborn/backend/cicd/internal/worker"
	"github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/httpx"
	"github.com/lanyulei/reborn/backend/kit/loop"
	"github.com/lanyulei/reborn/backend/kit/obs"
	"github.com/lanyulei/reborn/backend/kit/throttle"

	"github.com/go-kratos/kratos/v3/transport"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"github.com/google/wire"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// ProviderSet is server providers.
var ProviderSet = wire.NewSet(
	conf.NewRoles, NewMetrics, wire.Bind(new(loop.Recorder), new(*Metrics)), wire.Bind(new(biz.Observer), new(*Metrics)),
	httpx.NewAuthFailureWindow, NewHTTPServer, NewRunnerAPIServer, NewRunner, NewServers, NewDebugOptions,
)

const (
	// defaultHTTPAddr 健康检查 / 指标监听的缺省地址（推导 advertise_addr 用）。
	defaultHTTPAddr = "0.0.0.0:8080"
	// defaultRunnerAPIAddr 执行节点协议监听的缺省地址。
	defaultRunnerAPIAddr = "0.0.0.0:8081"
	// defaultRunnerAPITimeout 执行节点协议单个请求的处理超时（上报可带数百 KB 日志并写库）。
	defaultRunnerAPITimeout = 45 * time.Second
	// 连接级读写超时：请求体至多 8MiB，领取应答至多约 6MiB（带着待分发的文件），慢连接不得长期占住处理协程。
	// 写超时与执行节点的领取超时一致（60s）。
	runnerAPIReadTimeout  = 30 * time.Second
	runnerAPIWriteTimeout = 90 * time.Second
)

// Metrics 引擎可观测指标（OTel → Prometheus /metrics），指标名前缀 cicd_。标签只有固定枚举值，
// 不含执行 ID、节点 ID 等高基数或敏感内容。底座 kit/obs.Meter 提供 cicd_loop_runs_total / cicd_loop_items_total（loop.Recorder）。
type Metrics struct {
	*obs.Meter
	calls metric.Int64Counter
	jobs  metric.Int64Counter
}

var _ biz.Observer = (*Metrics)(nil)

// NewMetrics 构造指标与导出器。
func NewMetrics() (*Metrics, func(), error) {
	base, cleanup, err := obs.NewMeter("cicd")
	if err != nil {
		return nil, nil, err
	}
	meter := base.Meter()
	m := &Metrics{Meter: base}
	if m.calls, err = meter.Int64Counter("cicd_runner_api_requests_total", metric.WithDescription("runner protocol requests by operation and result")); err != nil {
		return nil, nil, err
	}
	if m.jobs, err = meter.Int64Counter("cicd_jobs_total", metric.WithDescription("job state events by event")); err != nil {
		return nil, nil, err
	}
	return m, cleanup, nil
}

// ObserveCall implements biz.Observer.
func (m *Metrics) ObserveCall(ctx context.Context, op, result string) {
	m.calls.Add(ctx, 1, metric.WithAttributes(attribute.String("op", op), attribute.String("result", result)))
}

// AddJobs implements biz.Observer.
func (m *Metrics) AddJobs(ctx context.Context, event string, n int) {
	m.jobs.Add(ctx, int64(n), metric.WithAttributes(attribute.String("event", event)))
}

// NewHTTPServer 健康检查 / 指标监听（kit/httpx.NewPlaneServer）：/healthz（就绪：数据库可达；失败时应答只有
// 笼统说明，驱动的错误原文只进日志）、/livez（存活：不查数据库——用 /healthz 做存活探针，数据库一抖动所有实例都会
// 被重启，在途作业跟着被杀）与 /metrics；两种角色都启动。engine 角色另挂 core 接入调试终端的内部接口
// （cicdcontract.InternalDebugPath，planeid 签名身份头，见 service.DebugService）。
func NewHTTPServer(roles conf.Roles, c *conf.Server, logger *slog.Logger, pinger biz.Pinger, debug *service.DebugService) *khttp.Server {
	srv := httpx.NewPlaneServer(c.GetHttp(), httpx.PlaneOptions{
		Logger: logger,
		Probes: []httpx.Probe{{Name: "database", Check: func(context.Context) error { return pinger.Ping() }}},
	})
	if roles.Has(conf.RoleEngine) {
		srv.HandleFunc(cicdcontract.InternalDebugPath, debug.ServeHTTP)
	}
	return srv
}

// NewDebugOptions 调试终端用例的参数：core 访问本实例的地址取 server.advertise_addr，空则由主机名与 server.http.addr
// 的端口推出（与容器平台数据面的 NewRegistryOptions 同一口径）。
func NewDebugOptions(c *conf.Server) (biz.DebugOptions, error) {
	advertise := strings.TrimRight(strings.TrimSpace(c.GetAdvertiseAddr()), "/")
	if advertise == "" {
		addr := c.GetHttp().GetAddr()
		if addr == "" {
			addr = defaultHTTPAddr
		}
		_, port, err := net.SplitHostPort(addr)
		if err != nil {
			return biz.DebugOptions{}, fmt.Errorf("server.http.addr: %w", err)
		}
		host, err := os.Hostname()
		if err != nil || host == "" {
			host = "cicd"
		}
		advertise = "http://" + net.JoinHostPort(host, port)
	}
	return biz.DebugOptions{EngineAddr: advertise}, nil
}

// runnerSourceKey 执行节点协议监听的认证失败来源键。Bearer 令牌能解析出节点 ID（kit/cicdcontract 的「<id>.<secret>」
// 形态）且该节点真实存在（known，见 biz.RunnerUsecase.KnownRunner）时按节点计：node:<id>（再带上来源地址——同一节点 ID
// 只能被它自己的地址封住，别处伪造 ID 狂刷不会把真节点锁在门外）；解析不出来（没带令牌 / 形态不对）或节点不存在，
// 退回按连接对端地址计。此前只按对端地址计，同一 NAT 出口后面的多个节点里有一个令牌被重置就会把其余节点一起封掉；
// 而不查节点是否存在的话，轮换伪造的节点 ID 既能换来无限额度，又能撑满窗口的有界表、整表清空后放过所有人。
func runnerSourceKey(known func(ctx context.Context, id string) bool) func(*http.Request) string {
	source := httpx.SourceKey(nil)
	return func(r *http.Request) string {
		ip := source(r)
		const prefix = "bearer "
		h := r.Header.Get("Authorization")
		if len(h) <= len(prefix) || !strings.EqualFold(h[:len(prefix)], prefix) {
			return ip
		}
		id, _, ok := cicdcontract.ParseRunnerToken(strings.TrimSpace(h[len(prefix):]))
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

// limitRequestBody kit/httpx.LimitRequestBody（8MiB），只放过依赖缓存与制品的存入路径：归档可达 2 GiB / 1 GiB，上限由 biz 按
// Content-Length 与配额判定；取路径没有请求体，照常限制。
func limitRequestBody(next http.Handler) http.Handler {
	limited := httpx.LimitRequestBody(next)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == cicdcontract.RunnerPathCachePut || r.URL.Path == cicdcontract.RunnerPathArtifactPut {
			next.ServeHTTP(w, r)
			return
		}
		limited.ServeHTTP(w, r)
	})
}

// RunnerAPIServer 引擎面向执行节点的协议监听（独立端口，可单独对执行节点所在网络开放）。
type RunnerAPIServer struct {
	*khttp.Server
	svc *service.RunnerService
}

// Stop implements transport.Server：先让在途的长轮询返回，再关监听——否则 Shutdown 要等满长轮询时长，
// 常常撞上停机上限被强制 Close，正在应答的领取会落空。
func (s *RunnerAPIServer) Stop(ctx context.Context) error {
	s.svc.BeginStop()
	return s.Server.Stop(ctx)
}

// NewRunnerAPIServer 构造执行节点协议监听：只注册 kit/cicdcontract 的接口；请求体上限 8MiB（缓存存入路径除外，
// 见 limitRequestBody）；连接级超时加固；配置了证书则启用 TLS（1.2+），否则明文 HTTP（仅限开发或已有外层 TLS 终结）。
// 单请求超时（khttp.Timeout）由路由中间件写进每个处理器的 ctx，缓存传输在 service 层自行脱离它并按块延长连接的读写期限。
// 鉴权在 service 层逐请求完成（Bearer 接入令牌），监听层按来源计认证失败；不挂请求日志中间件——请求与应答里有凭据。
// 未启用 engine 角色时返回 nil（不监听、不读证书）。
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
		// 按来源的接入令牌失败窗口（kit/httpx：20 次 / 分钟 / 来源，之后一分钟内 429）：只计 401；403 是令牌正确
		// 但节点被停用，节点据此停止领取，不算失败。来源键见 runnerSourceKey（真实节点的 ID 优先，不按 IP 连坐同 NAT 的节点）。
		khttp.Filter(httpx.AuthFailureFilter(authFailures, runnerSourceKey(svc.KnownRunner), http.StatusUnauthorized), limitRequestBody),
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
		return nil, errors.New("server.runner: no TLS certificate configured; set server.runner.cert_file/key_file, or set server.runner.allow_plaintext=true only when TLS is terminated in front of it (runner tokens and credentials travel on this port)")
	default:
		logger.Warn("runner api serves plain HTTP (server.runner.allow_plaintext=true): runner tokens and credentials travel unencrypted; make sure TLS is terminated in front of it")
	}
	srv := khttp.NewServer(opts...)
	httpx.HardenServer(srv)
	srv.ReadTimeout = runnerAPIReadTimeout
	srv.WriteTimeout = runnerAPIWriteTimeout
	for path, h := range svc.Routes() {
		srv.HandleFunc(path, h)
	}
	return &RunnerAPIServer{Server: srv, svc: svc}, nil
}

// afterRunner 两种角色同在一个进程时包住执行节点协议监听（kit/httpx.StopAfter）：停机时先等本进程的执行节点
// 停完（它的在途作业收尾时还要向这个监听上报），再关闭监听。
func afterRunner(api *RunnerAPIServer, rn *runner.Runner) transport.Server {
	return httpx.StopAfter(api, rn.Wait)
}

// StopTimeout 进程的停机总时限：有 runner 角色时按执行节点配置算（drain_timeout + cancel_grace + 收尾 + 余量，
// 见 runner.Config.StopTimeout），否则 0 = 取 kit/bootstrap 的缺省。kratos 的 Stop ctx 短于它时，同进程的协议监听
// 会先于节点关闭、节点收尾时的上报落空。
func StopTimeout(roles conf.Roles, c *conf.Runner, version runner.AgentVersion) (time.Duration, error) {
	if !roles.Has(conf.RoleRunner) {
		return 0, nil
	}
	cfg, err := runner.NewConfig(c, version)
	if err != nil {
		return 0, err
	}
	return cfg.StopTimeout(), nil
}

// NewRunner 构造执行节点；未启用 runner 角色时返回 nil（不校验 runner 配置：纯引擎部署不需要它）。
func NewRunner(roles conf.Roles, c *conf.Runner, version runner.AgentVersion, logger *slog.Logger) (*runner.Runner, error) {
	if !roles.Has(conf.RoleRunner) {
		return nil, nil
	}
	cfg, err := runner.NewConfig(c, version)
	if err != nil {
		return nil, err
	}
	return runner.New(cfg, logger)
}

// NewServers 按角色装配 kratos 托管的全部 Server：健康检查 / 指标监听恒有；engine 角色加执行节点
// 协议监听与后台循环；runner 角色加执行节点。
func NewServers(roles conf.Roles, logger *slog.Logger, hs *khttp.Server, api *RunnerAPIServer, workers *worker.Set, rn *runner.Runner) []transport.Server {
	servers := []transport.Server{hs}
	loops := 0
	if roles.Has(conf.RoleEngine) && api != nil {
		if rn != nil {
			servers = append(servers, afterRunner(api, rn))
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
	logger.Info("cicd roles enabled", "roles", roles.List(conf.AllRoles...), "engine_loops", loops)
	return servers
}
