// Package server 构造传输层与后台组件的装配：角色门控（SERVER_ROLES）、内部接口监听（core → 数据面）、
// Agent 隧道入口监听、健康检查与指标。
package server

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"runtime"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/k8s/internal/biz"
	"github.com/lanyulei/reborn/backend/k8s/internal/conf"
	"github.com/lanyulei/reborn/backend/k8s/internal/data/kube"
	"github.com/lanyulei/reborn/backend/k8s/internal/service"
	"github.com/lanyulei/reborn/backend/k8s/internal/worker"
	"github.com/lanyulei/reborn/backend/kit/httpx"
	"github.com/lanyulei/reborn/backend/kit/instance"
	"github.com/lanyulei/reborn/backend/kit/loop"
	"github.com/lanyulei/reborn/backend/kit/obs"
	"github.com/lanyulei/reborn/backend/kit/planeid"
	kitroles "github.com/lanyulei/reborn/backend/kit/roles"
	"github.com/lanyulei/reborn/backend/kit/throttle"

	"github.com/go-kratos/kratos/v3/transport"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"github.com/google/wire"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// ProviderSet is server providers.
var ProviderSet = wire.NewSet(
	NewRoles, NewMetrics, wire.Bind(new(loop.Recorder), new(*Metrics)), wire.Bind(new(biz.Observer), new(*Metrics)),
	NewInternalKey, NewRegistryOptions, httpx.NewAuthFailureWindow, NewHTTPServer, NewServers,
	NewTunnelServer, NewTunnelBackend,
	NewGovSetup,
)

// 进程角色。
const (
	// RoleAPI 内部接口（/internal/v1/*、治理接口）与 Agent 隧道入口。
	RoleAPI = "api"
	// RoleWorker 后台循环：心跳、归属、配置轮询、探活、授权同步、摘要、事件采集、变更执行、清理与维护、Agent 对齐、巡检。
	RoleWorker = "worker"
)

// allRoles 全部角色（固定顺序，日志用）。
var allRoles = []string{RoleAPI, RoleWorker}

// Roles 启用的角色集合（kit/roles.Set）。
type Roles = kitroles.Set

// NewRoles 解析角色：环境变量 SERVER_ROLES 优先，其次 server.roles，两者皆空 = 全部角色（缺省两者都跑）；
// 未知角色名直接装配失败。集群归属（worker 的 ownership 循环）与按归属应答请求（api）共用进程内的缓存，
// 分开部署时 api 进程不持有任何集群——只在确有需要时拆分。
func NewRoles(c *conf.Server, logger *slog.Logger) (Roles, error) {
	set, _, err := kitroles.Resolve(c.GetRoles(), allRoles...)
	if err != nil {
		return nil, err
	}
	if !set.Has(RoleAPI) || !set.Has(RoleWorker) {
		logger.Warn("k8s data plane runs with a partial role set: cluster ownership (worker) and request serving (api) share the in-process cache; an api-only process owns no cluster", "roles", set.List(allRoles...))
	}
	return set, nil
}

// defaultHTTPAddr 内部接口监听的缺省地址。
const defaultHTTPAddr = "0.0.0.0:8060"

// defaultHTTPTimeout 普通请求的处理超时；流式接口不受它限制（见 service 层）。
const defaultHTTPTimeout = 30 * time.Second

// maxInstanceID 实例 ID 的最大长度（k8s_instance.id varchar(64)）。
const maxInstanceID = 61

// Metrics 数据面可观测指标（OTel → Prometheus /metrics），指标名前缀 k8s_。标签只有固定枚举值，
// 不含用户、对象名等高基数或敏感内容。底座 kit/obs.Meter 提供 k8s_loop_runs_total / k8s_loop_items_total（loop.Recorder）。
type Metrics struct {
	*obs.Meter
	auditFail metric.Int64Counter
	streams   metric.Int64UpDownCounter
}

var _ biz.Observer = (*Metrics)(nil)

// observe 登记按需采集的指标：各资源类型的缓存对象数、进程堆内存。
func (m *Metrics) observe(kubes *kube.Manager) error {
	meter := m.Meter.Meter()
	cached, err := meter.Int64ObservableGauge("k8s_cache_objects", metric.WithDescription("cached objects by resource type, all owned clusters"))
	if err != nil {
		return err
	}
	heap, err := meter.Int64ObservableGauge("k8s_heap_bytes", metric.WithDescription("live heap bytes of the process"))
	if err != nil {
		return err
	}
	_, err = meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		for res, n := range kubes.CacheStats() {
			o.ObserveInt64(cached, int64(n), metric.WithAttributes(attribute.String("resource", res)))
		}
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		o.ObserveInt64(heap, int64(ms.HeapAlloc)) //nolint:gosec // 堆大小不会溢出 int64
		return nil
	}, cached, heap)
	return err
}

// NewMetrics 构造指标与导出器。
func NewMetrics() (*Metrics, func(), error) {
	base, cleanup, err := obs.NewMeter("k8s")
	if err != nil {
		return nil, nil, err
	}
	meter := base.Meter()
	m := &Metrics{Meter: base}
	if m.auditFail, err = meter.Int64Counter("k8s_audit_write_failures_total", metric.WithDescription("audit rows that could not be written")); err != nil {
		return nil, nil, err
	}
	if m.streams, err = meter.Int64UpDownCounter("k8s_open_streams", metric.WithDescription("open streams and terminal sessions by kind")); err != nil {
		return nil, nil, err
	}
	return m, cleanup, nil
}

// AuditFailed implements biz.Observer.
func (m *Metrics) AuditFailed() { m.auditFail.Add(context.Background(), 1) }

// StreamDelta implements biz.Observer.
func (m *Metrics) StreamDelta(kind string, delta int) {
	m.streams.Add(context.Background(), int64(delta), metric.WithAttributes(attribute.String("kind", kind)))
}

// NewInternalKey 内部密钥环（plane.internal_key，逗号分隔多把：轮换期两边同时配 `新,旧`）。任一把不足 32 字节
// 按未配置处理（每个内部请求都会被拒绝），不阻断启动。
func NewInternalKey(c *conf.Plane, logger *slog.Logger) service.InternalKey {
	keys, err := planeid.ParseKeyring(c.GetInternalKey())
	if err != nil {
		logger.Error("plane.internal_key has a key shorter than 32 bytes: every internal request will be rejected")
		keys = planeid.Keyring{}
	}
	return service.InternalKey{Keys: keys}
}

// NewHTTPServer 内部接口监听（kit/httpx.NewPlaneServer）：/healthz、/livez、/metrics 恒有；/internal/v1/* 与治理接口
// 仅 api 角色注册（原生 http 处理器，不经 kratos 中间件——请求体里有 YAML 与 Secret 内容，访问日志在业务层以审计落库）；
// 过滤器：按来源的身份校验失败窗口 → 连接上下文 → 限体。
// 文件上传路径不受通用 8MiB 限体（按文件传输上限另行约束）。
func NewHTTPServer(c *conf.Server, roles Roles, logger *slog.Logger, pinger biz.Pinger, internal *service.InternalService, gov *service.GovService, _ GovSetup, authFailures *throttle.Window) *khttp.Server {
	srv := httpx.NewPlaneServer(c.GetHttp(), httpx.PlaneOptions{
		Logger:         logger,
		DefaultAddr:    defaultHTTPAddr,
		DefaultTimeout: defaultHTTPTimeout,
		// 最外层是按来源的身份校验失败窗口（kit/httpx：20 次 / 分钟 / 来源，之后一分钟内 429）：只计 401。
		Filters:   []khttp.FilterFunc{httpx.AuthFailureFilter(authFailures, httpx.SourceKey(nil), http.StatusUnauthorized), service.KeepConnContext},
		BodyLimit: limitBody,
		Probes:    []httpx.Probe{{Name: "database", Check: func(context.Context) error { return pinger.Ping() }}},
	})
	if roles.Has(RoleAPI) {
		internal.Register(srv.HandlePrefix, srv.Handle)
		gov.Register(srv.HandlePrefix, srv.Handle)
	}
	return srv
}

// NewRegistryOptions 实例 ID（主机名 + 启动随机串，kit/instance）与 core 访问本实例的地址：优先 server.advertise_addr；
// 其次旧键 server.http.advertise_addr（2026-12 之前的位置，kitconf.HTTP 为此保留了字段；读到即 WARN 提示迁移——
// 此前该键会被配置解析静默丢弃，地址回落成主机名）；两者皆空由主机名与监听端口推出。
func NewRegistryOptions(c *conf.Server, p *conf.Plane, logger *slog.Logger) (biz.RegistryOptions, error) {
	id := instance.ID(maxInstanceID)
	advertise := strings.TrimRight(c.GetAdvertiseAddr(), "/")
	if legacy := strings.TrimRight(c.GetHttp().GetAdvertiseAddr(), "/"); legacy != "" {
		if advertise == "" {
			advertise = legacy
			logger.Warn("server.http.advertise_addr is deprecated: move it to server.advertise_addr (the value is still honored this release)", "advertise_addr", legacy)
		} else if legacy != advertise {
			logger.Warn("server.http.advertise_addr is ignored because server.advertise_addr is set; remove the old key", "ignored", legacy, "advertise_addr", advertise)
		}
	}
	if advertise == "" {
		addr := c.GetHttp().GetAddr()
		if addr == "" {
			addr = defaultHTTPAddr
		}
		_, port, err := net.SplitHostPort(addr)
		if err != nil {
			return biz.RegistryOptions{}, fmt.Errorf("server.http.addr: %w", err)
		}
		host, err := os.Hostname()
		if err != nil || host == "" {
			host = "k8s"
		}
		advertise = "http://" + net.JoinHostPort(host, port)
	}
	return biz.RegistryOptions{
		InstanceID: id, Addr: advertise,
		Lease: p.GetLease().AsDuration(), MaxClusters: int(p.GetMaxClusters()),
	}, nil
}

// shutdown 进程级收尾（挂成 httpx.StopHook）：结束终端会话（会话记录落库）、放弃集群归属、删除实例登记。
// 两步各用自己的时限：终端会话收尾慢（会话记录、录制落库）不应挤掉「放弃归属」的时间——归属放不掉，
// 其他实例要等租约过期才能接手。
func shutdown(registry *biz.Registry, exec *biz.ExecManager) func(ctx context.Context) {
	return func(ctx context.Context) {
		ectx, ecancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		exec.Shutdown(ectx)
		ecancel()
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		registry.Shutdown(sctx)
	}
}

// NewServers 按角色装配 kratos 托管的全部 Server：内部接口监听与收尾钩子恒有；隧道入口属 api；后台循环属 worker。
// kratos 逆序停止并不保证，故收尾钩子自身不依赖其他 Server 仍在运行。
func NewServers(roles Roles, hs *khttp.Server, workers *worker.Set, registry *biz.Registry, scopes *biz.ScopeSyncer, exec *biz.ExecManager, kubes *kube.Manager,
	opts biz.RegistryOptions, metrics *Metrics, logger *slog.Logger,
	tun *TunnelServer, agents *biz.AgentKeeper, agentLoops *worker.AgentLoops, govLoops *worker.GovLoops,
) ([]transport.Server, error) {
	registry.WithOptions(opts)
	registry.WithAgents(agents)
	registry.OnScopeChange(kubes.ClearAccess)
	scopes.OnApplied(kubes.ClearClusterAccess)
	if err := metrics.observe(kubes); err != nil {
		return nil, err
	}
	servers := []transport.Server{hs, httpx.StopHook(shutdown(registry, exec))}
	loops := 0
	if roles.Has(RoleAPI) {
		servers = append(servers, tun)
	}
	if roles.Has(RoleWorker) {
		for _, group := range [][]*loop.Loop{workers.Loops, agentLoops.Loops, govLoops.Loops} {
			for _, l := range group {
				servers = append(servers, l)
			}
			loops += len(group)
		}
	}
	logger.Info("k8s data plane starting", "instance", opts.InstanceID, "advertise_addr", opts.Addr, "roles", roles.List(allRoles...), "loops", loops)
	return servers, nil
}
