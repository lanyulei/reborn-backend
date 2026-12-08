package httpx

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"time"

	"github.com/lanyulei/reborn/backend/kit/kitconf"

	"github.com/go-kratos/kratos/contrib/otel/v3/tracing"
	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/go-kratos/kratos/v3/middleware/logging"
	"github.com/go-kratos/kratos/v3/middleware/ratelimit"
	"github.com/go-kratos/kratos/v3/middleware/recovery"
	"github.com/go-kratos/kratos/v3/middleware/validate"
	"github.com/go-kratos/kratos/v3/transport"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Probe 是 /healthz 的一项就绪探针。/healthz 不鉴权：失败应答只有固定文案（Failure），Check 返回的错误
// （驱动的连接错误带着主机 / 账号 / 库名）只进日志。
type Probe struct {
	// Name 探针名（日志字段；也是缺省文案的主语）。
	Name string
	// Failure 失败时的应答文案；空 = "<Name> unreachable"。
	Failure string
	// Check 探测；返回错误即不就绪。
	Check func(ctx context.Context) error
}

// PlaneOptions 数据面 HTTP 监听的装配选项；零值可用。
type PlaneOptions struct {
	// Logger 访问日志与探针失败日志；nil = slog.Default()。
	Logger *slog.Logger
	// DefaultAddr 配置未给 addr 时的监听地址；空 = kratos 缺省。
	DefaultAddr string
	// DefaultTimeout 配置未给 timeout 时单个请求的处理超时；0 = kratos 缺省（1s）。
	DefaultTimeout time.Duration
	// ReadTimeout > 0 时设置读完整个请求（头 + 体）的上限（HardenServer 只设请求头与空闲超时）。
	ReadTimeout time.Duration
	// AccessLog 替换缺省的访问日志中间件 logging.Server(logger)（如 notify 的采样日志）；nil = 缺省。
	AccessLog middleware.Middleware
	// Middleware 追加在 rate-limit 之后的业务中间件（如只对部分操作生效的鉴权 selector）。
	Middleware []middleware.Middleware
	// Filters 排在限体之前的 http 过滤器（如把底层连接放进 ctx）。
	Filters []khttp.FilterFunc
	// BodyLimit 替换缺省的 8MiB 限体过滤器（如文件上传路径另有上限）；nil = LimitRequestBody。
	BodyLimit khttp.FilterFunc
	// Probes /healthz 的就绪探针，按序执行，任一失败即 503；空 = 恒为 ok。
	Probes []Probe
}

// NewPlaneServer 构造数据面的 HTTP 监听：中间件 recovery → tracing → 访问日志 → validate → rate-limit → Middleware；
// 过滤器 Filters → 限体；protojson 编解码；连接级超时加固；恒注册 /healthz（就绪：全部 Probes 通过）、/livez
// （存活：只说明进程活着，不查依赖——存活探针用它，否则数据库一抖动所有实例都会被重启）与 /metrics
// （Prometheus 全局注册表）；c.pprof 为 true 时另挂 /debug/pprof/*（只应答回环地址）。业务路由由调用方在返回值上注册。
func NewPlaneServer(c *kitconf.HTTP, o PlaneOptions) *khttp.Server {
	logger := o.Logger
	if logger == nil {
		logger = slog.Default()
	}
	accessLog := o.AccessLog
	if accessLog == nil {
		accessLog = logging.Server(logger)
	}
	ms := append([]middleware.Middleware{
		recovery.Recovery(),
		tracing.Server(),
		accessLog,
		validate.Validator(ProtoValidate),
		ratelimit.Server(),
	}, o.Middleware...)
	bodyLimit := o.BodyLimit
	if bodyLimit == nil {
		bodyLimit = LimitRequestBody
	}
	opts := []khttp.ServerOption{
		khttp.Middleware(ms...),
		khttp.Filter(append(append([]khttp.FilterFunc{}, o.Filters...), bodyLimit)...),
		khttp.RequestVarsDecoder(DecodeRequestVars),
		khttp.RequestQueryDecoder(DecodeRequestQuery),
		khttp.RequestDecoder(DecodeRequest),
		khttp.ResponseEncoder(EncodeResponse),
		// kratos 缺省把没匹配到的路径交给 http.DefaultServeMux：进程里只要 import 了 net/http/pprof（本包就有），
		// /debug/pprof/* 就会不经任何门控地暴露出去。这里切断回退：没注册的路径一律 404。
		khttp.NotFoundHandler(http.NotFoundHandler()),
		khttp.MethodNotAllowedHandler(http.NotFoundHandler()),
	}
	if network := c.GetNetwork(); network != "" {
		opts = append(opts, khttp.Network(network))
	}
	if addr := c.GetAddr(); addr != "" {
		opts = append(opts, khttp.Address(addr))
	} else if o.DefaultAddr != "" {
		opts = append(opts, khttp.Address(o.DefaultAddr))
	}
	if d := c.GetTimeout().AsDuration(); d > 0 {
		opts = append(opts, khttp.Timeout(d))
	} else if o.DefaultTimeout > 0 {
		opts = append(opts, khttp.Timeout(o.DefaultTimeout))
	}
	srv := khttp.NewServer(opts...)
	HardenServer(srv)
	if o.ReadTimeout > 0 {
		srv.ReadTimeout = o.ReadTimeout
	}
	srv.HandleFunc("/healthz", Healthz(logger, o.Probes...))
	srv.HandleFunc("/livez", func(w http.ResponseWriter, _ *http.Request) { writeOK(w) })
	srv.Handle("/metrics", promhttp.Handler())
	if c.GetPprof() {
		registerPprof(srv)
	}
	return srv
}

// Healthz 就绪探针处理器：按序执行 probes，任一失败即 503 + 固定文案，错误原文只进日志。
func Healthz(logger *slog.Logger, probes ...Probe) http.HandlerFunc {
	if logger == nil {
		logger = slog.Default()
	}
	return func(w http.ResponseWriter, r *http.Request) {
		for _, p := range probes {
			if p.Check == nil {
				continue
			}
			if err := p.Check(r.Context()); err != nil {
				logger.WarnContext(r.Context(), "health check failed", "probe", p.Name, "error", err)
				failure := p.Failure
				if failure == "" {
					failure = p.Name + " unreachable"
				}
				http.Error(w, failure, http.StatusServiceUnavailable)
				return
			}
		}
		writeOK(w)
	}
}

func writeOK(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	_, _ = w.Write([]byte("ok"))
}

// loopbackOnly 只放行对端地址是回环地址的请求。
func loopbackOnly(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host, _, err := net.SplitHostPort(r.RemoteAddr)
		if ip := net.ParseIP(host); err != nil || ip == nil || !ip.IsLoopback() {
			http.Error(w, "pprof is only available from the loopback interface", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// registerPprof 挂出 /debug/pprof/*（回环地址限定）。
func registerPprof(srv *khttp.Server) {
	srv.Handle("/debug/pprof/", loopbackOnly(http.HandlerFunc(pprof.Index)))
	srv.Handle("/debug/pprof/profile", loopbackOnly(http.HandlerFunc(pprof.Profile)))
	srv.Handle("/debug/pprof/trace", loopbackOnly(http.HandlerFunc(pprof.Trace)))
	srv.Handle("/debug/pprof/symbol", loopbackOnly(http.HandlerFunc(pprof.Symbol)))
	for _, name := range []string{"heap", "allocs", "goroutine", "mutex", "block", "threadcreate"} {
		srv.Handle("/debug/pprof/"+name, loopbackOnly(pprof.Handler(name)))
	}
}

// StopAfter 包住一个 Server：停机时先等 wait 返回（如等本进程的执行节点停完——它收尾时还要向这个监听上报），
// 再停 srv。kratos 对全部 Server 并发调用 Stop，不保证先后，停机顺序只能这样表达。
func StopAfter(srv transport.Server, wait func(ctx context.Context)) transport.Server {
	return &stopAfter{Server: srv, wait: wait}
}

type stopAfter struct {
	transport.Server
	wait func(ctx context.Context)
}

// Unwrap 返回被包住的 Server（测试与日志用）。
func (s *stopAfter) Unwrap() transport.Server { return s.Server }

// Stop implements transport.Server.
func (s *stopAfter) Stop(ctx context.Context) error {
	s.wait(ctx)
	return s.Server.Stop(ctx)
}

// StopHook 把一段收尾逻辑挂成 kratos 托管的 Server：Start 阻塞到 Stop，Stop 执行 fn（结束会话、放弃归属、
// 删除登记这类进程级收尾）。fn 自身不得依赖其它 Server 仍在运行（Stop 是并发的）。
func StopHook(fn func(ctx context.Context)) transport.Server {
	return &stopHook{fn: fn, done: make(chan struct{})}
}

type stopHook struct {
	fn   func(ctx context.Context)
	done chan struct{}
}

// Start implements transport.Server.
func (h *stopHook) Start(context.Context) error {
	<-h.done
	return nil
}

// Stop implements transport.Server.
func (h *stopHook) Stop(ctx context.Context) error {
	h.fn(ctx)
	close(h.done)
	return nil
}
