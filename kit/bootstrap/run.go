package bootstrap

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/lanyulei/reborn/backend/kit/buildinfo"
	"github.com/lanyulei/reborn/backend/kit/heartbeat"
	"github.com/lanyulei/reborn/backend/kit/httpx"
	"github.com/lanyulei/reborn/backend/kit/keycheck"
	"github.com/lanyulei/reborn/backend/kit/kitconf"

	"github.com/go-kratos/kratos/v3"
	"github.com/go-kratos/kratos/v3/log"
	"github.com/go-kratos/kratos/v3/transport"
	"google.golang.org/protobuf/proto"

	_ "go.uber.org/automaxprocs" // 容器里按 cgroup 配额设置 GOMAXPROCS
	// 内嵌 IANA 时区数据库：镜像（distroless / scratch）没有 /usr/share/zoneinfo 时
	// time.LoadLocation("Asia/Shanghai") 会失败——静默规则 / 工作日历 / 周期屏蔽会退化成 UTC。
	_ "time/tzdata"
)

// DefaultStopTimeout 停机总时限的缺省值：worker 循环在此窗口内跑完在途迭代（两段式停机见 kit/loop），
// 超时才硬中止；kratos 缺省无界，一个卡住的循环会让进程永远停不下来。
const DefaultStopTimeout = 30 * time.Second

// Options 进程级选项。
type Options struct {
	// Name / Version 服务名与版本（main 的 -ldflags 注入值）：kratos App 的 Name/Version 与日志的 service.* 字段。
	Name    string
	Version string
	// StopTimeout 停机总时限；0 = DefaultStopTimeout。配置加载之后才算得出来的时限（如执行节点的
	// drain_timeout + cancel_grace）由 Plan.StopTimeout 给出，优先于这里。
	StopTimeout time.Duration
}

// Plan 配置加载之后、由服务给出的装配计划。
type Plan struct {
	// DSN 共享密钥核对与实例登记（kit/heartbeat）用的数据库连接串；空 = 不连库（纯执行节点这类不连库的角色）。
	DSN string
	// Roles 本进程启用的角色（实例登记里展示，如 engine、runner）；没有角色之分的服务留空。
	Roles []string
	// Keys 待核对的共享密钥（与 core 登记的指纹比对，不一致直接中止启动）。nil = 取配置类型 SharedKeys() 的声明
	//（缺省，各服务不用在 main 里手列）；显式给空切片 = 跳过核对。
	Keys []keycheck.Key
	// StopTimeout 按配置算出的停机总时限；> 0 时覆盖 Options.StopTimeout（kratos 据此给每个 Server 的 Stop ctx
	// 设时限，短于服务自己的停机编排时在途工作会被硬中止）。0 = 用 Options 的。
	StopTimeout time.Duration
	// Servers 装配 kratos 托管的全部 Server（wire 注入在这里调用），返回 cleanup。
	Servers func(logger *slog.Logger) ([]transport.Server, func(), error)
}

var (
	confOnce sync.Once
	confPath string
)

// confFlag 登记 -conf 标志（只登记一次：同一进程里多次 Run——测试——不重复定义）。
func confFlag() {
	confOnce.Do(func() {
		if f := flag.CommandLine.Lookup("conf"); f != nil {
			confPath = f.Value.String()
			return
		}
		flag.StringVar(&confPath, "conf", "../../configs", "config path, eg: -conf config.yaml")
	})
}

// Run 是数据面 main 的全部流程：-conf 标志 → 日志（slog JSON，敏感字段脱敏）→ 配置加载（共享基线 → 服务
// configs → REBORN_ 环境变量）进 *B（服务自己的 conf.Bootstrap）→ plan（wire 注入；密钥清单缺省取
// bc.SharedKeys()）→ 密钥审计（配置里按约定是共享密钥的值都要在清单里，见 keycheck.Audit）→ 共享密钥核对
// → kratos App（ID = 主机名、StopTimeout）运行到收到信号。任一步失败 panic（启动期错误不该被吞）。
// 配置类型必须实现 kitconf.SharedKeySource（手写 internal/conf/keys.go）：新服务漏了在编译期就报。
func Run[B any, PB interface {
	*B
	kitconf.SharedKeySource
}](o Options, plan func(bc PB) (Plan, error)) {
	confFlag()
	flag.Parse()
	if f := flag.CommandLine.Lookup("conf"); f != nil {
		confPath = f.Value.String()
	}
	id, _ := os.Hostname()
	logger := httpx.NewLogger(httpx.JSONHandler(os.Stdout), id, o.Name, o.Version)
	log.SetDefault(logger)

	var bc B
	pb := PB(&bc)
	if err := Load(confPath, pb); err != nil {
		panic(err)
	}
	p, err := plan(pb)
	if err != nil {
		panic(err)
	}
	// Keys 为 nil = 由配置自报并核对完整性；显式空切片 = 跳过密钥核对（含完整性审计）。
	explicitSkip := p.Keys != nil && len(p.Keys) == 0
	if p.Keys == nil {
		p.Keys = pb.SharedKeys()
	}
	if msg, ok := any(pb).(proto.Message); ok && !explicitSkip {
		if err := keycheck.Audit(msg, p.Keys); err != nil {
			panic(err)
		}
	}
	if len(p.Keys) > 0 {
		if err := keycheck.Startup(context.Background(), logger, p.DSN, false, p.Keys...); err != nil {
			panic(err)
		}
	}
	servers, cleanup, err := p.Servers(logger)
	if err != nil {
		panic(err)
	}
	if cleanup != nil {
		defer cleanup()
	}
	// 实例登记：系统状态页据此得知这个服务在跑、跑的是哪个版本（旁路，失败只记日志）。
	defer heartbeat.Start(logger, p.DSN, heartbeat.Info{Service: o.Name, Version: buildinfo.Version(o.Version), Roles: p.Roles})()
	o.StopTimeout = stopTimeout(o, p)
	if err := NewApp(o, id, logger, servers).Run(); err != nil {
		panic(err)
	}
}

// stopTimeout 停机总时限的取值顺序：Plan（按配置算出）> Options > DefaultStopTimeout。
func stopTimeout(o Options, p Plan) time.Duration {
	switch {
	case p.StopTimeout > 0:
		return p.StopTimeout
	case o.StopTimeout > 0:
		return o.StopTimeout
	default:
		return DefaultStopTimeout
	}
}

// NewApp 组装 kratos.App：ID / Name / Version / Logger / Server 与停机总时限。
func NewApp(o Options, id string, logger *slog.Logger, servers []transport.Server) *kratos.App {
	stop := o.StopTimeout
	if stop <= 0 {
		stop = DefaultStopTimeout
	}
	return kratos.New(
		kratos.ID(id),
		kratos.Name(o.Name),
		kratos.Version(o.Version),
		kratos.Metadata(map[string]string{}),
		kratos.Logger(logger),
		kratos.Server(servers...),
		kratos.StopTimeout(stop),
	)
}
