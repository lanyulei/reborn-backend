// Package main 组装 core 服务：仅做配置加载、日志装配与 wire 注入，
// 不包含任何业务分支（见 AGENTS.md §1 分层契约）。
package main

import (
	"context"
	"flag"
	"log/slog"
	"os"

	"github.com/lanyulei/reborn/backend/core/internal/biz"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/core/internal/server"
	"github.com/lanyulei/reborn/backend/core/internal/worker"
	"github.com/lanyulei/reborn/backend/kit/bootstrap"
	"github.com/lanyulei/reborn/backend/kit/buildinfo"
	"github.com/lanyulei/reborn/backend/kit/heartbeat"
	"github.com/lanyulei/reborn/backend/kit/httpx"
	"github.com/lanyulei/reborn/backend/kit/keycheck"
	kitroles "github.com/lanyulei/reborn/backend/kit/roles"

	"github.com/go-kratos/kratos/v3"
	"github.com/go-kratos/kratos/v3/log"
	"github.com/go-kratos/kratos/v3/transport"
	"github.com/go-kratos/kratos/v3/transport/http"

	_ "go.uber.org/automaxprocs"
	// 内嵌 IANA 时区数据库：镜像（distroless / scratch）没有 /usr/share/zoneinfo 时
	// time.LoadLocation("Asia/Shanghai") 会失败——流程工作日历会静默退化成自然时间。
	_ "time/tzdata"
)

// go build -ldflags "-X main.Name=... -X main.Version=..."
var (
	// Name is the name of the compiled software.
	Name string
	// Version is the version of the compiled software.
	Version string
	// flagconf is the config path flag.
	flagconf string

	id, _ = os.Hostname()
)

func init() {
	flag.StringVar(&flagconf, "conf", "../../configs", "config path, eg: -conf config.yaml")
}

// newApp 组装 kratos.App；只做装配（HTTP 服务器 + 各域的后台循环）。
// 后台循环只在 worker 角色下启动，且只起 server.loops / SERVER_LOOPS 选中的分组（缺省全部）；
// HTTP 服务器恒有（非 api 角色时只剩探活与指标端点）。
func newApp(logger *slog.Logger, roles server.Roles, groups worker.Groups, hs *http.Server, oncall *worker.OncallLoops, files *worker.FileLoops,
	workflows *worker.WorkflowLoops, tickets *worker.TicketLoops, monitors *worker.MonitorLoops, k8s *worker.K8sLoops, jobs *worker.JobLoops,
	knowledge *worker.KnowledgeLoops, incidents *worker.IncidentLoops, agents *worker.AgentLoops, cicd *worker.CicdLoops, telemetry *worker.TelemetryLoops, cost *worker.CostLoops, cmdb *worker.CmdbLoops, provision *worker.ProvisionLoops, bus *worker.BusLoops,
	operations *bizsystem.OperationRegistryUsecase, audit *bizsystem.OperationLogRecorder,
) *kratos.App {
	servers := []transport.Server{hs}
	if roles.Has(server.RoleWorker) {
		servers = append(servers, groups.Servers(
			worker.Named{Group: worker.GroupOncall, Loops: oncall}, worker.Named{Group: worker.GroupFile, Loops: files},
			worker.Named{Group: worker.GroupWorkflow, Loops: workflows}, worker.Named{Group: worker.GroupTicket, Loops: tickets},
			worker.Named{Group: worker.GroupMonitor, Loops: monitors}, worker.Named{Group: worker.GroupK8s, Loops: k8s},
			worker.Named{Group: worker.GroupJob, Loops: jobs}, worker.Named{Group: worker.GroupKnowledge, Loops: knowledge},
			worker.Named{Group: worker.GroupIncident, Loops: incidents}, worker.Named{Group: worker.GroupAgent, Loops: agents},
			worker.Named{Group: worker.GroupCicd, Loops: cicd}, worker.Named{Group: worker.GroupTelemetry, Loops: telemetry},
			worker.Named{Group: worker.GroupCost, Loops: cost}, worker.Named{Group: worker.GroupCmdb, Loops: cmdb},
			worker.Named{Group: worker.GroupProvision, Loops: provision},
			worker.Named{Group: worker.GroupBus, Loops: bus},
		)...)
	}
	return kratos.New(
		kratos.ID(id),
		kratos.Name(Name),
		kratos.Version(Version),
		kratos.Metadata(map[string]string{}),
		kratos.Logger(logger),
		kratos.Server(servers...),
		// 启动前把 proto 注册表对齐到权限码字典（system_operation），并把角色上已无 rpc 对应的孤儿码写进日志。
		kratos.BeforeStart(operations.Reconcile),
		// 停机后把操作审计缓冲里剩下的写完。
		kratos.AfterStop(audit.Close),
		// 停机总时限（与数据面一致）：HTTP 监听给在途请求（含 SSE / 长请求）、后台循环给在途迭代至多这么久，
		// 到期硬中止；kratos 缺省无界，一条挂着的流会让进程永远停不下来。
		kratos.StopTimeout(bootstrap.DefaultStopTimeout),
	)
}

func main() {
	flag.Parse()

	// 日志：slog JSON handler 经 Kratos 包装；敏感字段在 handler 构建处统一脱敏
	//（FilterKey 按属性键过滤 + ReplaceAttr 对 args 内嵌凭据按内容打码），
	// 并附加 trace_id/span_id（由 tracing 中间件写入 ctx 后提取）。
	logger := httpx.NewLogger(httpx.JSONHandler(os.Stdout), id, Name, Version)
	log.SetDefault(logger)

	// 配置：kit 内嵌的共享基线 → 本服务 configs → REBORN_ 环境变量（后者覆盖前者）。
	var bc conf.Bootstrap
	if err := bootstrap.Load(flagconf, &bc); err != nil {
		panic(err)
	}
	// 共享密钥核对：core 负责登记指纹（首次写入为准），其余服务启动时比对；不一致直接中止启动。
	// 清单由 conf.Bootstrap.SharedKeys 声明；Audit 保证配置里按约定是共享密钥的值都在清单里（漏登记即启动失败）。
	keys := bc.SharedKeys()
	if err := keycheck.Audit(&bc, keys); err != nil {
		panic(err)
	}
	if err := keycheck.Startup(context.Background(), logger, bc.GetData().GetDatabase().GetSource(), true, keys...); err != nil {
		panic(err)
	}

	// AI 数据面配了地址却没接事件总线：故障不会自动起诊断、数据面的自监控通知到不了。这不是配置错误（助手对话与
	// 人工召唤照常），但大概率是漏配，用 ERROR 级别提醒。
	if bc.GetAi().GetAddr() != "" && bc.GetBus().GetUrl() == "" {
		logger.Error("ai.addr is configured but bus.url is empty: incident-driven agent tasks and AI runner alerts need the event bus (set REBORN_BUS_URL)")
	}
	app, cleanup, err := wireApp(bc.Server, bc.Data, bc.Security, bc.Notify, bc.Ai, bc.Monitor, bc.K8S, bc.Knowledge, bc.Oncall, bc.Bus, bc.Outbound, bc.Cicd, bc.Telemetry, bc.Cost, bc.Cmdb, bc.Provision, biz.AppVersion(buildinfo.Version(Version)), logger)
	if err != nil {
		panic(err)
	}
	defer cleanup()

	// 实例登记：系统状态页据此得知 core 有几个实例在跑、各是什么版本、有没有实例承担 worker 角色
	//（旁路，失败只记日志）。角色解析出错在上面的装配里已经中止启动，这里取不到时只是不展示角色。
	roles, _, _ := kitroles.Resolve(bc.GetServer().GetRoles(), server.RoleAPI, server.RoleWorker)
	defer heartbeat.Start(logger, bc.GetData().GetDatabase().GetSource(), heartbeat.Info{
		Service: heartbeat.ServiceCore, Version: buildinfo.Version(Version), Roles: roles.List(server.RoleAPI, server.RoleWorker),
	})()

	// start and wait for stop signal
	if err := app.Run(); err != nil {
		panic(err)
	}
}
