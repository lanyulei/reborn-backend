//go:build wireinject
// +build wireinject

// The build tag makes sure the stub is not built in the final build.

package main

import (
	"log/slog"

	bizagent "github.com/lanyulei/reborn/backend/core/internal/biz/agent"
	bizaiplane "github.com/lanyulei/reborn/backend/core/internal/biz/aiplane"
	bizassistant "github.com/lanyulei/reborn/backend/core/internal/biz/assistant"
	bizcicd "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	bizjob "github.com/lanyulei/reborn/backend/core/internal/biz/job"
	bizmonitor "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	bizprovision "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	pkgaiplane "github.com/lanyulei/reborn/backend/core/internal/pkg/aiplane"
	pkgcicdplane "github.com/lanyulei/reborn/backend/core/internal/pkg/cicdplane"
	pkgprovisionplane "github.com/lanyulei/reborn/backend/core/internal/pkg/provisionplane"
	pkgtelemetryplane "github.com/lanyulei/reborn/backend/core/internal/pkg/telemetryplane"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
	"github.com/lanyulei/reborn/backend/kit/netguard"

	"github.com/lanyulei/reborn/backend/core/internal/biz"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	biztelemetry "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/core/internal/data"
	dataagent "github.com/lanyulei/reborn/backend/core/internal/data/agent"
	dataassistant "github.com/lanyulei/reborn/backend/core/internal/data/assistant"
	dataaudit "github.com/lanyulei/reborn/backend/core/internal/data/audit"
	"github.com/lanyulei/reborn/backend/core/internal/data/backlogs"
	datacicd "github.com/lanyulei/reborn/backend/core/internal/data/cicd"
	datacmdb "github.com/lanyulei/reborn/backend/core/internal/data/cmdb"
	datacost "github.com/lanyulei/reborn/backend/core/internal/data/cost"
	datafile "github.com/lanyulei/reborn/backend/core/internal/data/file"
	dataincident "github.com/lanyulei/reborn/backend/core/internal/data/incident"
	datajob "github.com/lanyulei/reborn/backend/core/internal/data/job"
	datak8s "github.com/lanyulei/reborn/backend/core/internal/data/k8s"
	dataknowledge "github.com/lanyulei/reborn/backend/core/internal/data/knowledge"
	datamonitor "github.com/lanyulei/reborn/backend/core/internal/data/monitor"
	datanotify "github.com/lanyulei/reborn/backend/core/internal/data/notify"
	dataoncall "github.com/lanyulei/reborn/backend/core/internal/data/oncall"
	dataplugin "github.com/lanyulei/reborn/backend/core/internal/data/plugin"
	dataprovision "github.com/lanyulei/reborn/backend/core/internal/data/provision"
	"github.com/lanyulei/reborn/backend/core/internal/data/statusfacts"
	datasystem "github.com/lanyulei/reborn/backend/core/internal/data/system"
	datatelemetry "github.com/lanyulei/reborn/backend/core/internal/data/telemetry"
	dataticket "github.com/lanyulei/reborn/backend/core/internal/data/ticket"
	dataworkflow "github.com/lanyulei/reborn/backend/core/internal/data/workflow"
	"github.com/lanyulei/reborn/backend/core/internal/server"
	"github.com/lanyulei/reborn/backend/core/internal/service"
	serviceoncall "github.com/lanyulei/reborn/backend/core/internal/service/oncall"
	servicesystem "github.com/lanyulei/reborn/backend/core/internal/service/system"
	serviceworkflow "github.com/lanyulei/reborn/backend/core/internal/service/workflow"
	"github.com/lanyulei/reborn/backend/core/internal/worker"

	"github.com/go-kratos/kratos/v3"
	"github.com/google/wire"
)

// wireApp init kratos application.
// data 层因共享 Data 类型不能在顶层聚合各域（避免 import 环），
// 各域 data ProviderSet 在此显式列出；biz/service 顶层已聚合。
// service 层消费的 biz 窄接口（AdminResolver ← UserUsecase）在组合根绑定，避免 biz 反向依赖 service。
// server 消费的 data 层能力（存活探测 Pinger、表增长观测 TableStats、循环积压 BacklogStats）同在此绑定：两层互不 import。
func wireApp(*conf.Server, *conf.Data, *conf.Security, *conf.Notify, *conf.AI, *conf.Monitor, *conf.K8S, *conf.Knowledge, *conf.Oncall, *kitconf.Bus, *kitconf.Outbound, *conf.Cicd, *conf.Telemetry, *conf.Cost, *conf.Cmdb, *conf.Provision, biz.AppVersion, *slog.Logger) (*kratos.App, func(), error) {
	panic(wire.Build(server.ProviderSet, data.ProviderSet, datasystem.ProviderSet, datanotify.ProviderSet, pkgaiplane.ProviderSet, pkgcicdplane.ProviderSet, pkgtelemetryplane.ProviderSet, pkgprovisionplane.ProviderSet, datacmdb.ProviderSet, dataoncall.ProviderSet, datafile.ProviderSet, dataworkflow.ProviderSet, dataticket.ProviderSet, datamonitor.ProviderSet, datajob.ProviderSet, datak8s.ProviderSet, dataknowledge.ProviderSet, dataincident.ProviderSet, dataplugin.ProviderSet, dataagent.ProviderSet, dataassistant.ProviderSet, datacicd.ProviderSet, datatelemetry.ProviderSet, dataaudit.ProviderSet, datacost.ProviderSet, dataprovision.ProviderSet, biz.ProviderSet, service.ProviderSet, worker.ProviderSet,
		wire.Bind(new(servicesystem.AdminResolver), new(*bizsystem.UserUsecase)),
		wire.Bind(new(serviceoncall.AdminResolver), new(*bizsystem.UserUsecase)),
		wire.Bind(new(serviceworkflow.PermissionChecker), new(*bizsystem.AuthzUsecase)),
		// 技能声明的建议工具按助手工具目录校验（目录由 service/aiplane 启动期生成）。
		// MCP 工具发现经 AI 数据面客户端（数据面连服务，凭据不经 core 传递）。
		wire.Bind(new(bizagent.McpDiscoverer), new(*pkgaiplane.Client)),
		wire.Bind(new(bizagent.SkillCompleter), new(*bizaiplane.Completer)),
		// 运行承载的会话（归属、随运行清理回收）由会话运行时（assistant 域）的仓储接口直接满足：agent 不查 assistant_* 表。
		wire.Bind(new(bizagent.Conversations), new(bizassistant.ConversationRepo)),
		data.NewHealthProbe, wire.Bind(new(server.Pinger), new(*data.HealthProbe)),
		// 系统状态页：基础设施探活与 /healthz 同一个对象；布尔事实由各域自报、internal/data/statusfacts 汇总。
		wire.Bind(new(bizsystem.InfraProbe), new(*data.HealthProbe)),
		statusfacts.ProviderSet, wire.Bind(new(bizsystem.StatusFactReader), new(*data.StatusFactsRepo)),
		// 事件总线：连接（未配置为 nil）、core 发件箱的 relay 存储、消费门闩与清理、各域消费者。
		data.NewBus, data.NewBusEnabled, data.NewCoreOutbox, data.NewCmdbOutbox, wire.Bind(new(worker.CmdbRelayStore), new(*data.CmdbOutbox)),
		wire.Bind(new(bizmonitor.EventGate), new(*data.Data)), wire.Bind(new(bizjob.EventGate), new(*data.Data)), wire.Bind(new(bizcicd.EventGate), new(*data.Data)), wire.Bind(new(bizprovision.EventGate), new(*data.Data)),
		wire.Bind(new(server.DelegationScope), new(*bizaiplane.Catalog)),
		wire.Bind(new(worker.ConsumedPruner), new(*data.Data)),
		bizmonitor.NewEngineEventConsumer, bizjob.NewFinishedConsumer,
		wire.Struct(new(worker.MonitorBus), "*"), wire.Struct(new(worker.JobBus), "*"), wire.Struct(new(worker.CicdBus), "*"), wire.Struct(new(worker.CicdInsight), "*"), wire.Struct(new(worker.CicdAutoRollback), "*"), worker.NewBusLoops,
		// 持续交付：日志归档用 file 域的缺省对象存储驱动。
		newCicdArchiveDriver,
		data.NewTableStatsRepo, wire.Bind(new(server.TableStats), new(*data.TableStatsRepo)),
		// 循环积压：各域的队列自报在 internal/data/backlogs 汇总后交给 data 根包拼查询。
		backlogs.ProviderSet, wire.Bind(new(server.BacklogStats), new(*data.BacklogStatsRepo)),
		// 日志链路查询审计的写入计数（指标 core_telemetry_audit_records_total）。
		wire.Bind(new(server.TelemetryAuditStats), new(*biztelemetry.AuditUsecase)),
		// 出站地址策略（配置 outbound → kit/netguard.Policy），data 层的出站客户端与 biz 层的字面量校验共用。
		netguard.Provide,
		newApp))
}
