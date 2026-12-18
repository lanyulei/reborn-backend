// Package biz 承载业务核心：领域模型、仓储接口（依赖倒置）与用例。
// 本包禁止 import 传输层（transport/http、transport/grpc）与任何存储驱动。
//
// 分域结构：core 为单服务多域（模块化单体），各业务域在 internal/biz/<domain>/
// 子包实现（子包包名保持 biz，引用前缀不变）；本包只保留跨域聚合的
// ProviderSet，不放任何业务代码。新增域（如 workflow）时：建子包、
// 子包内定义自己的 ProviderSet，并在下方聚合处追加一行。
package biz

import (
	"context"
	"time"

	"github.com/google/wire"

	bizagent "github.com/lanyulei/reborn/backend/core/internal/biz/agent"
	bizaiplane "github.com/lanyulei/reborn/backend/core/internal/biz/aiplane"
	bizaudit "github.com/lanyulei/reborn/backend/core/internal/biz/audit"
	bizcicd "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	bizcmdb "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	bizcost "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	bizfile "github.com/lanyulei/reborn/backend/core/internal/biz/file"
	bizincident "github.com/lanyulei/reborn/backend/core/internal/biz/incident"
	bizjob "github.com/lanyulei/reborn/backend/core/internal/biz/job"
	bizk8s "github.com/lanyulei/reborn/backend/core/internal/biz/k8s"
	bizknowledge "github.com/lanyulei/reborn/backend/core/internal/biz/knowledge"
	bizmonitor "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	bizoncall "github.com/lanyulei/reborn/backend/core/internal/biz/oncall"
	bizplugin "github.com/lanyulei/reborn/backend/core/internal/biz/plugin"
	bizprovision "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	biztelemetry "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
	bizticket "github.com/lanyulei/reborn/backend/core/internal/biz/ticket"
	bizworkflow "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/jobcontract"
	"github.com/lanyulei/reborn/backend/kit/pluginhost/contract"
)

// ProviderSet 聚合各业务域的 biz providers；跨域窄接口在聚合处绑定
// （组合根性质：notify 不横向 import system，绑定只出现在此）。
var ProviderSet = wire.NewSet(
	bizsystem.ProviderSet,
	biznotify.ProviderSet,
	bizcmdb.ProviderSet,
	bizoncall.ProviderSet,
	bizfile.ProviderSet,
	NewFileAccessCheckers,
	// 插件登记：各分组的引用检查器由持有引用的业务域实现（单向依赖 plugin ← 各域）。
	bizplugin.ProviderSet,
	NewPluginUsageCheckers,
	// 审计中心的统一变更记录：模块清单在 audit_modules.go 汇总（单向依赖 audit ← 各域的模块声明）。
	bizaudit.ProviderSet,
	NewAuditModules,
	// 系统状态页：AI / 日志链路数据面探测与配置开关（system_adapters_aiplane.go / system_adapters_telemetry.go）。
	NewAIPlaneProbe,
	NewTelemetryPlaneProbe,
	NewStatusSettings,
	NewCmdbPluginCatalog,
	NewNotifyPluginCatalog,
	// 提供域的端口（每个提供域一份，消费域的窄接口由它或它的一行转发满足；见 ports_*.go）。
	NewCIPort,
	NewCmdbUnregisteredSource,
	OncallPortSet,
	TicketPortSet,
	wire.Struct(new(WorkflowPort), "*"),
	// system 端口：各域的接口权限判定与角色目录（ports_system.go）；用户的启用角色 / 账号状态 / 超管判定由
	// AuthzUsecase 直接满足——四个域各自声明的 RoleSource 是同一个实现，绑定只在这一组。
	SystemPortSet,
	wire.Bind(new(bizcmdb.RoleSource), new(*bizsystem.AuthzUsecase)),
	wire.Bind(new(bizmonitor.RoleSource), new(*bizsystem.AuthzUsecase)),
	wire.Bind(new(bizk8s.RoleSource), new(*bizsystem.AuthzUsecase)),
	wire.Bind(new(bizknowledge.RoleSource), new(*bizsystem.AuthzUsecase)),
	wire.Bind(new(bizk8s.Accounts), new(*bizsystem.AuthzUsecase)),
	wire.Bind(new(bizincident.Admins), new(*bizsystem.AuthzUsecase)),
	bizworkflow.ProviderSet,
	NewWorkflowListeners,
	NewWorkflowViewers,
	NewWorkflowDefinitionReferrers,
	// 流程引擎解析处理人 / 用户信息：由 system 域的组织目录实现（单向依赖 workflow → system）。
	wire.Bind(new(bizworkflow.Directory), new(*bizsystem.DirectoryUsecase)),
	// 「系统管理员」审批人规则：流程引擎定义的 Admins 由 system 域实现（单向依赖 workflow → system）。
	wire.Bind(new(bizworkflow.Admins), new(*bizsystem.AdminDirectory)),
	// 值班人规则：流程引擎定义的 Duty 由值班域实现（单向依赖 workflow → oncall 的只读查询）。
	wire.Bind(new(bizworkflow.Duty), new(*bizoncall.DutyUsecase)),
	NewWorkflowUsers,
	// 工单域：流程 / 附件 / 组织目录 / 管理视图判定由其他域实现（单向依赖 ticket → workflow / file / system）。
	bizticket.ProviderSet,
	wire.Bind(new(bizticket.Workflow), new(*bizworkflow.RuntimeUsecase)),
	wire.Bind(new(bizticket.WorkflowCatalog), new(*bizworkflow.DefinitionUsecase)),
	wire.Bind(new(bizticket.Attachments), new(*bizfile.Usecase)),
	// 系统 logo / 用户头像：内容经 file 域落在对象存储驱动里（单向依赖 system → file）。
	wire.Bind(new(bizsystem.SingletonFiles), new(*bizfile.Usecase)),
	wire.Bind(new(bizticket.Directory), new(*bizsystem.DirectoryUsecase)),
	// 工单流程通过后的自动动作：这里登记各种处理器（内置的「绑定角色」由 system 域的用户用例追加绑定，
	// 幂等，单向依赖 ticket → system）。别的域要让工单通过后替它做事，在 NewTicketActionHandlers 里加一项。
	NewTicketActionHandlers,
	NewTicketDeadlines,
	NewTicketResources,
	// 工单表单的平台数据字段：候选项与校验由 cmdb / system / k8s / oncall 的只读查询实现（见 ticket_refs.go）。
	wire.Struct(new(TicketRefDeps), "*"), NewTicketRefSources,
	wire.Bind(new(bizticket.WorkflowForms), new(*bizworkflow.RuntimeUsecase)),
	// AI 网关域：助手的用户接口在 core 鉴权授权后转给 AI 数据面；委托令牌由 system 的签发器签，
	// 可用工具按 system 的有效授权算；账号 / 页内上下文经窄接口适配（见 aiplane_adapters.go）。
	bizaiplane.ProviderSet,
	AIPlaneProviderSet,
	wire.Bind(new(bizaiplane.Delegator), new(*bizsystem.TokenSigner)),
	wire.Bind(new(bizaiplane.Authz), new(*bizsystem.AuthzUsecase)),
	// 智能体域（技能管理）：修改人显示名由 system 的组织目录提供（单向依赖 agent → system）；建议工具按 AI 网关域的
	// 工具目录校验，目录由 service/aiplane 启动期生成，绑定在 cmd/server/wire.go。
	bizagent.ProviderSet,
	AgentProviderSet,
	wire.Bind(new(bizagent.Directory), new(*bizsystem.DirectoryUsecase)),
	wire.Bind(new(bizagent.RoleSource), new(*bizsystem.AuthzUsecase)),
	wire.Bind(new(bizagent.Authz), new(*bizsystem.AuthzUsecase)),
	wire.Bind(new(bizagent.Delegator), new(*bizsystem.TokenSigner)),
	// 自主运行：AI 网关的运行规格由智能体域提供；故障开启经监听触发智能体（单向依赖 incident → agent 的窄接口）。
	wire.Bind(new(bizaiplane.RunSpecSource), new(*bizagent.RunUsecase)),
	// AI 网关下发对话可用的 MCP 服务：由智能体域按启用状态与角色范围解析（单向依赖 aiplane → agent 的只读查询）。
	wire.Bind(new(bizaiplane.MCPScope), new(*bizagent.McpUsecase)),
	// CMDB 数据范围：角色目录由 RoleUsecase 提供（启用角色见 NewRoleSources）。
	wire.Bind(new(bizcmdb.RoleDirectory), new(*bizsystem.RoleUsecase)),
	// 订阅代管校验：notify 定义的 AdminResolver 由 system 用户用例实现。
	wire.Bind(new(biznotify.SubscriptionAdminResolver), new(*bizsystem.UserUsecase)),
	// notify 控制面按 biz 隔离：角色 biz_scope 并集由 system 域 AuthzUsecase 解析。
	wire.Bind(new(biznotify.BizScopeResolver), new(*bizsystem.AuthzUsecase)),
	// 业务事件同事务直插（设计 §11）：system 消费 notify 的
	// NotificationWriter——实现固定为 NotificationUsecase（校验/补全收敛
	// 在 notify，system 仅提供业务语义字段；单向依赖 system → notify）。
	wire.Bind(new(biznotify.NotificationWriter), new(*biznotify.NotificationUsecase)),
	// 监控告警域：组织目录由 system 域提供，当前值班人由 oncall 域提供，通知事件经 notify 的 NotificationWriter
	// 写入（单向依赖 monitor → system / oncall / notify；角色、权限、值班表名称见各端口）。
	bizmonitor.ProviderSet,
	wire.Bind(new(bizmonitor.Directory), new(*bizsystem.DirectoryUsecase)),
	wire.Bind(new(bizmonitor.Duty), new(*bizoncall.DutyUsecase)),
	NewMonitorTargets,
	// 电话按键认领与通知撤回：监控域经 notify 的回执用例领取「按键认领」、撤回还没发出的短信与电话。
	wire.Bind(new(bizmonitor.NotifyReceipts), new(*biznotify.ReceiptUsecase)),
	// 监控告警域第二、三期：工单 / 流程 / CMDB / 值班 / 助手 / 通知路由的窄接口适配器（monitor_p2.go、monitor_route.go）。
	MonitorP2ProviderSet,
	NewMonitorRouteProbe,
	// 作业中心域：用户显示名由 system 域提供，目标主机经适配器按 CMDB 数据范围解析
	// （单向依赖 job → system / cmdb；适配器见 job_hosts.go）。
	bizjob.ProviderSet,
	wire.Bind(new(bizjob.Directory), new(*bizsystem.DirectoryUsecase)),
	NewJobHostSource,
	// 作业中心二期 / 三期：审批与信号经流程引擎，结束通知经通知域，待分发的文件经文件域，
	// 告警自愈读监控域的告警事件（适配器见 job_integrations.go；单向依赖 job → 各域）。
	NewJobApprovals, NewJobSignals, NewJobNotifier, NewJobSiteURL, NewJobFiles, NewJobAlertFeed, NewJobAlertRules,
	// 容器平台域：用户显示名由 system 域提供，通知事件经 notify 的 NotificationWriter 写入
	// （单向依赖 k8s → system / notify；启用角色与账号状态见 NewRoleSources）。
	bizk8s.ProviderSet,
	wire.Bind(new(bizk8s.Directory), new(*bizsystem.DirectoryUsecase)),
	// 可观测：指标面板经 monitor 域的数据源查询，节点与主机的关联经 cmdb 域按其数据范围查找
	// （单向依赖 k8s → monitor / cmdb；适配器见 k8s_insight.go）。
	NewK8sMetricsSource,
	NewK8sHostFinder,
	// 变更审批：审批就是一张工单（ticket / workflow 域），自助授权角色由 system 域提供
	// （单向依赖 k8s → ticket / workflow / system；适配器见 k8s_change.go，工单评论与查看权限由工单端口直接满足）。
	NewK8sChangeTickets, NewK8sSelfRoles, NewK8sChangeSiteURL,
	// 知识库域：组织目录由 system 域提供，附件经 file 域，AI 摘要复用监控域的摘要适配器，
	// 通知事件经 notify 的 NotificationWriter 写入；助手的页内上下文由知识库的文档用例提供（经 AI 网关域的窄接口）
	// （单向依赖 knowledge → system / file / notify；启用角色与角色目录见 system 端口）。
	bizknowledge.ProviderSet,
	wire.Bind(new(bizknowledge.Directory), new(*bizsystem.DirectoryUsecase)),
	wire.Bind(new(bizknowledge.Files), new(*bizfile.Usecase)),
	NewKnowledgeSummarizer,
	// 故障管理域：组织目录 / 管理员 / 接口权限由 system 域提供，值班与值班表由 oncall 域提供，告警与匹配器复用
	// 监控域，资源与拓扑经 cmdb 域，变更来源来自 job / workflow / k8s，工单 / 流程 / 作业以代理执行人身份经各域
	// 用例（其权限与风险门禁照常生效），AI 摘要复用监控域的摘要适配器（适配器见 incident_adapters.go；
	// 单向依赖 incident → 各域）。
	bizincident.ProviderSet,
	IncidentProviderSet,
	wire.Bind(new(bizincident.DeptLeaders), new(*bizsystem.DirectoryUsecase)),
	// 持续交付域：接口权限 / 账号 / 专属角色由 system 域提供，部署经 k8s 域的用例（真人身份），发布审批就是一张工单
	// （ticket / workflow 域），通知经 notify 的 NotificationWriter；故障域经只读端口读发布记录
	// （适配器见 cicd_adapters.go；单向依赖 cicd → 各域）。
	bizcicd.ProviderSet,
	CicdProviderSet,
	wire.Bind(new(bizcicd.Directory), new(*bizsystem.DirectoryUsecase)),
	wire.Bind(new(bizcicd.RoleSource), new(*bizsystem.AuthzUsecase)),
	// 日志链路域：角色与是否管理员、显示名、按钮权限由 system 域提供，用户可见的集群与命名空间由 k8s 域提供
	// （适配器见 telemetry_adapters.go；单向依赖 telemetry → system / k8s）。
	biztelemetry.ProviderSet,
	TelemetryProviderSet,
	wire.Bind(new(biztelemetry.RoleSource), new(*bizsystem.AuthzUsecase)),
	// 成本管理域：账单拉取与归一化、分摊、报表、预算。部门树与「查看全部成本」来自 system，资源关联来自 cmdb
	// （适配器见 cost_adapters_*.go；单向依赖 cost → system / cmdb）。
	bizcost.ProviderSet,
	CostProviderSet,
	// 资源编排域：不依赖其它业务域的用例（用户、部门只存 ID），只有资源栈的归属走交付项目的数据范围
	// （适配器见 provision_adapters_cicd.go；删除交付项目前的占用检查见 cicd_adapters_provision.go），
	// 通知经 notify 的 NotificationWriter（provision_adapters_notify.go）。执行引擎在 backend/provision，两边只共享表。
	bizprovision.ProviderSet,
	NewProvisionConfig,
	NewProvisionProjectScope,
	NewProvisionProjectDirectory,
	NewProvisionNotifier,
	NewProvisionApprovers,
	// 接口权限判定与用户的启用角色来自 system（provision_adapters_system.go；AuthzUsecase 直接满足 UserRoleSource）。
	NewProvisionGates,
	wire.Bind(new(bizprovision.UserRoleSource), new(*bizsystem.AuthzUsecase)),
	NewProvisionInventory, NewProvisionManagedInventory, NewProvisionInventoryIndex,
	NewCmdbManagedLookup,
	NewProvisionSiteURL,
	NewCicdProjectUsage,
	NewCmdbEnvPolicy,
	NewCmdbRetireNotifier,
	NewCmdbContainerPlatform,
)

// NewFileAccessCheckers 装配附件访问检查器（业务类型 → 检查器）：持有附件的业务域
// 在此登记自己的检查器；未登记的业务类型其附件一律不可读（deny-by-default）。
func NewFileAccessCheckers(tickets *bizticket.FileAccess, knowledge *bizknowledge.FileAccess, incidents *bizincident.FileAccess) bizfile.AccessCheckers {
	return bizfile.AccessCheckers{bizticket.BusinessType: tickets, bizknowledge.BusinessType: knowledge, bizincident.BusinessType: incidents}
}

// NewPluginUsageCheckers 装配插件引用检查器（每个分组一个）：引用插件名的业务域在此登记自己的
// 实现——报告哪些插件名仍被业务数据引用、哪些名字被内置实现占用。未登记的分组不做这两项检查。
func NewPluginUsageCheckers(cmdbProviders bizcmdb.ProviderUsageRepo, notifyChannels biznotify.PluginUsageRepo) []bizplugin.UsageChecker {
	return []bizplugin.UsageChecker{
		cmdbPluginUsage{providers: cmdbProviders},
		notifyPluginUsage{channels: notifyChannels},
	}
}

// notifyPluginUsage notify 分组的引用检查器：插件渠道的配置里记着插件名。
type notifyPluginUsage struct {
	channels biznotify.PluginUsageRepo
}

// Group implements bizplugin.UsageChecker.
func (notifyPluginUsage) Group() string { return contract.GroupNotify }

// Reserved implements bizplugin.UsageChecker：插件不能与渠道类型字面量重名（内置渠道类型与 plugin 本身）。
func (notifyPluginUsage) Reserved(name string) bool { return biznotify.ReservedPluginName(name) }

// InUse implements bizplugin.UsageChecker：仍被未删除渠道引用的插件名。
func (u notifyPluginUsage) InUse(ctx context.Context, names []string) ([]string, error) {
	return u.channels.PluginsInUse(ctx, names)
}

// notifyPluginCatalog 以插件登记域实现 biznotify.PluginCatalog（单向依赖 notify → plugin 的只读查询）。
type notifyPluginCatalog struct {
	bundles *bizplugin.BundleUsecase
}

// NewNotifyPluginCatalog 渠道校验「是不是已登记的渠道插件」、列出可用的渠道插件时用。
func NewNotifyPluginCatalog(bundles *bizplugin.BundleUsecase) biznotify.PluginCatalog {
	return notifyPluginCatalog{bundles: bundles}
}

// ChannelPluginRegistered implements biznotify.PluginCatalog.
func (c notifyPluginCatalog) ChannelPluginRegistered(ctx context.Context, name string) (bool, error) {
	item, err := c.bundles.FindItem(ctx, contract.GroupNotify, name)
	return item != nil, err
}

// ChannelPlugins implements biznotify.PluginCatalog：notify 分组下已登记的全部插件（按插件名升序）。
func (c notifyPluginCatalog) ChannelPlugins(ctx context.Context) ([]biznotify.ChannelPlugin, error) {
	items, err := c.bundles.ListItems(ctx, contract.GroupNotify)
	if err != nil {
		return nil, err
	}
	out := make([]biznotify.ChannelPlugin, 0, len(items))
	for _, item := range items {
		out = append(out, biznotify.ChannelPlugin{Name: item.Name, Title: item.Title, Enabled: item.BundleEnabled})
	}
	return out, nil
}

// cmdbPluginUsage cmdb 分组的引用检查器：采集源的 provider 就是插件名。
type cmdbPluginUsage struct {
	providers bizcmdb.ProviderUsageRepo
}

// Group implements bizplugin.UsageChecker.
func (cmdbPluginUsage) Group() string { return contract.GroupCMDB }

// Reserved implements bizplugin.UsageChecker：插件不能与内置提供方重名（数据面永远优先走内置采集器）。
func (cmdbPluginUsage) Reserved(name string) bool { return cmdbcontract.IsBuiltinProvider(name) }

// InUse implements bizplugin.UsageChecker：仍被未删除采集源引用的插件名。
func (u cmdbPluginUsage) InUse(ctx context.Context, names []string) ([]string, error) {
	return u.providers.ProvidersInUse(ctx, names)
}

// cmdbPluginCatalog 以插件登记域实现 bizcmdb.PluginCatalog（单向依赖 cmdb → plugin 的只读查询）。
type cmdbPluginCatalog struct {
	bundles *bizplugin.BundleUsecase
}

// NewCmdbPluginCatalog 采集源校验「提供方是不是已登记的采集器插件」、列出可用的提供方时用。
func NewCmdbPluginCatalog(bundles *bizplugin.BundleUsecase) bizcmdb.PluginCatalog {
	return cmdbPluginCatalog{bundles: bundles}
}

// CollectorRegistered implements bizcmdb.PluginCatalog.
func (c cmdbPluginCatalog) CollectorRegistered(ctx context.Context, name string) (bool, error) {
	item, err := c.bundles.FindItem(ctx, contract.GroupCMDB, name)
	return item != nil, err
}

// Collectors implements bizcmdb.PluginCatalog：cmdb 分组下已登记的全部插件（按插件名升序）。
func (c cmdbPluginCatalog) Collectors(ctx context.Context) ([]bizcmdb.CollectorPlugin, error) {
	items, err := c.bundles.ListItems(ctx, contract.GroupCMDB)
	if err != nil {
		return nil, err
	}
	out := make([]bizcmdb.CollectorPlugin, 0, len(items))
	for _, item := range items {
		out = append(out, bizcmdb.CollectorPlugin{Name: item.Name, Title: item.Title, Models: item.Meta.Models, Enabled: item.BundleEnabled})
	}
	return out, nil
}

// NewWorkflowListeners 装配流程事件监听器（业务类型 → 监听器）：基于流程引擎的业务域
// 在此登记，实例结束时在引擎的同一事务内收到回调。
func NewWorkflowListeners(tickets *bizticket.StatusSyncer, jobs *bizjob.ApprovalSyncer, k8sChanges *bizk8s.ChangeSyncer, releases *bizcicd.ReleaseSyncer, trains *bizcicd.TrainSyncer) bizworkflow.Listeners {
	return bizworkflow.Listeners{
		// 工单流程结束时除了同步工单状态，再把审批结果落到容器平台的变更单与持续交付的发布 / 发布单上（见 k8s_change.go）。
		bizticket.BusinessType: ticketWithK8sChange{StatusSyncer: tickets, changes: k8sChanges, releases: releases, trains: trains},
		// 作业审批：流程结束时把结果落到执行上（通过 → 排队，否则 → 审批未通过）。
		jobcontract.ApprovalBusinessType: jobApprovalListener{syncer: jobs},
	}
}

// NewWorkflowViewers 装配流程实例的业务侧查看权限（业务类型 → 判定）。作业审批：能看全部执行记录的人——与执行
// 详情同一口径（只有「执行」按钮权限的人只能看自己提交的执行，他是那些流程的发起人，本就是参与者）。
func NewWorkflowViewers(tickets *bizticket.Access, jobs bizjob.RunPermission) bizworkflow.Viewers {
	return bizworkflow.Viewers{
		bizticket.BusinessType:           tickets,
		jobcontract.ApprovalBusinessType: permissionViewer(jobs.CanViewAll),
	}
}

// NewWorkflowDefinitionReferrers 装配「谁还在引用某个流程定义」的业务域：流程被停用 / 删除
// 之前引擎逐个询问，仍被引用即拒绝。基于流程引擎的业务域在此登记自己的实现——须是不依赖
// 流程用例的类型（如只读仓储），否则与 DefinitionUsecase 互相依赖成环。
func NewWorkflowDefinitionReferrers(tickets bizticket.WorkflowReferences) bizworkflow.DefinitionReferrers {
	return bizworkflow.DefinitionReferrers{tickets}
}

// ticketDeadlines 把流程引擎的工作日历适配为工单的时限推算（SLA 与流程时限用同一份日历）。
type ticketDeadlines struct {
	calendar *bizworkflow.CalendarUsecase
}

// NewTicketDeadlines 构造工单域的时限推算器。
func NewTicketDeadlines(calendar *bizworkflow.CalendarUsecase) bizticket.Deadlines {
	return ticketDeadlines{calendar: calendar}
}

// Due implements bizticket.Deadlines.
func (d ticketDeadlines) Due(ctx context.Context, from time.Time, dur bizticket.Duration) (time.Time, error) {
	return d.calendar.Due(ctx, from, bizworkflow.Duration{Value: int(dur.Value), Unit: dur.Unit, WorkTime: dur.WorkTime})
}

// ticketResources 把 cmdb 端口适配为工单的资源解析：只返回用户有权查看的资源（持有资源列表接口权限，
// 且资源在他的数据范围内）。
type ticketResources struct {
	port *CIPort
}

// NewTicketResources 构造工单域的资源解析器。
func NewTicketResources(port *CIPort) bizticket.Resources { return ticketResources{port: port} }

// Resolve implements bizticket.Resources.
func (r ticketResources) Resolve(ctx context.Context, userID string, ids []string) ([]bizticket.Resource, error) {
	scope, ok, err := r.port.ListScope(ctx, userID)
	if err != nil || !ok {
		return nil, err
	}
	cis, err := r.port.Visible(ctx, scope, ids)
	if err != nil {
		return nil, err
	}
	out := make([]bizticket.Resource, 0, len(cis))
	for _, ci := range cis {
		out = append(out, bizticket.Resource{ID: ci.ID, Name: ci.Name, ModelName: ci.ModelName})
	}
	return out, nil
}

// workflowUsers 把 system 域的组织目录适配为流程引擎的用户目录（两域各自的展示
// 模型不互相引用，转换只出现在组合根）。
type workflowUsers struct {
	dir *bizsystem.DirectoryUsecase
}

// NewWorkflowUsers 构造流程引擎的用户目录适配器。
func NewWorkflowUsers(dir *bizsystem.DirectoryUsecase) bizworkflow.Users {
	return workflowUsers{dir: dir}
}

// UserNames implements bizworkflow.Users.
func (w workflowUsers) UserNames(ctx context.Context, ids []string) (map[string]string, error) {
	return w.dir.UserNames(ctx, ids)
}

// Candidates implements bizworkflow.Users.
func (w workflowUsers) Candidates(ctx context.Context, keyword string, limit int64) ([]bizworkflow.UserInfo, error) {
	users, err := w.dir.CandidateUsers(ctx, keyword, limit)
	if err != nil {
		return nil, err
	}
	out := make([]bizworkflow.UserInfo, 0, len(users))
	for _, u := range users {
		out = append(out, bizworkflow.UserInfo{ID: u.ID, Username: u.Username, Nickname: u.Nickname})
	}
	return out, nil
}

// PrimaryDept implements bizworkflow.Users.
func (w workflowUsers) PrimaryDept(ctx context.Context, userID string) (string, []string, error) {
	return w.dir.PrimaryDept(ctx, userID)
}

// monitorTargets 监控域通知对象选择器的候选项来源：值班表来自 oncall 域，部门与用户来自 system 域
// （单向依赖 monitor → oncall / system 的只读查询）。
type monitorTargets struct {
	oncall *OncallPort
	depts  *bizsystem.DeptUsecase
	dir    *bizsystem.DirectoryUsecase
}

// NewMonitorTargets 构造监控域的通知对象候选项适配器。
func NewMonitorTargets(oncall *OncallPort, depts *bizsystem.DeptUsecase, dir *bizsystem.DirectoryUsecase) bizmonitor.TargetSource {
	return monitorTargets{oncall: oncall, depts: depts, dir: dir}
}

// Schedules implements bizmonitor.TargetSource：启用的值班表（oncall 的列表已按值班组、名称排序）。
func (m monitorTargets) Schedules(ctx context.Context) ([]bizmonitor.TargetSchedule, error) {
	all, err := m.oncall.EnabledSchedules(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]bizmonitor.TargetSchedule, 0, len(all))
	for _, s := range all {
		out = append(out, bizmonitor.TargetSchedule{ID: s.ID, Name: s.Name, GroupName: s.GroupName})
	}
	return out, nil
}

// Depts implements bizmonitor.TargetSource：全部部门（system 的列表已按层级排序，上级在前）。
func (m monitorTargets) Depts(ctx context.Context) ([]bizmonitor.TargetDept, error) {
	all, err := m.depts.List(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]bizmonitor.TargetDept, 0, len(all))
	for _, d := range all {
		out = append(out, bizmonitor.TargetDept{ID: d.ID, Name: d.Name, ParentID: d.ParentID})
	}
	return out, nil
}

// Users implements bizmonitor.TargetSource：可用用户的最小披露视图。
func (m monitorTargets) Users(ctx context.Context, keyword string, limit int64) ([]bizmonitor.TargetUser, error) {
	users, err := m.dir.CandidateUsers(ctx, keyword, limit)
	if err != nil {
		return nil, err
	}
	out := make([]bizmonitor.TargetUser, 0, len(users))
	for _, u := range users {
		out = append(out, bizmonitor.TargetUser{ID: u.ID, Username: u.Username, Nickname: u.Nickname})
	}
	return out, nil
}

// NewTicketActionHandlers 装配工单「流程通过后的自动动作」的处理器（动作类型 → 实现）。
func NewTicketActionHandlers(users *bizsystem.UserUsecase, refs bizticket.RefSources, dir *bizsystem.DirectoryUsecase, cis *bizcmdb.CIUsecase) bizticket.ActionHandlers {
	return bizticket.ActionHandlers{
		bizticket.ActionBindRole:       bizticket.NewBindRoleHandler(users, refs, dir),
		bizticket.ActionCmdbTransition: bizticket.NewCmdbTransitionHandler(NewTicketCITransitioner(cis)),
	}
}
