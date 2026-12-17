package server

import (
	"log/slog"
	nethttp "net/http"
	"time"

	agentv1 "github.com/lanyulei/reborn/backend/core/api/agent/v1"
	assistantv1 "github.com/lanyulei/reborn/backend/core/api/assistant/v1"
	auditv1 "github.com/lanyulei/reborn/backend/core/api/audit/v1"
	cicdv1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	cmdbv1 "github.com/lanyulei/reborn/backend/core/api/cmdb/v1"
	costv1 "github.com/lanyulei/reborn/backend/core/api/cost/v1"
	filev1 "github.com/lanyulei/reborn/backend/core/api/file/v1"
	incidentv1 "github.com/lanyulei/reborn/backend/core/api/incident/v1"
	jobv1 "github.com/lanyulei/reborn/backend/core/api/job/v1"
	k8sv1 "github.com/lanyulei/reborn/backend/core/api/k8s/v1"
	knowledgev1 "github.com/lanyulei/reborn/backend/core/api/knowledge/v1"
	monitorv1 "github.com/lanyulei/reborn/backend/core/api/monitor/v1"
	notifyv1 "github.com/lanyulei/reborn/backend/core/api/notify/v1"
	oncallv1 "github.com/lanyulei/reborn/backend/core/api/oncall/v1"
	pluginv1 "github.com/lanyulei/reborn/backend/core/api/plugin/v1"
	provisionv1 "github.com/lanyulei/reborn/backend/core/api/provision/v1"
	v1 "github.com/lanyulei/reborn/backend/core/api/system/v1"
	telemetryv1 "github.com/lanyulei/reborn/backend/core/api/telemetry/v1"
	ticketv1 "github.com/lanyulei/reborn/backend/core/api/ticket/v1"
	workflowv1 "github.com/lanyulei/reborn/backend/core/api/workflow/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/clientip"
	agentservice "github.com/lanyulei/reborn/backend/core/internal/service/agent"
	aiplaneservice "github.com/lanyulei/reborn/backend/core/internal/service/aiplane"
	assistantservice "github.com/lanyulei/reborn/backend/core/internal/service/assistant"
	auditservice "github.com/lanyulei/reborn/backend/core/internal/service/audit"
	cicdservice "github.com/lanyulei/reborn/backend/core/internal/service/cicd"
	cmdbservice "github.com/lanyulei/reborn/backend/core/internal/service/cmdb"
	costservice "github.com/lanyulei/reborn/backend/core/internal/service/cost"
	fileservice "github.com/lanyulei/reborn/backend/core/internal/service/file"
	incidentservice "github.com/lanyulei/reborn/backend/core/internal/service/incident"
	jobservice "github.com/lanyulei/reborn/backend/core/internal/service/job"
	k8sservice "github.com/lanyulei/reborn/backend/core/internal/service/k8s"
	knowledgeservice "github.com/lanyulei/reborn/backend/core/internal/service/knowledge"
	monitorservice "github.com/lanyulei/reborn/backend/core/internal/service/monitor"
	notifyservice "github.com/lanyulei/reborn/backend/core/internal/service/notify"
	oncallservice "github.com/lanyulei/reborn/backend/core/internal/service/oncall"
	pluginservice "github.com/lanyulei/reborn/backend/core/internal/service/plugin"
	provisionservice "github.com/lanyulei/reborn/backend/core/internal/service/provision"
	service "github.com/lanyulei/reborn/backend/core/internal/service/system"
	telemetryservice "github.com/lanyulei/reborn/backend/core/internal/service/telemetry"
	ticketservice "github.com/lanyulei/reborn/backend/core/internal/service/ticket"
	workflowservice "github.com/lanyulei/reborn/backend/core/internal/service/workflow"
	"github.com/lanyulei/reborn/backend/kit/httpx"

	"github.com/go-kratos/kratos/contrib/otel/v3/tracing"
	"github.com/go-kratos/kratos/v3/middleware/logging"
	"github.com/go-kratos/kratos/v3/middleware/ratelimit"
	"github.com/go-kratos/kratos/v3/middleware/recovery"
	"github.com/go-kratos/kratos/v3/middleware/validate"
	"github.com/go-kratos/kratos/v3/transport/http"
	"github.com/google/wire"
)

// readTimeout 单个请求（头 + 体）的读取总时限。
const readTimeout = 60 * time.Second

// Services 注册到 HTTP 服务器的全部业务接口实现，按域分组（wire.Struct 装配；测试按需填一部分，其余留零值即可）。
// 加一个域只加一个字段，NewHTTPServer 的签名与各处测试不动。
type Services struct {
	System    SystemServices
	Notify    NotifyServices
	Assistant AssistantServices
	Cmdb      CmdbServices
	Oncall    OncallServices
	File      *fileservice.FileService
	Workflow  WorkflowServices
	Ticket    TicketServices
	Monitor   MonitorServices
	Job       JobServices
	K8s       K8sServices
	Knowledge KnowledgeServices
	Incident  incidentservice.Services
	Plugin    *pluginservice.PluginBundleService
	// Audit 审计域：统一变更记录的检索。
	Audit *auditservice.AuditEventService
	// Agent 智能体域（技能、MCP 服务登记）。
	Agent AgentServices
	// Cicd 持续交付域。
	Cicd CicdServices
	// Telemetry 日志链路域。
	Telemetry TelemetryServices
	// Cost 成本管理域。
	Cost CostServices
	// Provision 资源编排域。
	Provision ProvisionServices
	// AIPlane core 对 AI 数据面开放的内部接口（nil = 不挂）；Tools 委托令牌可调用的操作集合（工具目录）。
	AIPlane *aiplaneservice.PlaneService
	Tools   DelegationScope
	// PasswordChange 强制修改预置初始口令的判定（security.force_password_change）；nil 或未开启 = 不拦。
	PasswordChange *biz.PasswordChangeGate
	// MfaEnrollment 强制开启登录二次验证的判定（security.mfa.require）；nil 或未开启 = 不拦。
	MfaEnrollment *biz.MfaGate
}

// AgentServices 智能体域。
type AgentServices struct {
	Skill   *agentservice.AgentSkillService
	Mcp     *agentservice.AgentMcpService
	Agent   *agentservice.AgentService
	Memory  *agentservice.AgentMemoryService
	Insight *agentservice.AgentInsightService
}

// TelemetryServices 日志链路域。
type TelemetryServices struct {
	Datasource *telemetryservice.DatasourceService
	Log        *telemetryservice.LogService
	Trace      *telemetryservice.TraceService
	Scope      *telemetryservice.ScopeService
	Link       *telemetryservice.LinkService
	Mask       *telemetryservice.MaskService
	SavedQuery *telemetryservice.SavedQueryService
	Audit      *telemetryservice.AuditService
	Setting    *telemetryservice.SettingService
	Collect    *telemetryservice.CollectService
}

// ProvisionServices 资源编排域。
type ProvisionServices struct {
	Account      *provisionservice.AccountService
	Runner       *provisionservice.RunnerService
	Template     *provisionservice.TemplateService
	Stack        *provisionservice.StackService
	Run          *provisionservice.RunService
	Plan         *provisionservice.PlanService
	Permit       *provisionservice.PermitService
	Control      *provisionservice.ControlService
	PendingState *provisionservice.PendingStateService
	Drift        *provisionservice.DriftService
}

// CostServices 成本管理域。
type CostServices struct {
	Account    *costservice.AccountService
	Report     *costservice.ReportService
	Allocation *costservice.AllocationService
	Budget     *costservice.BudgetService
	Advisor    *costservice.AdvisorService
	Anomaly    *costservice.AnomalyService
	Digest     *costservice.DigestService
}

// CicdServices 持续交付域。
type CicdServices struct {
	Project     *cicdservice.ProjectService
	Credential  *cicdservice.CredentialService
	Scm         *cicdservice.ScmSourceService
	Registry    *cicdservice.RegistryService
	Runner      *cicdservice.RunnerService
	Application *cicdservice.ApplicationService
	Pipeline    *cicdservice.PipelineService
	Run         *cicdservice.RunService
	Stream      *cicdservice.StreamService
	Open        *cicdservice.OpenService
	Release     *cicdservice.ReleaseService
	Train       *cicdservice.TrainService
	Stats       *cicdservice.StatsService
	Dora        *cicdservice.DoraService
	Provenance  *cicdservice.ProvenanceService
	Badge       *cicdservice.BadgeService
	Policy      *cicdservice.PolicyService
	Fork        *cicdservice.ForkService
	Template    *cicdservice.TemplateService
	Drift       *cicdservice.DriftService
	Assist      *cicdservice.AssistService
	Debug       *cicdservice.DebugService
}

// SystemServices 系统域。
type SystemServices struct {
	User     *service.UserService
	Role     *service.RoleService
	Dept     *service.DeptService
	Auth     *service.AuthService
	Config   *service.SystemConfigService
	LoginLog *service.LoginLogService
	// IdentityProvider 身份源管理；ExternalAuth 三方登录与账号绑定。
	IdentityProvider *service.IdentityProviderService
	ExternalAuth     *service.ExternalAuthService
	// Mfa 登录二次验证：登录第二步与本人的验证方式管理。
	Mfa *service.MfaService
	// OperationLog 操作日志（接口写操作审计）的检索。
	OperationLog *service.OperationLogService
	// Status 系统状态总览（依赖 / 可选能力 / 结构版本）。
	Status *service.SystemStatusService
}

// NotifyServices 通知域。
type NotifyServices struct {
	Channel      *notifyservice.NotifyChannelService
	Template     *notifyservice.NotifyTemplateService
	Route        *notifyservice.NotifyRouteService
	Silence      *notifyservice.NotifySilenceService
	Subscription *notifyservice.NotifySubscriptionService
	Producer     *notifyservice.NotifyProducerService
	Event        *notifyservice.NotifyEventService
	Dispatch     *notifyservice.NotifyDispatchService
	DeliveryLog  *notifyservice.NotifyDeliveryLogService
	DeadLetter   *notifyservice.NotifyDeadLetterService
}

// AssistantServices 智能助手（转发到 AI 数据面）。
type AssistantServices struct {
	Assistant *assistantservice.AssistantService
	Chat      *assistantservice.AssistantChatService
}

// CmdbServices CMDB 域。
type CmdbServices struct {
	Model    *cmdbservice.CmdbModelService
	CI       *cmdbservice.CmdbCIService
	Relation *cmdbservice.CmdbRelationService
	Scope    *cmdbservice.CmdbScopeService
	Sync     *cmdbservice.CmdbSyncService
	Insight  *cmdbservice.CmdbInsightService
}

// OncallServices 值班域。
type OncallServices struct {
	Group    *oncallservice.OncallGroupService
	Schedule *oncallservice.OncallScheduleService
	Share    *oncallservice.OncallShareService
}

// WorkflowServices 流程引擎域。
type WorkflowServices struct {
	Definition *workflowservice.DefinitionService
	Instance   *workflowservice.InstanceService
	Task       *workflowservice.TaskService
	Config     *workflowservice.ConfigService
	Open       *workflowservice.OpenService
}

// TicketServices 工单域。
type TicketServices struct {
	Catalog *ticketservice.CatalogService
	Ticket  *ticketservice.TicketService
}

// MonitorServices 监控域。
type MonitorServices struct {
	Datasource   *monitorservice.DatasourceService
	RuleGroup    *monitorservice.RuleGroupService
	Rule         *monitorservice.RuleService
	Alert        *monitorservice.AlertService
	Mute         *monitorservice.MuteService
	Subscription *monitorservice.SubscriptionService
	P2           monitorservice.P2Services
}

// JobServices 作业中心域。
type JobServices struct {
	Credential *jobservice.CredentialService
	Project    *jobservice.ProjectService
	Template   *jobservice.TemplateService
	Execution  *jobservice.ExecutionService
	Runner     *jobservice.RunnerService
	Script     *jobservice.ScriptService
	Policy     *jobservice.PolicyService
	Schedule   *jobservice.ScheduleService
	Trigger    *jobservice.TriggerService
}

// K8sServices 容器平台域（Conf 给流式与代理入口用：允许的 Origin 等）。
type K8sServices struct {
	Cluster     *k8sservice.ClusterService
	Scope       *k8sservice.ScopeService
	Audit       *k8sservice.AuditService
	Resource    *k8sservice.ResourceService
	Workload    *k8sservice.WorkloadService
	Stream      *k8sservice.StreamService
	HelmRepo    *k8sservice.HelmRepoService
	HelmRelease *k8sservice.HelmReleaseService
	Insight     *k8sservice.InsightService
	Governance  *k8sservice.GovernanceService
	Change      *k8sservice.ChangeService
	Conf        *conf.K8S
}

// KnowledgeServices 知识库域。
type KnowledgeServices struct {
	Space    *knowledgeservice.SpaceService
	Document *knowledgeservice.KnowledgeService
	Ingest   *knowledgeservice.IngestService
	Admin    *knowledgeservice.AdminService
}

// ServicesProviderSet 按域装配 Services（每个分组一个 wire.Struct）。
var ServicesProviderSet = wire.NewSet(
	wire.Struct(new(Services), "*"),
	wire.Struct(new(SystemServices), "*"), wire.Struct(new(NotifyServices), "*"), wire.Struct(new(AssistantServices), "*"),
	wire.Struct(new(CmdbServices), "*"), wire.Struct(new(OncallServices), "*"), wire.Struct(new(WorkflowServices), "*"),
	wire.Struct(new(TicketServices), "*"), wire.Struct(new(MonitorServices), "*"), wire.Struct(new(JobServices), "*"),
	wire.Struct(new(K8sServices), "*"), wire.Struct(new(KnowledgeServices), "*"), wire.Struct(new(AgentServices), "*"),
	wire.Struct(new(CicdServices), "*"), wire.Struct(new(TelemetryServices), "*"),
	wire.Struct(new(CostServices), "*"), wire.Struct(new(ProvisionServices), "*"),
)

// NewHTTPServer new an HTTP server.
// 中间件顺序固定：recovery → tracing → logging → validate →
// rate-limit → auth → authz → 强制改密（缺省关闭）→ 业务。auth 在 rate-limit 之后：登录含 Argon2id
// （单次几十毫秒的显著 CPU 成本），限流必须先于认证与密码校验执行以防 DoS；
// authz 在 auth 之后：授权判定依赖鉴权注入的 claims（deny-by-default）。
func NewHTTPServer(c *conf.Server, logger *slog.Logger, svc *Services, signer *biz.TokenSigner, authzUC *biz.AuthzUsecase,
	roles Roles, pinger Pinger, metrics *Metrics, audit *biz.OperationLogRecorder, proxies *clientip.Proxies,
) *http.Server {
	opts := []http.ServerOption{
		http.Middleware(
			recovery.Recovery(),
			tracing.Server(),
			logging.Server(logger),
			validate.Validator(httpx.ProtoValidate),
			ratelimit.Server(),
			authMiddleware(signer),
			operatorMiddleware(),
			auditMiddleware(audit, logger), // 写操作审计：在 authz 之前，被拒绝的调用也留痕
			authzMiddleware(authzUC, svc.Tools, logger),
			// 强制改密在 authz 之后：令牌无效 / 账号停用 / 无权限照旧各报各的，通过了才看口令是不是还是预置的。
			passwordChangeMiddleware(svc.PasswordChange, logger),
			// 强制开启二次验证排在强制改密之后：先把人人可查的预置口令改掉，再谈第二因子。
			mfaEnrollmentMiddleware(svc.MfaEnrollment, logger),
		),
		// kratos 缺省把没匹配到的路径交给 http.DefaultServeMux；进程里只要有包 import 了 net/http/pprof（kit/httpx 为
		// 数据面挂 pprof 就 import 了），/debug/pprof/* 就会不经鉴权暴露出去。切断回退：没注册的路径一律 404。
		http.NotFoundHandler(nethttp.NotFoundHandler()),
		http.MethodNotAllowedHandler(nethttp.NotFoundHandler()),
		// body 8MiB 上限在路由前包裹；proto.Message 的 JSON 请求/响应统一走 protojson（kit/httpx）。
		// kratos 的 http.Filter 是整体赋值不是追加：全部过滤器必须放在同一个 Filter 调用里，否则后者覆盖前者。
		//   bodyLimitFilter   通用 8MiB；接口专用上限 / 流式透传由 proto 的 body_limit_bytes 声明（见 bodylimit.go）
		//   clientIPFilter    来源地址判定一次、放进 ctx（可信代理清单 server.trusted_proxies）
		http.Filter(bodyLimitFilter, clientIPFilter(proxies)),
		http.RequestVarsDecoder(httpx.DecodeRequestVars),
		http.RequestQueryDecoder(httpx.DecodeRequestQuery),
		http.RequestDecoder(httpx.DecodeRequest),
		http.ResponseEncoder(httpx.EncodeResponse),
	}
	if c.Http.Network != "" {
		opts = append(opts, http.Network(c.Http.Network))
	}
	if c.Http.Addr != "" {
		opts = append(opts, http.Address(c.Http.Addr))
	}
	if c.Http.Timeout != nil {
		opts = append(opts, http.Timeout(c.Http.Timeout.AsDuration()))
	}
	srv := http.NewServer(opts...)
	httpx.HardenServer(srv) // ReadHeaderTimeout / IdleTimeout（Kratos 默认不设）
	// 请求头 + 请求体读取总时限（体上限 8MiB，头像/logo 上传足够）：防慢速
	// 请求体占住连接。不设 WriteTimeout——助手 SSE 为分钟级长响应（其读截止
	// 时间在进入流式阶段前清除，见 assistant.go）。
	srv.ReadTimeout = readTimeout
	// 探活与指标端点任何角色都有；业务接口只在 api 角色下注册——只跑后台循环的进程
	// 不对外提供任何业务入口。
	probes(srv, pinger, metrics)
	if !roles.Has(RoleAPI) {
		return srv
	}
	v1.RegisterUserServiceHTTPServer(srv, svc.System.User)
	v1.RegisterRoleServiceHTTPServer(srv, svc.System.Role)
	v1.RegisterDeptServiceHTTPServer(srv, svc.System.Dept)
	v1.RegisterAuthServiceHTTPServer(srv, svc.System.Auth)
	v1.RegisterSystemConfigServiceHTTPServer(srv, svc.System.Config)
	v1.RegisterLoginLogServiceHTTPServer(srv, svc.System.LoginLog)
	v1.RegisterIdentityProviderServiceHTTPServer(srv, svc.System.IdentityProvider)
	v1.RegisterExternalAuthServiceHTTPServer(srv, svc.System.ExternalAuth)
	v1.RegisterMfaServiceHTTPServer(srv, svc.System.Mfa)
	v1.RegisterOperationLogServiceHTTPServer(srv, svc.System.OperationLog)
	v1.RegisterSystemStatusServiceHTTPServer(srv, svc.System.Status)
	notifyv1.RegisterNotifyChannelServiceHTTPServer(srv, svc.Notify.Channel)
	notifyv1.RegisterNotifyTemplateServiceHTTPServer(srv, svc.Notify.Template)
	notifyv1.RegisterNotifyRouteServiceHTTPServer(srv, svc.Notify.Route)
	notifyv1.RegisterNotifySilenceServiceHTTPServer(srv, svc.Notify.Silence)
	notifyv1.RegisterNotifySubscriptionServiceHTTPServer(srv, svc.Notify.Subscription)
	notifyv1.RegisterNotifyProducerServiceHTTPServer(srv, svc.Notify.Producer)
	notifyv1.RegisterNotifyEventServiceHTTPServer(srv, svc.Notify.Event)
	notifyv1.RegisterNotifyDispatchServiceHTTPServer(srv, svc.Notify.Dispatch)
	notifyv1.RegisterNotifyDeliveryLogServiceHTTPServer(srv, svc.Notify.DeliveryLog)
	notifyv1.RegisterNotifyDeadLetterServiceHTTPServer(srv, svc.Notify.DeadLetter)
	assistantv1.RegisterAssistantServiceHTTPServer(srv, svc.Assistant.Assistant)
	// AssistantChatService 的 Chat/Confirm 为 SSE 流式，不走生成注册（见 assistant.go）。
	registerAssistantStream(srv, svc.Assistant.Chat)
	cmdbv1.RegisterCmdbModelServiceHTTPServer(srv, svc.Cmdb.Model)
	cmdbv1.RegisterCmdbCIServiceHTTPServer(srv, svc.Cmdb.CI)
	cmdbv1.RegisterCmdbRelationServiceHTTPServer(srv, svc.Cmdb.Relation)
	cmdbv1.RegisterCmdbScopeServiceHTTPServer(srv, svc.Cmdb.Scope)
	cmdbv1.RegisterCmdbSyncServiceHTTPServer(srv, svc.Cmdb.Sync)
	cmdbv1.RegisterCmdbInsightServiceHTTPServer(srv, svc.Cmdb.Insight)
	oncallv1.RegisterOncallGroupServiceHTTPServer(srv, svc.Oncall.Group)
	oncallv1.RegisterOncallScheduleServiceHTTPServer(srv, svc.Oncall.Schedule)
	oncallv1.RegisterOncallShareServiceHTTPServer(srv, svc.Oncall.Share)
	filev1.RegisterFileServiceHTTPServer(srv, svc.File)
	workflowv1.RegisterWorkflowDefinitionServiceHTTPServer(srv, svc.Workflow.Definition)
	workflowv1.RegisterWorkflowInstanceServiceHTTPServer(srv, svc.Workflow.Instance)
	workflowv1.RegisterWorkflowTaskServiceHTTPServer(srv, svc.Workflow.Task)
	workflowv1.RegisterWorkflowConfigServiceHTTPServer(srv, svc.Workflow.Config)
	workflowv1.RegisterWorkflowOpenServiceHTTPServer(srv, svc.Workflow.Open)
	ticketv1.RegisterTicketCatalogServiceHTTPServer(srv, svc.Ticket.Catalog)
	ticketv1.RegisterTicketServiceHTTPServer(srv, svc.Ticket.Ticket)
	monitorv1.RegisterMonitorDatasourceServiceHTTPServer(srv, svc.Monitor.Datasource)
	monitorv1.RegisterMonitorRuleGroupServiceHTTPServer(srv, svc.Monitor.RuleGroup)
	monitorv1.RegisterMonitorRuleServiceHTTPServer(srv, svc.Monitor.Rule)
	monitorv1.RegisterMonitorAlertServiceHTTPServer(srv, svc.Monitor.Alert)
	monitorv1.RegisterMonitorMuteServiceHTTPServer(srv, svc.Monitor.Mute)
	monitorv1.RegisterMonitorSubscriptionServiceHTTPServer(srv, svc.Monitor.Subscription)
	monitorv1.RegisterMonitorEscalationServiceHTTPServer(srv, svc.Monitor.P2.Escalation)
	monitorv1.RegisterMonitorInhibitServiceHTTPServer(srv, svc.Monitor.P2.Inhibit)
	monitorv1.RegisterMonitorRecordRuleServiceHTTPServer(srv, svc.Monitor.P2.RecordRule)
	monitorv1.RegisterMonitorAlertViewServiceHTTPServer(srv, svc.Monitor.P2.AlertView)
	monitorv1.RegisterMonitorStatsServiceHTTPServer(srv, svc.Monitor.P2.Stats)
	monitorv1.RegisterMonitorEngineServiceHTTPServer(srv, svc.Monitor.P2.Engine)
	jobv1.RegisterJobCredentialServiceHTTPServer(srv, svc.Job.Credential)
	jobv1.RegisterJobProjectServiceHTTPServer(srv, svc.Job.Project)
	jobv1.RegisterJobTemplateServiceHTTPServer(srv, svc.Job.Template)
	jobv1.RegisterJobExecutionServiceHTTPServer(srv, svc.Job.Execution)
	jobv1.RegisterJobRunnerServiceHTTPServer(srv, svc.Job.Runner)
	jobv1.RegisterJobScriptServiceHTTPServer(srv, svc.Job.Script)
	jobv1.RegisterJobPolicyServiceHTTPServer(srv, svc.Job.Policy)
	jobv1.RegisterJobScheduleServiceHTTPServer(srv, svc.Job.Schedule)
	jobv1.RegisterJobTriggerServiceHTTPServer(srv, svc.Job.Trigger)
	// 开放触发接口要对原始请求体验签，不走生成注册（见 job.go）。
	registerJobOpen(srv, svc.Job.Trigger)
	k8sv1.RegisterK8SClusterServiceHTTPServer(srv, svc.K8s.Cluster)
	k8sv1.RegisterK8SScopeServiceHTTPServer(srv, svc.K8s.Scope)
	k8sv1.RegisterK8SAuditServiceHTTPServer(srv, svc.K8s.Audit)
	k8sv1.RegisterK8SResourceServiceHTTPServer(srv, svc.K8s.Resource)
	k8sv1.RegisterK8SWorkloadServiceHTTPServer(srv, svc.K8s.Workload)
	k8sv1.RegisterK8SHelmRepoServiceHTTPServer(srv, svc.K8s.HelmRepo)
	k8sv1.RegisterK8SHelmReleaseServiceHTTPServer(srv, svc.K8s.HelmRelease)
	k8sv1.RegisterK8SInsightServiceHTTPServer(srv, svc.K8s.Insight)
	k8sv1.RegisterK8SGovernanceServiceHTTPServer(srv, svc.K8s.Governance)
	k8sv1.RegisterK8SChangeServiceHTTPServer(srv, svc.K8s.Change)
	// 集群代理入口（限时 kubeconfig）与容器文件传输不经生成代码绑定，见 k8s_gov.go。
	registerK8sGovernance(srv, svc.K8s.Governance, proxies, logger)
	// K8sStreamService（SSE）与 Web 终端（WebSocket）不经生成代码绑定，见 k8s.go。
	registerK8sStreams(srv, svc.K8s.Stream, svc.K8s.Conf.GetAllowedOrigins(), logger)
	knowledgev1.RegisterKnowledgeSpaceServiceHTTPServer(srv, svc.Knowledge.Space)
	knowledgev1.RegisterKnowledgeServiceHTTPServer(srv, svc.Knowledge.Document)
	knowledgev1.RegisterKnowledgeIngestServiceHTTPServer(srv, svc.Knowledge.Ingest)
	knowledgev1.RegisterKnowledgeAdminServiceHTTPServer(srv, svc.Knowledge.Admin)
	incidentv1.RegisterIncidentServiceHTTPServer(srv, svc.Incident.Incident)
	incidentv1.RegisterIncidentConfigServiceHTTPServer(srv, svc.Incident.Config)
	incidentv1.RegisterIncidentProposalServiceHTTPServer(srv, svc.Incident.Proposal)
	incidentv1.RegisterIncidentUpdateServiceHTTPServer(srv, svc.Incident.Update)
	incidentv1.RegisterIncidentPostmortemServiceHTTPServer(srv, svc.Incident.Postmortem)
	incidentv1.RegisterIncidentStatsServiceHTTPServer(srv, svc.Incident.Stats)
	incidentv1.RegisterIncidentOpenServiceHTTPServer(srv, svc.Incident.Open)
	pluginv1.RegisterPluginBundleServiceHTTPServer(srv, svc.Plugin)
	auditv1.RegisterAuditEventServiceHTTPServer(srv, svc.Audit)
	agentv1.RegisterAgentSkillServiceHTTPServer(srv, svc.Agent.Skill)
	agentv1.RegisterAgentMcpServiceHTTPServer(srv, svc.Agent.Mcp)
	agentv1.RegisterAgentServiceHTTPServer(srv, svc.Agent.Agent)
	agentv1.RegisterAgentMemoryServiceHTTPServer(srv, svc.Agent.Memory)
	agentv1.RegisterAgentInsightServiceHTTPServer(srv, svc.Agent.Insight)
	cicdv1.RegisterCicdProjectServiceHTTPServer(srv, svc.Cicd.Project)
	cicdv1.RegisterCicdCredentialServiceHTTPServer(srv, svc.Cicd.Credential)
	cicdv1.RegisterCicdScmSourceServiceHTTPServer(srv, svc.Cicd.Scm)
	cicdv1.RegisterCicdRegistryServiceHTTPServer(srv, svc.Cicd.Registry)
	cicdv1.RegisterCicdRunnerServiceHTTPServer(srv, svc.Cicd.Runner)
	cicdv1.RegisterCicdApplicationServiceHTTPServer(srv, svc.Cicd.Application)
	cicdv1.RegisterCicdPipelineServiceHTTPServer(srv, svc.Cicd.Pipeline)
	cicdv1.RegisterCicdRunServiceHTTPServer(srv, svc.Cicd.Run)
	cicdv1.RegisterCicdReleaseServiceHTTPServer(srv, svc.Cicd.Release)
	cicdv1.RegisterCicdReleaseTrainServiceHTTPServer(srv, svc.Cicd.Train)
	cicdv1.RegisterCicdStatsServiceHTTPServer(srv, svc.Cicd.Stats)
	cicdv1.RegisterCicdDoraServiceHTTPServer(srv, svc.Cicd.Dora)
	cicdv1.RegisterCicdProvenanceServiceHTTPServer(srv, svc.Cicd.Provenance)
	cicdv1.RegisterCicdPolicyServiceHTTPServer(srv, svc.Cicd.Policy)
	cicdv1.RegisterCicdForkServiceHTTPServer(srv, svc.Cicd.Fork)
	cicdv1.RegisterCicdTemplateServiceHTTPServer(srv, svc.Cicd.Template)
	cicdv1.RegisterCicdDriftServiceHTTPServer(srv, svc.Cicd.Drift)
	cicdv1.RegisterCicdAssistServiceHTTPServer(srv, svc.Cicd.Assist)
	cicdv1.RegisterCicdDebugServiceHTTPServer(srv, svc.Cicd.Debug)
	telemetryv1.RegisterTelemetryDatasourceServiceHTTPServer(srv, svc.Telemetry.Datasource)
	telemetryv1.RegisterTelemetryLogServiceHTTPServer(srv, svc.Telemetry.Log)
	telemetryv1.RegisterTelemetryTraceServiceHTTPServer(srv, svc.Telemetry.Trace)
	telemetryv1.RegisterTelemetryScopeServiceHTTPServer(srv, svc.Telemetry.Scope)
	telemetryv1.RegisterTelemetryLinkServiceHTTPServer(srv, svc.Telemetry.Link)
	telemetryv1.RegisterTelemetryMaskServiceHTTPServer(srv, svc.Telemetry.Mask)
	telemetryv1.RegisterTelemetrySavedQueryServiceHTTPServer(srv, svc.Telemetry.SavedQuery)
	telemetryv1.RegisterTelemetryAuditServiceHTTPServer(srv, svc.Telemetry.Audit)
	telemetryv1.RegisterTelemetrySettingServiceHTTPServer(srv, svc.Telemetry.Setting)
	telemetryv1.RegisterTelemetryCollectServiceHTTPServer(srv, svc.Telemetry.Collect)
	costv1.RegisterCostAccountServiceHTTPServer(srv, svc.Cost.Account)
	costv1.RegisterCostReportServiceHTTPServer(srv, svc.Cost.Report)
	costv1.RegisterCostAllocationServiceHTTPServer(srv, svc.Cost.Allocation)
	costv1.RegisterCostBudgetServiceHTTPServer(srv, svc.Cost.Budget)
	costv1.RegisterCostAdvisorServiceHTTPServer(srv, svc.Cost.Advisor)
	costv1.RegisterCostAnomalyServiceHTTPServer(srv, svc.Cost.Anomaly)
	costv1.RegisterCostDigestServiceHTTPServer(srv, svc.Cost.Digest)
	provisionv1.RegisterProvisionAccountServiceHTTPServer(srv, svc.Provision.Account)
	provisionv1.RegisterProvisionRunnerServiceHTTPServer(srv, svc.Provision.Runner)
	provisionv1.RegisterProvisionTemplateServiceHTTPServer(srv, svc.Provision.Template)
	provisionv1.RegisterProvisionStackServiceHTTPServer(srv, svc.Provision.Stack)
	provisionv1.RegisterProvisionRunServiceHTTPServer(srv, svc.Provision.Run)
	provisionv1.RegisterProvisionPlanServiceHTTPServer(srv, svc.Provision.Plan)
	provisionv1.RegisterProvisionPermitServiceHTTPServer(srv, svc.Provision.Permit)
	provisionv1.RegisterProvisionControlServiceHTTPServer(srv, svc.Provision.Control)
	provisionv1.RegisterProvisionPendingStateServiceHTTPServer(srv, svc.Provision.PendingState)
	provisionv1.RegisterProvisionDriftServiceHTTPServer(srv, svc.Provision.Drift)
	// 开放入口（webhook 验签 / API 触发）、作业日志跟随（SSE）与调试终端（WebSocket）不经生成代码绑定，见 cicd.go。
	registerCicdOpen(srv, svc.Cicd.Open)
	registerCicdStream(srv, svc.Cicd.Stream, logger)
	registerCicdBadge(srv, svc.Cicd.Badge)
	// 调试终端的 WebSocket 允许的 Origin 与容器平台 Web 终端共用 k8s.allowed_origins（都是浏览器终端，同一套前端）。
	registerCicdDebug(srv, svc.Cicd.Debug, svc.K8s.Conf.GetAllowedOrigins(), logger)
	// core 对 AI 数据面开放的内部接口（/internal/v1/plane/*）：只认签名身份头，不经 JWT 与授权中间件（见 service/aiplane）。
	if svc.AIPlane != nil {
		svc.AIPlane.Register(srv.Handle)
	}
	return srv
}
