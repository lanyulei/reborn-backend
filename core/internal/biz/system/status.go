package biz

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/core/migrations"
	"github.com/lanyulei/reborn/backend/kit/heartbeat"

	"golang.org/x/sync/errgroup"
)

// 系统状态总览（只读）：依赖与数据面是否就绪、可选能力是否配置、数据库结构版本。
//
// 取数分三路并发、整体限时 statusTimeout：
//   - 基础设施（数据库连通与版本、事件总线、结构版本、在线的服务实例）——data 层的探活对象；
//   - 布尔事实（数据面实例心跳、执行节点、数据库扩展）——各域 data 层自报、一次往返取回（StatusFactReader）；
//   - AI 数据面——组合根以 biz/aiplane 适配（本域不能 import 它：aiplane → system 是既有方向）。
//
// 任何一路失败或超时，对应的项报 unknown，接口本身照常返回。应答里只有固定的状态与原因码：底层错误原文
// （可能带地址、账号）只进日志。多实例：全部现查、无共享状态；各实例对「事件总线是否连着」的回答是自己的连接。

// statusTimeout 状态总览整体的时间上限（接口承诺约 3 秒内返回）。
const statusTimeout = 2500 * time.Millisecond

// 组件 / 能力的状态字面量（对外契约，见 api/system/v1/status.proto）。
const (
	ComponentOK            = "ok"
	ComponentDown          = "down"
	ComponentNotConfigured = "not_configured"
	ComponentUnknown       = "unknown"

	FeatureEnabled  = "enabled"
	FeatureDisabled = "disabled"
	FeatureUnknown  = "unknown"
)

// 原因码（对外契约；state 为 ok / enabled 时为空）。
const (
	ReasonUnreachable       = "unreachable"
	ReasonDisconnected      = "disconnected"
	ReasonNoLiveInstance    = "no_live_instance"
	ReasonNoWorkerInstance  = "no_worker_instance"
	ReasonNoRunnerRegister  = "no_runner_registered"
	ReasonInternalKeyMiss   = "internal_key_missing"
	ReasonAddrOrKeyMissing  = "addr_or_key_missing"
	ReasonURLMissing        = "url_missing"
	ReasonProbeFailed       = "probe_failed"
	ReasonAINotConfigured   = "ai_not_configured"
	ReasonAIUnreachable     = "ai_unreachable"
	ReasonModelNotConfigure = "model_not_configured"
	ReasonAPIKeyMissing     = "api_key_missing"
	ReasonPgvectorMissing   = "pgvector_missing"
	ReasonNotConfigured     = "not_configured"
)

// 组件名（顺序即应答顺序）。
const (
	ComponentCore       = "core"
	ComponentDatabase   = "database"
	ComponentEventBus   = "event_bus"
	ComponentNotify     = "notify"
	ComponentCmdb       = "cmdb"
	ComponentMonitor    = "monitor"
	ComponentJob        = "job"
	ComponentJobRunner  = "job_runner"
	ComponentK8s        = "k8s"
	ComponentCicd       = "cicd"
	ComponentCicdRunner = "cicd_runner"
	ComponentProvision  = "provision"
	// ComponentProvisionRunner 资源编排的执行节点。
	ComponentProvisionRunner = "provision_runner"
	ComponentAI              = "ai"
	// ComponentTelemetry 日志链路数据面（backend/telemetry，独立进程，与 AI 数据面同一接入方式）。
	ComponentTelemetry = "telemetry"
)

// workerRole core 承担后台循环的角色名（与 internal/server 的 RoleWorker 同一字面量；本域不能 import server）。
const workerRole = "worker"

// 可选能力名（顺序即应答顺序）。
const (
	FeatureLLM                = "llm"
	FeatureKnowledgeEmbedding = "knowledge_embedding"
	FeatureKnowledgeRerank    = "knowledge_rerank"
)

// 布尔事实的键：数据面实例心跳、执行节点、数据库扩展。各域 data 层的 StatusFacts 用同样的字面量自报，
// internal/data/statusfacts 的集成测试核对这里的每个键都有人报。
const (
	FactMonitorEngineLive         = "monitor_engine_live"
	FactK8sPlaneLive              = "k8s_plane_live"
	FactPgvectorInstalled         = "pgvector_installed"
	FactJobRunnerRegistered       = "job_runner_registered"
	FactJobRunnerLive             = "job_runner_live"
	FactCicdRunnerRegistered      = "cicd_runner_registered"
	FactCicdRunnerLive            = "cicd_runner_live"
	FactProvisionRunnerRegistered = "provision_runner_registered"
	FactProvisionRunnerLive       = "provision_runner_live"
)

// StatusFactKeys 状态用例要用到的全部布尔事实的键（实例心跳 + 执行节点 + 扩展）；data 侧的守护测试用它核对
// 每个键都有域自报。返回拷贝。
func StatusFactKeys() []string {
	return []string{
		FactMonitorEngineLive, FactK8sPlaneLive, FactPgvectorInstalled,
		FactJobRunnerRegistered, FactJobRunnerLive, FactCicdRunnerRegistered, FactCicdRunnerLive,
		FactProvisionRunnerRegistered, FactProvisionRunnerLive,
	}
}

// SystemComponent 一个依赖或数据面的状态。
type SystemComponent struct {
	Name, State, Reason string
	// Version 版本：数据库的服务端版本，或在线实例登记的程序版本（实例之间不一致时以「, 」连接）。取不到为空。
	Version string
	// Instances 在线实例数；不按实例登记的组件为 0。
	Instances int
}

// SystemFeature 一项可选能力的状态。
type SystemFeature struct {
	Name, State, Reason string
}

// StatusOverview 系统状态总览。
type StatusOverview struct {
	Components          []SystemComponent
	Features            []SystemFeature
	Schema              migrations.Status
	ForcePasswordChange bool
	// AppVersion 应答本次请求的 core 实例的程序版本。
	AppVersion string
	// DatabaseVersion 数据库服务端版本（如 PostgreSQL 18.0）；读不到为空。
	DatabaseVersion string
}

// StatusFactReader 布尔事实的数据源（data 层实现）。缺的键 = 没查出来；error 非 nil 时返回的 map 仍可用。
type StatusFactReader interface {
	StatusFacts(ctx context.Context) (map[string]bool, error)
}

// InfraProbe 基础设施探活（data 层的探活对象实现，与 /healthz 用的是同一个）。
type InfraProbe interface {
	// Ping 数据库连通。
	Ping(ctx context.Context) error
	// BusState 事件总线：configured=false 表示未接入；接入后 err 非 nil 表示连接不可用。
	BusState() (configured bool, err error)
	// SchemaStatus 数据库结构版本结论（读不到为 unknown）。
	SchemaStatus(ctx context.Context) migrations.Status
	// DatabaseVersion 数据库服务端版本（如 PostgreSQL 18.0）；读不到为空串。
	DatabaseVersion(ctx context.Context) string
	// ServiceInstances 心跳在存活窗口内的服务实例（kit/heartbeat 的登记）；读不到返回错误。
	ServiceInstances(ctx context.Context) ([]heartbeat.Instance, error)
}

// AIPlaneState AI 数据面的状态。
type AIPlaneState struct {
	// Configured ai.addr 与内部密钥是否配置。
	Configured bool
	// Reachable 能力状态接口是否应答（Configured 为 false 时无意义）。
	Reachable bool
	// ModelEnabled 数据面报告对话模型已配置（Reachable 为 false 时无意义）。
	ModelEnabled bool
}

// AIPlaneProbe AI 数据面探测（组合根以 biz/aiplane.Plane 适配）。实现必须受 ctx 截止时间约束。
type AIPlaneProbe interface {
	AIPlaneState(ctx context.Context) AIPlaneState
}

// TelemetryPlaneState 日志链路数据面的状态（与 AI 数据面同一口径）。
type TelemetryPlaneState struct {
	// Configured telemetry.addr 与内部密钥是否都已配置。
	Configured bool
	// Reachable 能力状态接口是否应答（Configured 为 false 时无意义）。
	Reachable bool
}

// TelemetryPlaneProbe 日志链路数据面探测（组合根以 biz/telemetry.Plane 适配）。实现必须受 ctx 截止时间约束。
type TelemetryPlaneProbe interface {
	TelemetryPlaneState(ctx context.Context) TelemetryPlaneState
}

// StatusSettings 只能从配置得知的事实（组合根从 conf 读出，本域不解释配置结构）。
type StatusSettings struct {
	// K8sConfigured core 与容器平台数据面之间的内部密钥是否配置（未配置时资源类接口 503）。
	K8sConfigured bool
	// EmbeddingConfigured 知识库向量化服务的密钥是否配置。
	EmbeddingConfigured bool
	// RerankConfigured 知识库重排服务的密钥与模型是否配置。
	RerankConfigured bool
	// AppVersion 本进程的程序版本（kit/buildinfo 的口径，组合根给出）。
	AppVersion string
}

// StatusDeps 状态用例的依赖。
type StatusDeps struct {
	Infra     InfraProbe
	Facts     StatusFactReader
	AI        AIPlaneProbe
	Telemetry TelemetryPlaneProbe
	Gate      *PasswordChangeGate
	Settings  StatusSettings
	Logger    *slog.Logger
}

// StatusUsecase 系统状态总览用例。
type StatusUsecase struct {
	d StatusDeps
}

// NewStatusUsecase new a StatusUsecase.
func NewStatusUsecase(d StatusDeps) *StatusUsecase { return &StatusUsecase{d: d} }

// statusSnapshot 四路探测汇合后的原始结果。
type statusSnapshot struct {
	dbErr         error
	busConfigured bool
	busErr        error
	schema        migrations.Status
	dbVersion     string
	// instances 在线实例按服务名分组；instancesOK 为 false 表示登记表没读出来（未知，而不是没有实例）。
	instances   map[string][]heartbeat.Instance
	instancesOK bool
	facts       map[string]bool
	ai          AIPlaneState
	telemetry   TelemetryPlaneState
}

// Overview 取一次状态总览；恒返回结果（探不出来的项为 unknown）。
func (uc *StatusUsecase) Overview(ctx context.Context) *StatusOverview {
	ctx, cancel := context.WithTimeout(ctx, statusTimeout)
	defer cancel()

	// 四路各写各的字段（互不重叠），Wait 之后才读；每一路都受 ctx 截止时间约束、自己吞掉错误，Wait 恒为 nil。
	snap := statusSnapshot{schema: migrations.Status{State: migrations.StateUnknown, BinaryVersion: migrations.Latest()}}
	var g errgroup.Group
	g.Go(func() error {
		snap.busConfigured, snap.busErr = uc.d.Infra.BusState()
		if snap.dbErr = uc.d.Infra.Ping(ctx); snap.dbErr != nil {
			return nil
		}
		snap.schema = uc.d.Infra.SchemaStatus(ctx)
		snap.dbVersion = uc.d.Infra.DatabaseVersion(ctx)
		list, err := uc.d.Infra.ServiceInstances(ctx)
		if err != nil {
			uc.d.Logger.WarnContext(ctx, "system status: reading service instances failed, instance-based items are reported as unknown "+
				"(has the migration that creates system_service_instance been applied?)", "error", err)
			return nil
		}
		snap.instancesOK = true
		snap.instances = make(map[string][]heartbeat.Instance, len(list))
		for _, it := range list {
			snap.instances[it.Service] = append(snap.instances[it.Service], it)
		}
		return nil
	})
	g.Go(func() error {
		facts, err := uc.d.Facts.StatusFacts(ctx)
		if err != nil {
			uc.d.Logger.WarnContext(ctx, "system status: reading status facts failed, affected items are reported as unknown", "error", err)
		}
		snap.facts = facts
		return nil
	})
	g.Go(func() error {
		snap.ai = uc.d.AI.AIPlaneState(ctx)
		return nil
	})
	g.Go(func() error {
		snap.telemetry = uc.d.Telemetry.TelemetryPlaneState(ctx)
		return nil
	})
	_ = g.Wait()
	if snap.facts == nil {
		snap.facts = map[string]bool{}
	}
	return &StatusOverview{
		Components:          uc.components(snap),
		Features:            uc.features(snap),
		Schema:              snap.schema,
		ForcePasswordChange: uc.d.Gate.Enforced(),
		AppVersion:          uc.d.Settings.AppVersion,
		DatabaseVersion:     snap.dbVersion,
	}
}

// components 由探测结果得出各组件的状态。
func (uc *StatusUsecase) components(s statusSnapshot) []SystemComponent {
	// core：能应答就说明至少有一个实例在跑；要回答的是「有没有实例承担后台循环」——全是只跑接口的实例时，
	// 定时任务、超时、通知、同步都没人推进。登记表读不出来时只报自己（版本取本进程的）。
	core := uc.withInstances(SystemComponent{Name: ComponentCore, State: ComponentOK}, s, heartbeat.ServiceCore)
	if core.Version == "" {
		core.Version = uc.d.Settings.AppVersion
	}
	if s.instancesOK && !hasRole(s.instances[heartbeat.ServiceCore], workerRole) {
		core.State, core.Reason = ComponentDown, ReasonNoWorkerInstance
	}
	database := SystemComponent{Name: ComponentDatabase, State: ComponentOK, Version: s.dbVersion}
	if s.dbErr != nil {
		database.State, database.Reason = ComponentDown, ReasonUnreachable
	}
	bus := SystemComponent{Name: ComponentEventBus, State: ComponentOK}
	switch {
	case !s.busConfigured:
		bus.State, bus.Reason = ComponentNotConfigured, ReasonURLMissing
	case s.busErr != nil:
		bus.State, bus.Reason = ComponentDown, ReasonDisconnected
	}
	// 容器平台、监控：各自有更贴近业务的心跳表（定位实例 / 引擎状态页同一口径），状态仍以它为准；版本与实例数取登记表。
	k8s := uc.withInstances(liveComponent(ComponentK8s, s.facts, FactK8sPlaneLive), s, "k8s")
	if !uc.d.Settings.K8sConfigured {
		k8s.State, k8s.Reason = ComponentNotConfigured, ReasonInternalKeyMiss
	}
	monitor := uc.withInstances(liveComponent(ComponentMonitor, s.facts, FactMonitorEngineLive), s, "monitor")
	ai := uc.withInstances(SystemComponent{Name: ComponentAI, State: ComponentOK}, s, "ai")
	switch {
	case !s.ai.Configured:
		ai.State, ai.Reason = ComponentNotConfigured, ReasonAddrOrKeyMissing
	case !s.ai.Reachable:
		ai.State, ai.Reason = ComponentDown, ReasonUnreachable
	}
	// 日志链路数据面：与 AI 数据面同一口径（配置探测：addr 空 = 未配置；能力状态接口无应答 = 不可用）。
	telemetry := SystemComponent{Name: ComponentTelemetry, State: ComponentOK}
	switch {
	case !s.telemetry.Configured:
		telemetry.State, telemetry.Reason = ComponentNotConfigured, ReasonAddrOrKeyMissing
	case !s.telemetry.Reachable:
		telemetry.State, telemetry.Reason = ComponentDown, ReasonUnreachable
	}
	return []SystemComponent{
		core, database, bus,
		uc.registered(ComponentNotify, s, "notify"), uc.registered(ComponentCmdb, s, "cmdb"), monitor,
		uc.registered(ComponentJob, s, "job"), runnerComponent(ComponentJobRunner, s.facts, FactJobRunnerRegistered, FactJobRunnerLive),
		k8s,
		uc.registered(ComponentCicd, s, "cicd"), runnerComponent(ComponentCicdRunner, s.facts, FactCicdRunnerRegistered, FactCicdRunnerLive),
		// 资源编排：引擎与持续交付同一口径（只凭实例登记）；执行节点是有就绪 / 在线两个事实。
		uc.registered(ComponentProvision, s, "provision"),
		runnerComponent(ComponentProvisionRunner, s.facts, FactProvisionRunnerRegistered, FactProvisionRunnerLive),
		ai, telemetry,
	}
}

// registered 只凭实例登记判定的数据面（通知管道、资源同步、作业引擎、持续交付引擎：与 core 只共享数据库，
// 没有别的探测手段）：登记表读不出来为 unknown，没有在线实例为 down。
func (uc *StatusUsecase) registered(name string, s statusSnapshot, service string) SystemComponent {
	switch {
	case !s.instancesOK:
		return SystemComponent{Name: name, State: ComponentUnknown, Reason: ReasonProbeFailed}
	case len(s.instances[service]) == 0:
		return SystemComponent{Name: name, State: ComponentDown, Reason: ReasonNoLiveInstance}
	default:
		return uc.withInstances(SystemComponent{Name: name, State: ComponentOK}, s, service)
	}
}

// withInstances 给组件补上登记表里的在线实例数与版本（不改状态）。
func (uc *StatusUsecase) withInstances(c SystemComponent, s statusSnapshot, service string) SystemComponent {
	list := s.instances[service]
	c.Instances = len(list)
	var versions []string
	for _, it := range list {
		if it.Version != "" && !slices.Contains(versions, it.Version) {
			versions = append(versions, it.Version)
		}
	}
	c.Version = strings.Join(versions, ", ")
	return c
}

// hasRole 是否有实例承担某个角色。
func hasRole(list []heartbeat.Instance, role string) bool {
	return slices.ContainsFunc(list, func(it heartbeat.Instance) bool { return slices.Contains(it.Roles, role) })
}

// liveComponent 以「有没有存活实例的心跳」判定的数据面：事实没查出来为 unknown。
func liveComponent(name string, facts map[string]bool, key string) SystemComponent {
	live, ok := facts[key]
	switch {
	case !ok:
		return SystemComponent{Name: name, State: ComponentUnknown, Reason: ReasonProbeFailed}
	case !live:
		return SystemComponent{Name: name, State: ComponentDown, Reason: ReasonNoLiveInstance}
	default:
		return SystemComponent{Name: name, State: ComponentOK}
	}
}

// runnerComponent 执行节点：一个都没登记是「未配置」（还没用这项功能），登记了却没有在线的是 down。
func runnerComponent(name string, facts map[string]bool, registeredKey, liveKey string) SystemComponent {
	registered, known := facts[registeredKey]
	live, liveKnown := facts[liveKey]
	switch {
	case !known || !liveKnown:
		return SystemComponent{Name: name, State: ComponentUnknown, Reason: ReasonProbeFailed}
	case !registered:
		return SystemComponent{Name: name, State: ComponentNotConfigured, Reason: ReasonNoRunnerRegister}
	case !live:
		return SystemComponent{Name: name, State: ComponentDown, Reason: ReasonNoLiveInstance}
	default:
		return SystemComponent{Name: name, State: ComponentOK}
	}
}

// features 由探测结果与配置得出各可选能力的状态。
func (uc *StatusUsecase) features(s statusSnapshot) []SystemFeature {
	llm := SystemFeature{Name: FeatureLLM, State: FeatureEnabled}
	switch {
	case !s.ai.Configured:
		llm.State, llm.Reason = FeatureDisabled, ReasonAINotConfigured
	case !s.ai.Reachable:
		llm.State, llm.Reason = FeatureUnknown, ReasonAIUnreachable
	case !s.ai.ModelEnabled:
		llm.State, llm.Reason = FeatureDisabled, ReasonModelNotConfigure
	}
	embedding := SystemFeature{Name: FeatureKnowledgeEmbedding, State: FeatureEnabled}
	pgvector, known := s.facts[FactPgvectorInstalled]
	switch {
	case !uc.d.Settings.EmbeddingConfigured:
		embedding.State, embedding.Reason = FeatureDisabled, ReasonAPIKeyMissing
	case !known:
		embedding.State, embedding.Reason = FeatureUnknown, ReasonProbeFailed
	case !pgvector:
		embedding.State, embedding.Reason = FeatureDisabled, ReasonPgvectorMissing
	}
	rerank := SystemFeature{Name: FeatureKnowledgeRerank, State: FeatureEnabled}
	if !uc.d.Settings.RerankConfigured {
		rerank.State, rerank.Reason = FeatureDisabled, ReasonNotConfigured
	}
	return []SystemFeature{llm, embedding, rerank}
}
