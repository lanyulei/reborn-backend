package biz

import (
	"context"
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/core/migrations"

	"golang.org/x/sync/errgroup"
)

// 系统状态总览（只读）：依赖与数据面是否就绪、可选能力是否配置、数据库结构版本、开箱引导清单。
//
// 取数分三路并发、整体限时 statusTimeout：
//   - 基础设施（数据库连通、事件总线、结构版本）——data 层的探活对象；
//   - 布尔事实（引导清单各项、数据面实例心跳）——各域 data 层自报、一次往返取回（StatusFactReader）；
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
	ReasonInternalKeyMiss   = "internal_key_missing"
	ReasonAddrOrKeyMissing  = "addr_or_key_missing"
	ReasonURLMissing        = "url_missing"
	ReasonNoProbe           = "no_probe"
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
	ComponentDatabase = "database"
	ComponentEventBus = "event_bus"
	ComponentNotify   = "notify"
	ComponentCmdb     = "cmdb"
	ComponentMonitor  = "monitor"
	ComponentJob      = "job"
	ComponentK8s      = "k8s"
	ComponentAI       = "ai"
)

// 可选能力名（顺序即应答顺序）。
const (
	FeatureLLM                = "llm"
	FeatureKnowledgeEmbedding = "knowledge_embedding"
	FeatureKnowledgeRerank    = "knowledge_rerank"
)

// 引导清单的键（顺序即应答顺序）；同时是布尔事实的键——各域 data 层的 StatusFacts 用同样的字面量自报，
// internal/data/statusfacts 的集成测试核对这里的每个键都有人报。
const (
	OnboardingAdminPasswordChanged   = "admin_password_changed"
	OnboardingUsersCreated           = "users_created"
	OnboardingDeptCreated            = "dept_created"
	OnboardingNotifyChannelEnabled   = "notify_channel_enabled"
	OnboardingNotifyDelivered        = "notify_delivered"
	OnboardingMonitorDatasourceAdded = "monitor_datasource_added"
	OnboardingK8sClusterAdded        = "k8s_cluster_added"
	OnboardingCmdbPopulated          = "cmdb_populated"
	OnboardingOncallScheduleCreated  = "oncall_schedule_created"
)

// 不属于引导清单的布尔事实：数据面实例心跳、数据库扩展。
const (
	FactMonitorEngineLive = "monitor_engine_live"
	FactK8sPlaneLive      = "k8s_plane_live"
	FactPgvectorInstalled = "pgvector_installed"
)

// onboardingKeys 引导清单的固定顺序。
var onboardingKeys = []string{
	OnboardingAdminPasswordChanged, OnboardingUsersCreated, OnboardingDeptCreated,
	OnboardingNotifyChannelEnabled, OnboardingNotifyDelivered, OnboardingMonitorDatasourceAdded,
	OnboardingK8sClusterAdded, OnboardingCmdbPopulated, OnboardingOncallScheduleCreated,
}

// StatusFactKeys 状态用例要用到的全部布尔事实的键（引导清单 + 实例心跳 + 扩展）；data 侧的守护测试用它核对
// 每个键都有域自报。返回拷贝。
func StatusFactKeys() []string {
	return append(append([]string{}, onboardingKeys...), FactMonitorEngineLive, FactK8sPlaneLive, FactPgvectorInstalled)
}

// SystemComponent 一个依赖或数据面的状态。
type SystemComponent struct {
	Name, State, Reason string
}

// SystemFeature 一项可选能力的状态。
type SystemFeature struct {
	Name, State, Reason string
}

// OnboardingItem 引导清单的一项；Unknown 为 true 时 Done 无意义。
type OnboardingItem struct {
	Key     string
	Done    bool
	Unknown bool
}

// StatusOverview 系统状态总览。
type StatusOverview struct {
	Components          []SystemComponent
	Features            []SystemFeature
	Onboarding          []OnboardingItem
	Schema              migrations.Status
	ForcePasswordChange bool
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

// StatusSettings 只能从配置得知的事实（组合根从 conf 读出，本域不解释配置结构）。
type StatusSettings struct {
	// K8sConfigured core 与容器平台数据面之间的内部密钥是否配置（未配置时资源类接口 503）。
	K8sConfigured bool
	// EmbeddingConfigured 知识库向量化服务的密钥是否配置。
	EmbeddingConfigured bool
	// RerankConfigured 知识库重排服务的密钥与模型是否配置。
	RerankConfigured bool
}

// StatusDeps 状态用例的依赖。
type StatusDeps struct {
	Infra    InfraProbe
	Facts    StatusFactReader
	AI       AIPlaneProbe
	Gate     *PasswordChangeGate
	Settings StatusSettings
	Logger   *slog.Logger
}

// StatusUsecase 系统状态总览用例。
type StatusUsecase struct {
	d StatusDeps
}

// NewStatusUsecase new a StatusUsecase.
func NewStatusUsecase(d StatusDeps) *StatusUsecase { return &StatusUsecase{d: d} }

// statusSnapshot 三路探测汇合后的原始结果。
type statusSnapshot struct {
	dbErr         error
	busConfigured bool
	busErr        error
	schema        migrations.Status
	facts         map[string]bool
	ai            AIPlaneState
}

// Overview 取一次状态总览；恒返回结果（探不出来的项为 unknown）。
func (uc *StatusUsecase) Overview(ctx context.Context) *StatusOverview {
	ctx, cancel := context.WithTimeout(ctx, statusTimeout)
	defer cancel()

	// 三路各写各的字段（互不重叠），Wait 之后才读；每一路都受 ctx 截止时间约束、自己吞掉错误，Wait 恒为 nil。
	snap := statusSnapshot{schema: migrations.Status{State: migrations.StateUnknown, BinaryVersion: migrations.Latest()}}
	var g errgroup.Group
	g.Go(func() error {
		snap.busConfigured, snap.busErr = uc.d.Infra.BusState()
		if snap.dbErr = uc.d.Infra.Ping(ctx); snap.dbErr == nil {
			snap.schema = uc.d.Infra.SchemaStatus(ctx)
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
	_ = g.Wait()
	if snap.facts == nil {
		snap.facts = map[string]bool{}
	}
	return &StatusOverview{
		Components:          uc.components(snap),
		Features:            uc.features(snap),
		Onboarding:          onboarding(snap.facts),
		Schema:              snap.schema,
		ForcePasswordChange: uc.d.Gate.Enforced(),
	}
}

// components 由探测结果得出各组件的状态。
func (uc *StatusUsecase) components(s statusSnapshot) []SystemComponent {
	database := SystemComponent{Name: ComponentDatabase, State: ComponentOK}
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
	// 通知管道、资源同步数据面、作业引擎：与 core 只共享数据库，既没有登记地址也不写实例心跳，core 没有探测手段。
	noProbe := func(name string) SystemComponent {
		return SystemComponent{Name: name, State: ComponentUnknown, Reason: ReasonNoProbe}
	}
	k8s := liveComponent(ComponentK8s, s.facts, FactK8sPlaneLive)
	if !uc.d.Settings.K8sConfigured {
		k8s = SystemComponent{Name: ComponentK8s, State: ComponentNotConfigured, Reason: ReasonInternalKeyMiss}
	}
	ai := SystemComponent{Name: ComponentAI, State: ComponentOK}
	switch {
	case !s.ai.Configured:
		ai.State, ai.Reason = ComponentNotConfigured, ReasonAddrOrKeyMissing
	case !s.ai.Reachable:
		ai.State, ai.Reason = ComponentDown, ReasonUnreachable
	}
	return []SystemComponent{
		database, bus, noProbe(ComponentNotify), noProbe(ComponentCmdb),
		liveComponent(ComponentMonitor, s.facts, FactMonitorEngineLive), noProbe(ComponentJob), k8s, ai,
	}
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

// onboarding 按固定顺序列出引导清单；事实里没有的键为 unknown。
func onboarding(facts map[string]bool) []OnboardingItem {
	out := make([]OnboardingItem, 0, len(onboardingKeys))
	for _, key := range onboardingKeys {
		done, ok := facts[key]
		out = append(out, OnboardingItem{Key: key, Done: done && ok, Unknown: !ok})
	}
	return out
}
