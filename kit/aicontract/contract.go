// Package aicontract 是 core 与 AI 数据面服务（backend/ai）之间的内部协议：路由、信封、错误与工具目录。
// 两端都只引用本包；助手 / 智能体接口的请求与响应消息仍是 core 的 api/assistant/v1、api/agent/v1 生成类型
// （ai 服务是这些接口的实现方，与它们同生命周期），在信封里以 protojson 原样携带，不另造一套结构。
//
// 方向与铁律：浏览器只与 core 通信；core → ai 的每个请求都带 kit/planeid 身份头；ai → core 只有两类：
// 以委托令牌 / 机器令牌回环调 core 的公开接口，以及带身份头调 core 的 /internal/v1/plane/* 内部接口。
package aicontract

import (
	"encoding/json"
	"time"
)

// 服务名（身份头 Service 字段、事件 Producer）。
const (
	ServiceCore = "core"
	ServiceAI   = "ai"
)

// ai 服务对 core 开放的内部路由（都只接受带身份头的请求）。
const (
	// InternalOpPath 一元接口：POST InternalOpPath + <proto full method 去掉首个 />，如
	// /internal/v1/ai/op/assistant.v1.AssistantService/ListConversations；请求体 Envelope，响应体是响应消息的 protojson。
	InternalOpPath = "/internal/v1/ai/op/"
	// InternalStreamPath 流式接口（Chat / Confirm）：路径同上；响应是 SSE（事件名与 data 同 core 以前直接产出的一致），
	// 轮次开始前的失败以普通错误响应返回（状态码 + 错误体）。
	InternalStreamPath = "/internal/v1/ai/stream/"
	// InternalCompletePath 一次性补全（监控 / 故障 AI 摘要用）：CompleteRequest → CompleteResponse。
	InternalCompletePath = "/internal/v1/ai/complete"
	// InternalStatusPath 能力状态（GET，带身份头）：模型是否已配置、智能体是否启用、工具目录版本。core 据此决定
	// 要不要发起 AI 摘要——数据面部署了但没配模型密钥时，摘要动作不该一次次发起再一次次失败。
	InternalStatusPath = "/internal/v1/ai/status"
	// InternalHealthzPath / InternalMetricsPath 探活与指标。
	InternalHealthzPath = "/healthz"
	InternalMetricsPath = "/metrics"
)

// PlaneStatus 数据面的能力状态。
type PlaneStatus struct {
	// ModelEnabled 对话模型已配置（助手、智能体与一次性补全可用）。
	ModelEnabled bool `json:"modelEnabled"`
	// AgentEnabled 运维 Agent 已启用（任务会被领取执行）。
	AgentEnabled bool `json:"agentEnabled"`
	// CatalogVersion 数据面缓存的工具目录版本（空 = 还没拉到）。
	CatalogVersion string `json:"catalogVersion,omitempty"`
	// BusConnected 数据面已接入事件总线（故障事件会被消费）。
	BusConnected bool `json:"busConnected"`
}

// core 对数据面开放的内部路由（校验数据面身份头，Service 须为 ai）。
const (
	PlanePrefix = "/internal/v1/plane/"
	// PlaneToolCatalogPath GET：工具目录（ToolCatalog），响应头 ETag = 版本；请求头 If-None-Match 命中返回 304。
	PlaneToolCatalogPath = PlanePrefix + "tool-catalog"
	// PlaneMachineTokenPath POST：为智能体的代理机器账号签发短期访问令牌（MachineTokenRequest → MachineTokenResponse）。
	PlaneMachineTokenPath = PlanePrefix + "machine-token"
	// PlaneActorPath POST：一个账号的身份描述与可用工具（ActorRequest → ActorResponse）。
	PlaneActorPath = PlanePrefix + "actor"
	// PlaneNamesPath POST：批量取显示名（NamesRequest → NamesResponse）。
	PlaneNamesPath = PlanePrefix + "names"
	// PlaneIncidentPath POST：故障快照与某账号在该故障里的身份（IncidentRequest → IncidentResponse）。
	PlaneIncidentPath = PlanePrefix + "incident"
)

// 委托令牌：core 为需要回环的转发请求签发，aud 固定，cid / tid 二选一。
const (
	// DelegatedAudience 委托令牌的 aud；core 的鉴权中间件据此识别，只放行工具目录内的操作。
	DelegatedAudience = "ai-loopback"
	// DelegatedStreamTTL 流式接口（一轮对话）的委托令牌有效期；DelegatedUnaryTTL 一元接口的。
	DelegatedStreamTTL = 5 * time.Minute
	DelegatedUnaryTTL  = 30 * time.Second
	// MaxAllowedTools 信封里可用工具名清单的上限（防畸形请求）。
	MaxAllowedTools = 1024
	// MaxEnvelopeBytes 信封请求体上限。
	MaxEnvelopeBytes = 1 << 20
)

// 错误 reason（错误体与 core 对外一致：{code, reason, message, metadata}，见 ErrorBody）。
const (
	// ReasonPlaneUnavailable ai 未部署（core 配置 ai.addr 为空）或不可达：503，仅 core 产生。
	ReasonPlaneUnavailable = "AI_PLANE_UNAVAILABLE"
	// ReasonIdentity 身份头缺失、签名错误或过期：401。
	ReasonIdentity = "AI_IDENTITY_INVALID"
	// ReasonInvalidArgument 请求体不合法：400。
	ReasonInvalidArgument = "AI_INVALID_ARGUMENT"
	// ReasonNotFound 路由（操作）不存在：404。
	ReasonNotFound = "AI_OPERATION_NOT_FOUND"
	// ReasonBudgetExceeded 一次性补全的调用方预算 / 并发超限：429。
	ReasonBudgetExceeded = "AI_BUDGET_EXCEEDED"
	// ReasonUpstream ai 返回了无法解析的响应：502。
	ReasonUpstream = "AI_UPSTREAM_ERROR"
	// ReasonUnspecified 未归类：500。
	ReasonUnspecified = "AI_UNSPECIFIED"
)

// ErrorBody 错误响应体（与 kratos 的错误 JSON 同形，core 原样还原为业务错误交给浏览器）。
type ErrorBody struct {
	Code     int               `json:"code"`
	Reason   string            `json:"reason"`
	Message  string            `json:"message"`
	Metadata map[string]string `json:"metadata,omitempty"`
}

// Envelope core → ai 的一元 / 流式请求体。
type Envelope struct {
	// Request 用户请求消息的 protojson（与 proto full method 对应的请求类型）。
	Request json.RawMessage `json:"request"`
	// Delegated 委托令牌（含 Bearer 前缀之外的裸令牌）：需要回环调 core 的请求才带。
	Delegated string `json:"delegated,omitempty"`
	// AllowedTools 本次请求可用的工具名清单（core 按用户有效授权 ∩ 工具目录算好；没有权限是空数组）；
	// 超管为 null 且 Actor.IsAdmin；一元请求不带工具也是 null。
	AllowedTools []string `json:"allowedTools"`
	// CatalogVersion core 当前工具目录的版本：与 ai 缓存不一致时 ai 先刷新。
	CatalogVersion string `json:"catalogVersion,omitempty"`
	// Actor 操作者的展示信息（用户名、昵称、是否超管）。
	Actor *Actor `json:"actor,omitempty"`
	// Context 页内上下文的描述文本（core 在转发前由持有对象的域生成）。
	Context *ContextText `json:"context,omitempty"`
}

// Actor 操作者展示信息。
type Actor struct {
	Username string `json:"username"`
	Nickname string `json:"nickname,omitempty"`
	IsAdmin  bool   `json:"isAdmin,omitempty"`
}

// ContextText 页内上下文描述：所属模块（其工具预加载）与给模型的文本。
type ContextText struct {
	Module string `json:"module"`
	Text   string `json:"text"`
}

// ToolSpec 一个可供模型调用的工具（= core 的一个 RPC）的纯数据描述，由 core 从 proto 描述符生成，经工具目录下发。
type ToolSpec struct {
	// Name 工具名 <Service>_<Method>，满足模型侧 ^[a-zA-Z0-9_-]{1,64}$。
	Name string `json:"name"`
	// Module 所属功能模块（proto 包名首段：cmdb / notify / oncall / system），按模块加载工具用。
	Module string `json:"module"`
	// Operation proto full method（/pkg.Service/Method），审计与日志用。
	Operation string `json:"operation"`
	// Code 授权 code（md5(Operation)），与 system_permission 同口径。
	Code string `json:"code"`
	// Title 接口中文名；Description 给模型的说明。
	Title       string `json:"title"`
	Description string `json:"description"`
	// Write 是否写操作（执行前须用户确认）；Resident 常驻工具（按模块懒加载时也始终下发）。
	Write    bool `json:"write,omitempty"`
	Resident bool `json:"resident,omitempty"`
	// HTTPMethod / PathTemplate / PathFields / BodyAll 回环调用的编码方式。
	HTTPMethod   string   `json:"httpMethod"`
	PathTemplate string   `json:"pathTemplate"`
	PathFields   []string `json:"pathFields,omitempty"`
	BodyAll      bool     `json:"bodyAll,omitempty"`
	// InputSchema 入参 JSON Schema（object）。
	InputSchema json.RawMessage `json:"inputSchema"`
}

// ToolCatalog 工具目录：Version 是内容的 SHA-256 前缀（也是 ETag）。
type ToolCatalog struct {
	Version string     `json:"version"`
	Tools   []ToolSpec `json:"tools"`
}

// MachineTokenRequest 机器令牌签发请求：UserID 代理机器账号；TTLSeconds 期望有效期（core 另有上限）；
// ProfileID 发起任务的 Profile（审计用）。
type MachineTokenRequest struct {
	UserID     string `json:"userId"`
	TTLSeconds int64  `json:"ttlSeconds"`
	ProfileID  string `json:"profileId,omitempty"`
	TaskID     string `json:"taskId,omitempty"`
}

// MachineTokenResponse 签发结果。
type MachineTokenResponse struct {
	Token   string    `json:"token"`
	Expires time.Time `json:"expires"`
}

// ActorRequest 账号描述请求：Menu 非空时一并判定是否持有该菜单权限。
type ActorRequest struct {
	UserID string `json:"userId"`
	Menu   string `json:"menu,omitempty"`
}

// ActorResponse 账号描述：Exists=false 时其余字段为零值。
type ActorResponse struct {
	Exists   bool   `json:"exists"`
	Username string `json:"username,omitempty"`
	Nickname string `json:"nickname,omitempty"`
	IsAdmin  bool   `json:"isAdmin,omitempty"`
	// Machine 是否机器账号；Enabled 是否可用。
	Machine bool `json:"machine,omitempty"`
	Enabled bool `json:"enabled,omitempty"`
	// AllowedTools 有效授权 ∩ 工具目录的工具名（超管为 nil，以 IsAdmin 直通）。
	AllowedTools []string `json:"allowedTools,omitempty"`
	// HasMenu 请求带 Menu 时：是否持有（超管恒 true）。
	HasMenu bool `json:"hasMenu,omitempty"`
}

// NamesRequest / NamesResponse 批量显示名（不存在的不在结果中）。
type NamesRequest struct {
	IDs []string `json:"ids"`
}

type NamesResponse struct {
	Names map[string]string `json:"names"`
}

// IncidentRequest 故障快照请求：UserID 非空时一并返回该账号在故障里的身份与读权限。
type IncidentRequest struct {
	ID     string `json:"id"`
	UserID string `json:"userId,omitempty"`
}

// IncidentSnapshot 故障快照（领取前的状态检查与提示词用）。
type IncidentSnapshot struct {
	ID          string     `json:"id"`
	Number      string     `json:"number"`
	Title       string     `json:"title"`
	Severity    int32      `json:"severity"`
	Status      int32      `json:"status"`
	Active      bool       `json:"active"`
	BusinessID  string     `json:"businessId,omitempty"`
	CommanderID string     `json:"commanderId,omitempty"`
	RespondTime *time.Time `json:"respondTime,omitempty"`
	OccurTime   time.Time  `json:"occurTime"`
	ResolveTime *time.Time `json:"resolveTime,omitempty"`
	AgentOwner  string     `json:"agentOwner,omitempty"`
	LeaseValid  bool       `json:"leaseValid,omitempty"`
	IsDrill     bool       `json:"isDrill,omitempty"`
}

// IncidentResponse 故障快照与身份：Found=false 表示故障不存在。
type IncidentResponse struct {
	Found    bool              `json:"found"`
	Snapshot *IncidentSnapshot `json:"snapshot,omitempty"`
	// Admin / Commander / Responder 该账号在故障里的身份；CanRead 是否持有「查询故障详情」接口权限。
	Admin     bool `json:"admin,omitempty"`
	Commander bool `json:"commander,omitempty"`
	Responder bool `json:"responder,omitempty"`
	CanRead   bool `json:"canRead,omitempty"`
}

// CompleteRequest 一次性补全：不带工具、不落会话；调用方按身份头 Service 计预算。
type CompleteRequest struct {
	// Purpose 用途（审计与指标标签，如 monitor.summary / incident.summary）。
	Purpose string `json:"purpose"`
	System  string `json:"system,omitempty"`
	Prompt  string `json:"prompt"`
	// MaxBytes 输出读取上限（读到即停，Truncated=true）；TimeoutSeconds 单次上限（ai 另有硬上限）。
	MaxBytes       int `json:"maxBytes,omitempty"`
	TimeoutSeconds int `json:"timeoutSeconds,omitempty"`
}

// CompleteResponse 补全结果与用量。
type CompleteResponse struct {
	Text             string `json:"text"`
	PromptTokens     int64  `json:"promptTokens"`
	CompletionTokens int64  `json:"completionTokens"`
	Truncated        bool   `json:"truncated,omitempty"`
}

// 一次性补全的硬上限。
const (
	CompleteMaxPromptBytes = 256 << 10
	CompleteMaxOutputBytes = 64 << 10
	CompleteMaxTimeout     = 2 * time.Minute
)
