// Package aicontract 是 core 与 AI 数据面服务（backend/ai）之间的内部协议：路由、信封、错误与工具目录。
// 两端都只引用本包；助手接口的请求与响应消息仍是 core 的 api/assistant/v1 生成类型
// （ai 服务是这些接口的实现方，与它们同生命周期），在信封里以 protojson 原样携带，不另造一套结构。
//
// 方向与铁律：浏览器只与 core 通信；core → ai 的每个请求都带 kit/planeid 身份头；ai → core 只有两类：
// 以委托令牌回环调 core 的公开接口，以及带身份头调 core 的 /internal/v1/plane/* 内部接口。
package aicontract

import (
	"encoding/json"
	"sort"
	"strings"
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
	// InternalStatusPath 能力状态（GET，带身份头）：模型是否已配置、工具目录版本。core 据此决定
	// 要不要发起 AI 摘要——数据面部署了但没配模型密钥时，摘要动作不该一次次发起再一次次失败。
	InternalStatusPath = "/internal/v1/ai/status"
	// InternalMCPDiscoverPath MCP 服务的工具发现（POST，仅 core 服务身份）：数据面连上登记的 MCP 服务，返回它声明的工具清单
	// （MCPDiscoverRequest → MCPDiscoverResponse）。凭据由数据面自己从库里解密，不经请求传递。
	InternalMCPDiscoverPath = "/internal/v1/ai/mcp/discover"
	// InternalHealthzPath / InternalMetricsPath 探活与指标。
	InternalHealthzPath = "/healthz"
	InternalMetricsPath = "/metrics"
)

// PlaneStatus 数据面的能力状态。
type PlaneStatus struct {
	// ModelEnabled 对话模型已配置（助手与一次性补全可用）。
	ModelEnabled bool `json:"modelEnabled"`
	// CatalogVersion 数据面缓存的工具目录版本（空 = 还没拉到）。
	CatalogVersion string `json:"catalogVersion,omitempty"`
}

// core 对数据面开放的内部路由（校验数据面身份头，Service 须为 ai）。
const (
	PlanePrefix = "/internal/v1/plane/"
	// PlaneToolCatalogPath GET：工具目录（ToolCatalog），响应头 ETag = 版本；请求头 If-None-Match 命中返回 304。
	PlaneToolCatalogPath = PlanePrefix + "tool-catalog"
	// PlaneActorPath POST：一个账号的身份描述与可用工具（ActorRequest → ActorResponse）。
	PlaneActorPath = PlanePrefix + "actor"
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
	// Spec 本次运行的规格（core 按用户 / 触发来源解析后下发）；nil = 缺省（写操作当场确认、全部启用的技能可用）。
	Spec *RunSpec `json:"spec,omitempty"`
}

// 写操作策略（RunSpec.WritePolicy）：模型发起写工具时怎么处理。
const (
	// WritePolicyConfirm 当场交给用户确认（交互式对话）。
	WritePolicyConfirm = "confirm"
	// WritePolicyDeny 一律拒绝（只读运行）。
	WritePolicyDeny = "deny"
	// WritePolicyPropose 挂起为待裁决的提议（自主运行；由宿主把提议交给人审批后续跑）。
	WritePolicyPropose = "propose"
)

// RunSpec 一次运行能做什么：core 解析「账号授权 ∩ 工具目录 ∩ Agent 定义」后的结果，数据面只按它执行、不做授权判断。
// 零值 / nil 字段都表示缺省。
type RunSpec struct {
	// WritePolicy 写操作策略（见 WritePolicy*）；空 = confirm。
	WritePolicy string `json:"writePolicy,omitempty"`
	// Skills 可用技能名；nil = 全部启用的技能，空数组 = 不提供技能。不加 omitempty：空数组与 nil 在线上必须可区分
	//（省略会让「限定为空」被数据面当成「不限定」）。
	Skills []string `json:"skills"`
	// MaxSteps 单轮最多模型调用次数；0 = 取数据面配置。
	MaxSteps int `json:"maxSteps,omitempty"`
	// MCPServers 本次可用的 MCP 服务名（core 按启用状态与角色范围算好）；nil / 空 = 不提供 MCP 工具。
	MCPServers []string `json:"mcpServers,omitempty"`
	// Tools 工具白名单（模型侧工具名）：非 nil 时只提供其中的工具（自主运行按 Agent 定义收窄）；nil = 账号能用的全部。
	Tools []string `json:"tools,omitempty"`
	// Instructions 追加到系统提示的任务说明（自主运行的 Agent 定义）。
	Instructions string `json:"instructions,omitempty"`
	// AgentID 自主运行所属的 Agent（记忆的 agent 作用域键；空 = 交互式对话）。
	AgentID string `json:"agentId,omitempty"`
	// Anchor 本次运行围绕的对象（记忆的 object 作用域键，形如 incident:<id>）；空 = 无。
	Anchor string `json:"anchor,omitempty"`
	// AutoApprove 自主运行里不必等人裁决、直接执行的低风险写工具名（core 按 Agent 定义与 AutoApprovable 算好；
	// 空 = 全部写操作都等人）。读过外部数据或用户内容的运行不适用（仍一律交给人，见 Tainted / Untrusted / ToolSpec.UserContent）。
	AutoApprove []string `json:"autoApprove,omitempty"`
	// StrongSteps 本次运行里强档模型的步数预算：0 = 取数据面配置；负数 = 不升级。
	StrongSteps int `json:"strongSteps,omitempty"`
	// RunID 自主运行的标识（跟进事项记它为来源）；空 = 交互式对话。
	RunID string `json:"runId,omitempty"`
	// Followup 本次运行能否登记跟进事项及它在跟进链上的位置；nil = 不能登记。
	Followup *FollowupSpec `json:"followup,omitempty"`
	// Tainted 本次运行的输入里带有不可信来源的内容（上游运行读过外部数据）：数据面开局即按「读过外部数据」对待——
	// 写操作一律交给人、不能写记忆、不能登记跟进。
	Tainted bool `json:"tainted,omitempty"`
	// Untrusted 本次运行的输入里带有平台内任何人都可能写进去的自由文本（由告警 / 工单 / 故障事件构造的任务提示、
	// 非绑定账号本人自定义的手动提示、上游运行读过这类内容）：数据面开局即按「读过用户内容」对待——写操作不再自动放行，
	// 一律交给人裁决。比 Tainted 轻：读工具、写记忆（自主运行里本来就是待复核）、登记跟进不受影响。
	Untrusted bool `json:"untrusted,omitempty"`
}

// 跟进事项的边界（core 校验 Agent 定义、数据面校验模型入参，两边用同一组数）。
const (
	// FollowupMaxPerChain 一条跟进链最多跟进几次的上限（Agent 定义的 max_followups 不得超过它）。
	FollowupMaxPerChain = 10
	// FollowupMinDelayMinutes / FollowupMaxDelayMinutes 一次跟进最早 / 最晚多久之后（10 分钟 – 7 天）。
	FollowupMinDelayMinutes = 10
	FollowupMaxDelayMinutes = 7 * 24 * 60
	// FollowupMaxNoteRunes 跟进事项说明的字符上限。
	FollowupMaxNoteRunes = 2000
)

// FollowupSpec 跟进链上的位置：Seq 是本次运行的序号（0 = 原始运行），Max 是这条链最多跟进几次，RootRunID 是链的起点。
// Seq ≥ Max 的运行不能再登记跟进（最后一次跟进必须给出最终结论）。
type FollowupSpec struct {
	Seq       int    `json:"seq"`
	Max       int    `json:"max"`
	RootRunID string `json:"rootRunId"`
}

// CanSchedule 本次运行还能不能再登记一次跟进。
func (f *FollowupSpec) CanSchedule() bool {
	return f != nil && f.RootRunID != "" && f.Seq < f.Max && f.Max <= FollowupMaxPerChain
}

// 低风险写操作的自动放行（RunSpec.AutoApprove）。口径由本包一处定义，core（保存 Agent 定义、下发运行规格）与数据面
// （执行前再判一次）共用，两边不会各说各话。
//
// 能放行的只有「追加性质、影响面限于单个对象、不改变状态机走向、不改配置与权限」的动作，逐个工具点名（不按服务或前缀
// 圈：同一个服务里既有「加备注」也有「关闭故障」「批准提议」）。清单之外的写操作永远等人裁决——包括关闭 / 恢复 / 合并、
// 批准、删除、批量、规则与数据源、渠道、用户与角色、作业执行、容器平台变更。往清单里加工具前先确认它满足上面四条。
var autoApproveTools = map[string]struct{}{
	// 告警事件：认领、转交、备注、转工单。
	"MonitorAlertService_AckAlert": {}, "MonitorAlertService_TransferAlert": {}, "MonitorAlertService_CommentAlert": {},
	"MonitorAlertService_CreateAlertTicket": {},
	// 故障：时间线备注、关联告警、标记可疑变更、转工单；处置提议（提议本身还要指挥批准才执行）。
	"IncidentService_AddComment": {}, "IncidentService_AttachAlerts": {}, "IncidentService_MarkChange": {},
	"IncidentService_CreateIncidentTicket": {}, "IncidentProposalService_CreateProposal": {},
	// 工单：创建、评论。
	"TicketService_CreateTicket": {}, "TicketService_AddTicketComment": {},
	// 知识库：新建文档、关联对象（不含修改 / 发布 / 归档已有文档）。
	"KnowledgeService_CreateDocument": {}, "KnowledgeService_AddLink": {},
	// 通知：重放死信。
	"NotifyDeadLetterService_ReplayDeadLetter": {},
}

// 返回「用户可写的自由文本」的读工具（ToolSpec.UserContent）。这些接口的返回里有平台内任何有相应权限的人都能写进去的
// 长文本（工单的标题 / 描述 / 表单 / 评论、故障的描述 / 时间线 / 公告 / 复盘、知识库文档的正文与检索片段）：对模型来说
// 它们与外部数据一样可能夹带指令。读过其中任何一个的运行，之后的写操作不再自动放行、一律交给人裁决（读操作、写记忆、
// 登记跟进不受影响——比外部数据的口径轻，否则几乎每次自主运行都会失去这些能力）。
//
// 与自动放行清单同样逐个工具点名、两端共用：core 生成工具目录时据此置 UserContent，数据面执行后再按名字判一次
// （目录来自旧版 core 时仍然生效）。清单从紧：只收「正文 / 评论 / 时间线」这类成段自由文本的读取入口，只带标题的列表
// （工单列表、故障列表、文档列表）、告警事件（标签来自规则与数据源）、资源与配置类查询不收。往里加工具只会让更多运行
// 的写操作等人，不会放宽任何东西。
var userContentTools = map[string]struct{}{
	// 工单：详情（标题、描述、表单值）、评论；工单背后的流程实例详情（表单值、审批意见）。
	"TicketService_GetTicket": {}, "TicketService_ListTicketComments": {}, "WorkflowInstanceService_GetInstance": {},
	// 故障：详情（描述）、上下文汇总（含时间线与公告）、时间线、公告、复盘正文与由时间线生成的复盘时间线。
	"IncidentService_GetIncident": {}, "IncidentService_GetIncidentContext": {}, "IncidentService_ListTimeline": {},
	"IncidentUpdateService_ListUpdates": {}, "IncidentPostmortemService_GetPostmortem": {}, "IncidentPostmortemService_GenerateTimeline": {},
	// 知识库：文档正文、历史版本正文、检索命中片段、对象相关文档的摘要片段。
	"KnowledgeService_GetDocument": {}, "KnowledgeService_GetVersion": {}, "KnowledgeService_Search": {}, "KnowledgeService_ListRelated": {},
}

// UserContentTool 该名字的平台工具是否在「返回用户可写自由文本」的点名清单里（core 生成目录时用）。
func UserContentTool(name string) bool {
	_, ok := userContentTools[name]
	return ok
}

// ReturnsUserContent 一个工具的输出是否按用户内容对待：目录里标了 UserContent，或者是点名清单里的平台读工具。
// 写工具、MCP 工具（外部数据，另按 External 处理）、内置工具都不算。
func ReturnsUserContent(t ToolSpec) bool {
	if t.Write || t.External || (t.Source != "" && t.Source != ToolSourcePlatform) {
		return false
	}
	return t.UserContent || UserContentTool(t.Name)
}

// UserContentTools 点名清单里的工具名（升序；文档与守护测试用）。
func UserContentTools() []string {
	out := make([]string, 0, len(userContentTools))
	for name := range userContentTools {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// AutoApproveMaxPerRun 一次运行里自动放行的写操作次数上限（超过的照常等人裁决）。
const AutoApproveMaxPerRun = 10

// AutoApprovable 一个工具是否可以登记为自动放行：在点名清单里、是平台自己的写接口、不是 HTTP DELETE。
func AutoApprovable(t ToolSpec) bool {
	if !t.Write || t.External || (t.Source != "" && t.Source != ToolSourcePlatform) {
		return false
	}
	if strings.EqualFold(t.HTTPMethod, "DELETE") {
		return false
	}
	_, ok := autoApproveTools[t.Name]
	return ok
}

// AutoApprovableTools 可登记为自动放行的工具名（升序；界面与文档用）。
func AutoApprovableTools() []string {
	out := make([]string, 0, len(autoApproveTools))
	for name := range autoApproveTools {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// 自主运行（agent_run）：数据面的 worker 领取运行后向 core 换取运行规格与机器账号的委托令牌。
const (
	// PlaneAgentRunSpecPath POST：按运行 ID 取运行规格（AgentRunSpecRequest → AgentRunSpecResponse）。
	PlaneAgentRunSpecPath = PlanePrefix + "agent-run-spec"
	// AgentRunMaxPromptBytes 任务提示的上限。
	AgentRunMaxPromptBytes = 64 << 10
	// MaxInstructionsBytes Agent 任务说明的上限。
	MaxInstructionsBytes = 16 << 10
)

// AgentRunSpecRequest 运行规格请求。
type AgentRunSpecRequest struct {
	RunID string `json:"runId"`
}

// AgentRunSpecResponse 一次自主运行的全部输入：以机器账号身份、按 Agent 定义收窄的工具 / 技能 / MCP、写操作策略、
// 任务提示（首轮）或裁决（续跑）。
type AgentRunSpecResponse struct {
	// UserID 机器账号；Actor 其展示信息；Delegated 以它签的委托令牌（有效期覆盖一轮运行）。
	UserID    string `json:"userId"`
	Actor     Actor  `json:"actor"`
	Delegated string `json:"delegated"`
	// AllowedTools 账号有效授权 ∩ 工具目录（∩ Agent 定义白名单已体现在 Spec.Tools）；超管为 nil。
	AllowedTools []string `json:"allowedTools"`
	Spec         RunSpec  `json:"spec"`
	// Prompt 任务提示（首轮用户消息）；ConversationID 已有会话（续跑）；Decision 待执行的人工裁决（续跑）。
	Prompt         string            `json:"prompt"`
	ConversationID string            `json:"conversationId,omitempty"`
	Decision       *AgentRunDecision `json:"decision,omitempty"`
	// TimeoutSeconds 一轮运行的上限；DailyTokenBudget 该 Agent 的日令牌预算（0 = 不限）。
	TimeoutSeconds   int   `json:"timeoutSeconds"`
	DailyTokenBudget int64 `json:"dailyTokenBudget,omitempty"`
	// AgentID 所属 Agent（预算计量的键）。
	AgentID string `json:"agentId"`
}

// AgentRunDecision 人对挂起写操作的裁决。
type AgentRunDecision struct {
	ToolCallID string `json:"toolCallId"`
	Approved   bool   `json:"approved"`
	// Note 裁决人的备注 / 追加指令（裁决应用后作为用户消息进入对话）。
	Note string `json:"note,omitempty"`
}

// MCP 服务与工具的命名。
const (
	// MCPToolPrefix 模型侧 MCP 工具名的前缀：mcp__<服务名>__<工具名>。
	MCPToolPrefix = "mcp__"
	// MCPToolSeparator 服务名与工具名之间的分隔。
	MCPToolSeparator = "__"
	// MaxToolNameLen 模型侧工具名上限（^[a-zA-Z0-9_-]{1,64}$）。
	MaxToolNameLen = 64
	// ReasonMCP MCP 服务连接 / 调用失败（发现接口）：502。
	ReasonMCP = "AI_MCP_ERROR"
)

// MCPToolName 由服务名与 MCP 服务声明的工具名得到模型侧工具名：不合法字符换成下划线，整体截到 MaxToolNameLen。
// core（登记工具快照）与数据面（构造工具定义）都只用这一个函数，两边的名字因此一致；同一服务下截断后撞名的工具由
// core 在登记时拒绝。
func MCPToolName(server, tool string) string {
	name := MCPToolPrefix + server + MCPToolSeparator + sanitizeToolName(tool)
	if len(name) > MaxToolNameLen {
		name = name[:MaxToolNameLen]
	}
	return name
}

// sanitizeToolName 把工具名规整到 [a-zA-Z0-9_-]。
func sanitizeToolName(s string) string {
	b := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '_', c == '-':
			b = append(b, c)
		default:
			b = append(b, '_')
		}
	}
	if len(b) == 0 {
		return "_"
	}
	return string(b)
}

// MCPDiscoverRequest 工具发现请求：按服务 ID（数据面自己读配置与凭据）。
type MCPDiscoverRequest struct {
	ServerID string `json:"serverId"`
}

// MCPDiscoverResponse 工具发现结果。
type MCPDiscoverResponse struct {
	// ServerName / ServerVersion MCP 服务自报的实现名与版本。
	ServerName    string `json:"serverName,omitempty"`
	ServerVersion string `json:"serverVersion,omitempty"`
	// Protocol 协商到的协议版本。
	Protocol string        `json:"protocol,omitempty"`
	Tools    []MCPToolInfo `json:"tools"`
}

// MCPToolInfo MCP 服务声明的一个工具（原样，不含任何判定）。
type MCPToolInfo struct {
	Name        string          `json:"name"`
	Title       string          `json:"title,omitempty"`
	Description string          `json:"description,omitempty"`
	InputSchema json.RawMessage `json:"inputSchema,omitempty"`
	// ReadOnlyHint / DestructiveHint 服务给的提示（不可信：只供管理员参考，效果以管理员登记为准）。
	ReadOnlyHint    bool `json:"readOnlyHint,omitempty"`
	DestructiveHint bool `json:"destructiveHint,omitempty"`
}

// MaxMCPTools 一个 MCP 服务至多登记的工具数（发现结果超出的部分丢弃）。
const MaxMCPTools = 256

// 工具来源（ToolSpec.Source）。
const (
	// ToolSourcePlatform core 的接口：以委托令牌回环调用，权限由 core 判定。
	ToolSourcePlatform = "platform"
	// ToolSourceMCP 远程 MCP 服务的工具：数据面直连，输出是外部数据。
	ToolSourceMCP = "mcp"
	// ToolSourceBuiltin 数据面内置工具（加载技能等）：不产生外部副作用。
	ToolSourceBuiltin = "builtin"
)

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
	// Source 工具来源（见 ToolSource*）；空 = platform（旧版目录）。
	Source string `json:"source,omitempty"`
	// External 输出是外部数据（如 MCP）：回灌模型前标记为不可信，读过外部数据的运行其后的写操作强制人工裁决。
	External bool `json:"external,omitempty"`
	// UserContent 输出里有平台内用户可写的自由文本（工单正文 / 评论、故障时间线、知识库正文等，见 UserContentTool）：
	// 读过它的运行其后的写操作不再自动放行、一律交给人裁决。
	UserContent bool `json:"userContent,omitempty"`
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
	// Enabled 是否可用。
	Enabled bool `json:"enabled,omitempty"`
	// AllowedTools 有效授权 ∩ 工具目录的工具名（超管为 nil，以 IsAdmin 直通）。
	AllowedTools []string `json:"allowedTools,omitempty"`
	// HasMenu 请求带 Menu 时：是否持有（超管恒 true）。
	HasMenu bool `json:"hasMenu,omitempty"`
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
