// Package biz 智能助手域业务核心：会话/消息/工具调用领域模型、仓储与外部
// 能力接口（依赖倒置：模型客户端与回环执行器在 data 层实现）、Agent 用例。
// 本包零驱动、零传输层、零反射：工具目录由 service 层从 proto 描述符生成后
// 以纯数据（ToolSpec）注入。
package biz

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"time"

	"github.com/lanyulei/reborn/backend/kit/aicontract"

	v1 "github.com/lanyulei/reborn/backend/core/api/assistant/v1"

	"github.com/go-kratos/kratos/v3/errors"
)

// 工具调用状态常量，与库表 assistant_tool_call.status 契约对齐。
const (
	// ToolStatusPending 写操作等待用户确认。
	ToolStatusPending = "pending"
	// ToolStatusApproved 用户已确认，执行中。
	ToolStatusApproved = "approved"
	// ToolStatusRejected 用户拒绝执行。
	ToolStatusRejected = "rejected"
	// ToolStatusDenied 回环接口返回 403（无权限 / 越权）。
	ToolStatusDenied = "denied"
	// ToolStatusSucceeded 接口调用成功（2xx）。
	ToolStatusSucceeded = "succeeded"
	// ToolStatusFailed 接口调用失败（非 2xx 非 403 / 网络错误 / 参数非法）。
	ToolStatusFailed = "failed"
	// ToolStatusCancelled 轮次被取消或用户发送新消息放弃了确认。
	ToolStatusCancelled = "cancelled"
)

// 消息角色常量，与模型对话协议一致。
const (
	RoleUser      = "user"
	RoleAssistant = "assistant"
	RoleTool      = "tool"
)

// 轮次结束状态（done 事件）。
const (
	DoneCompleted            = "completed"
	DoneAwaitingConfirmation = "awaiting_confirmation"
	DoneCancelled            = "cancelled"
)

// 哨兵错误：reason 来自 api/assistant/v1 错误码枚举，HTTP 状态随枚举映射。
var (
	ErrDisabled               = errors.ServiceUnavailable(v1.ErrorReason_ASSISTANT_DISABLED.String(), "assistant is not configured")
	ErrConversationNotFound   = errors.NotFound(v1.ErrorReason_ASSISTANT_CONVERSATION_NOT_FOUND.String(), "conversation not found")
	ErrRunBusy                = errors.Conflict(v1.ErrorReason_ASSISTANT_RUN_BUSY.String(), "conversation has a run in progress")
	ErrConfirmationNotPending = errors.Conflict(v1.ErrorReason_ASSISTANT_CONFIRMATION_NOT_PENDING.String(), "no pending confirmation")
	ErrLLMUnavailable         = errors.ServiceUnavailable(v1.ErrorReason_ASSISTANT_LLM_UNAVAILABLE.String(), "model service unavailable")
	// ErrRunLimited 并发名额已满（单用户或单实例）：与"本会话已有轮次在进行"同一 reason 与状态码
	//（对外契约不变），仅文案区分，便于用户与排查者分辨。
	ErrRunLimited = errors.Conflict(v1.ErrorReason_ASSISTANT_RUN_BUSY.String(), "too many assistant runs in progress, please retry later")
	// ErrLLMRejected 模型接口拒绝了请求本身（4xx：上下文过长、历史结构不被接受等），重试同一请求无意义。
	ErrLLMRejected = errors.ServiceUnavailable(v1.ErrorReason_ASSISTANT_LLM_UNAVAILABLE.String(), "模型拒绝了本次请求（可能是对话过长），请新建会话后重试")
	// ErrSessionExpired 轮次进行中访问令牌失效：后续工具调用都会 401，直接结束本轮。
	ErrSessionExpired = errors.Unauthorized("TOKEN_EXPIRED", "登录状态已失效，请重新登录后继续")
	// ErrLeaseLost 会话租约在执行中被别的执行者抢走（本实例曾卡顿超过租约窗口）：以它为取消原因结束本轮，收尾时
	// 仍发出带用量的结束事件（与客户端断开的取消区分）。
	ErrLeaseLost = errors.Conflict(v1.ErrorReason_ASSISTANT_RUN_BUSY.String(), "conversation lease lost")
	// ErrStructuredOutput 自主运行的结论经重试仍不符合技能声明的 JSON Schema。
	ErrStructuredOutput = errors.BadRequest("ASSISTANT_STRUCTURED_OUTPUT", "结论不符合技能要求的结构，请检查技能的 output_schema 或任务说明")
	// ErrInvalidFeedback 反馈分值不是 1 / -1。
	ErrInvalidFeedback = errors.BadRequest("ASSISTANT_INVALID_FEEDBACK", "feedback score must be 1 or -1")
	// ErrMCPServerNotFound MCP 服务登记不存在（发现接口用；与远端返回的 404 页面区分）。
	ErrMCPServerNotFound = errors.NotFound("MCP_SERVER_NOT_FOUND", "mcp server not found")
	// ErrContextUnsupported 请求携带页内上下文但未装配任何上下文提供者。
	ErrContextUnsupported = errors.BadRequest(v1.ErrorReason_ASSISTANT_UNSPECIFIED.String(), "page context is not supported")
)

// clientIPKey 发起本轮对话的客户端 IP 在 ctx 里的键。
type clientIPKey struct{}

// WithClientIP 把发起对话的客户端 IP 放进 ctx：回环执行器据此透传 X-Forwarded-For，
// 使经助手执行的操作在既有审计里记录真实来源而不是 127.0.0.1。
func WithClientIP(ctx context.Context, ip string) context.Context {
	if ip == "" {
		return ctx
	}
	return context.WithValue(ctx, clientIPKey{}, ip)
}

// ClientIPFromContext 取 WithClientIP 放入的客户端 IP；没有则为空串。
func ClientIPFromContext(ctx context.Context) string {
	ip, _ := ctx.Value(clientIPKey{}).(string)
	return ip
}

// ToolSpec 是一个可供模型调用的工具的纯数据描述（kit/aicontract.ToolSpec）：平台工具由 core 从 proto 描述符生成、
// 经工具目录内部接口下发；内置工具（加载技能等）由本包构造。biz 运行期只读、不反射。
type ToolSpec = aicontract.ToolSpec

// RunSpec 一次运行的规格（kit/aicontract.RunSpec）：core 解析后随信封下发，本包只按它执行、不做授权判断。
type RunSpec = aicontract.RunSpec

// CatalogSource 工具目录的来源：目录从 core 拉取并按版本刷新（data 层实现），每轮运行开始时取当前快照。
// ToolCatalog 自身也实现它（静态目录：测试与单进程装配）。
type CatalogSource interface {
	Catalog() ToolCatalog
}

// ToolCatalog 工具目录（全集，未按用户过滤）。
type ToolCatalog []ToolSpec

// Catalog implements CatalogSource（静态目录）。
func (c ToolCatalog) Catalog() ToolCatalog { return c }

// Find 按工具名查找；未命中返回 nil。
func (c ToolCatalog) Find(name string) *ToolSpec {
	for i := range c {
		if c[i].Name == name {
			return &c[i]
		}
	}
	return nil
}

// Conversation 会话领域模型。
type Conversation struct {
	ID     string
	UserID string
	// ParentID 派生它的父会话（子代理的会话；空 = 顶层）：父会话删除 / 清理时一并处理。
	ParentID   string
	Title      string
	CreateTime time.Time
	UpdateTime time.Time
	// Summary 上下文压缩：seq ≤ SummarySeq 的早期消息的模型摘要（空 = 没有压缩过）。
	Summary    string
	SummarySeq int32
	// Tainted 本会话读过外部数据（MCP 等外部来源的工具结果）：之后的写操作一律交给人、不能写记忆。会话级持久化，
	// 不随截断 / 摘要 / 历史窗口丢失。
	Tainted bool
	// Untrusted 本会话读过平台内用户可写的自由文本（工单正文 / 评论、故障时间线、知识库正文、对象作用域的记忆等），或任务
	// 输入本身就带这类内容：之后的写操作不再自动放行、一律交给人裁决。比 Tainted 轻（不影响写记忆与登记跟进）；同样会话级持久化。
	Untrusted bool
	// Plan 模型维护的计划清单（JSON [{title,status}]；空 = 没有）。
	Plan json.RawMessage
}

// ToolCallRef 模型在一条 assistant 消息里发出的工具调用引用（协议层对象；
// ID 为模型侧 ID，与审计记录 ToolCall.CallID 对应）。
type ToolCallRef struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
	// Invalid 模型给出的参数不是合法 JSON 对象（多为输出被截断）：Arguments 已规整为 "{}"
	// 以保证历史可回放，该调用不执行、直接以失败回灌模型。仅本轮内存有效，不落库。
	Invalid bool `json:"-"`
}

// Message 对话消息领域模型：模型协议结构原样承载（user / assistant / tool）。
// 库表 content jsonb 存 {content, reasoning, tool_calls, tool_call_id}。
type Message struct {
	ID             string
	ConversationID string
	Seq            int32
	Role           string
	Content        string
	Reasoning      string
	ToolCalls      []ToolCallRef
	ToolCallID     string
	CreateTime     time.Time
}

// ToolCall 工具调用审计记录（一次接口调用的全生命周期）。Input/Output 已脱敏。
type ToolCall struct {
	ID             string
	ConversationID string
	MessageID      string
	UserID         string
	// CallID 模型侧调用 ID（tool_calls[].id），tool 消息经此回灌模型。
	CallID        string
	ToolName      string
	Title         string
	Operation     string
	OperationCode string
	Write         bool
	Input         json.RawMessage
	Status        string
	Output        json.RawMessage
	Error         string
	DurationMS    int64
	CreateTime    time.Time
	ResolveTime   *time.Time
	// Intent 写操作挂起前模型给出的一句执行说明（审批人看的依据）。
	Intent string
	// FullOutput 超过回灌上限时的完整输出（已脱敏；模型经 read_result 分页读取）。
	FullOutput json.RawMessage
	// AutoApproved 自主运行里按 Agent 定义的自动放行清单直接执行的写操作（没有经过人裁决）。
	AutoApproved bool
}

// Event 是 Agent 运行期推送给传输层的事件；Type 决定 Payload 形态。
type Event struct {
	Type    string
	Payload any
}

// 事件类型常量（与前端 SSE event 名一致）。
const (
	EventConversation        = "conversation"
	EventThinkingDelta       = "thinking_delta"
	EventTextDelta           = "text_delta"
	EventToolCall            = "tool_call"
	EventToolResult          = "tool_result"
	EventToolConfirmRequired = "tool_confirm_required"
	EventDone                = "done"
	EventError               = "error"
	// EventPlan 计划清单更新（载荷 PlanPayload）。
	EventPlan = "plan"
)

// ConversationPayload conversation 事件载荷。
type ConversationPayload struct {
	ID    string `json:"id"`
	Title string `json:"title"`
}

// DeltaPayload text_delta / thinking_delta 事件载荷。
type DeltaPayload struct {
	Text string `json:"text"`
}

// ToolCallPayload tool_call / tool_result / tool_confirm_required 事件载荷。
type ToolCallPayload struct {
	ID         string          `json:"id"`
	Tool       string          `json:"tool"`
	Title      string          `json:"title"`
	Write      bool            `json:"write"`
	Status     string          `json:"status"`
	Input      json.RawMessage `json:"input,omitempty"`
	Output     json.RawMessage `json:"output,omitempty"`
	Error      string          `json:"error,omitempty"`
	DurationMS int64           `json:"durationMs,omitempty"`
	// Intent 写操作的执行说明（挂起确认时给审批人看）。
	Intent string `json:"intent,omitempty"`
	// AutoApproved 按自动放行清单直接执行的写操作。
	AutoApproved bool `json:"autoApproved,omitempty"`
}

// DonePayload done 事件载荷。用量字段只在本轮确实有模型调用时非零（自主运行的宿主据此记账）。
type DonePayload struct {
	Status string `json:"status"`
	// Steps 本轮模型调用次数；PromptTokens / CompletionTokens 本轮用量（接口不回报时为 0）。
	Steps            int   `json:"steps,omitempty"`
	PromptTokens     int64 `json:"promptTokens,omitempty"`
	CompletionTokens int64 `json:"completionTokens,omitempty"`
	// Tainted 本轮结束时会话已读过外部数据（父运行据此继承子代理的污染标记）。
	Tainted bool `json:"tainted,omitempty"`
	// Untrusted 本轮结束时会话已读过用户内容（父运行据此继承子代理的标记；见 Conversation.Untrusted）。
	Untrusted bool `json:"untrusted,omitempty"`
	// TurnID 本轮的度量记录标识（客户端据此提交反馈）。
	TurnID string `json:"turnId,omitempty"`
	// Structured 按技能 schema 校验通过的结构化结论（自主运行）。
	Structured json.RawMessage `json:"structured,omitempty"`
	// Verification 结论核验结果（自主运行；nil = 没有核验）。
	Verification *Verification `json:"verification,omitempty"`
}

// ErrorPayload error 事件载荷。
type ErrorPayload struct {
	Reason  string `json:"reason"`
	Message string `json:"message"`
	// 失败前已经发生的用量（自主运行的宿主据此记账：失败的轮次同样消耗了模型）。
	Steps            int   `json:"steps,omitempty"`
	PromptTokens     int64 `json:"promptTokens,omitempty"`
	CompletionTokens int64 `json:"completionTokens,omitempty"`
}

// ConversationRepo 会话仓储接口（data 层实现）。
type ConversationRepo interface {
	Create(ctx context.Context, c *Conversation) error
	// Get 取本人会话；不存在/他人/已删除返回 ErrConversationNotFound。
	Get(ctx context.Context, id, userID string) (*Conversation, error)
	// List 本人会话，按最近活动倒序分页。
	List(ctx context.Context, userID string, page, pageSize int64) ([]*Conversation, int64, error)
	// Touch 刷新最近活动时间。
	Touch(ctx context.Context, id string, at time.Time) error
	// SoftDelete 软删本人会话；不存在返回 ErrConversationNotFound。
	SoftDelete(ctx context.Context, id, userID string, at time.Time) error
	// AcquireLease 条件更新抢占会话租约：空闲或租约已过期才成功（多实例互斥）。到期时间
	// 由数据库时钟计算（now() + ttl），与过期判定同源，不受实例间时钟偏差影响。
	AcquireLease(ctx context.Context, id, userID, token string, ttl time.Duration) (bool, error)
	// RenewLease 续租（属主校验：仅 token 匹配才延长）；返回是否仍持有。
	RenewLease(ctx context.Context, id, token string, ttl time.Duration) (bool, error)
	// ReleaseLease 释放本轮租约（属主校验：仅 token 匹配才清空）。
	ReleaseLease(ctx context.Context, id, token string) error
	// SaveSummary 写入上下文摘要与其覆盖到的 seq：只向前推进（已有摘要覆盖更远时不写、不报错）。在租约释放之后调用，
	// 并发的两次压缩谁覆盖得远谁生效，二者都是合法摘要。
	SaveSummary(ctx context.Context, id, summary string, upToSeq int32) error
	// MarkTainted 记下会话读过外部数据（幂等）。
	MarkTainted(ctx context.Context, id string) error
	// MarkUntrusted 记下会话读过用户内容（幂等；见 Conversation.Untrusted）。
	MarkUntrusted(ctx context.Context, id string) error
	// SavePlan 保存计划清单（nil = 清空）。
	SavePlan(ctx context.Context, id string, plan json.RawMessage) error
}

// ConversationPurger 已软删会话的物理清理（data 层实现；后台循环用）。
type ConversationPurger interface {
	// PurgeDeleted 删除软删超过 keep 的会话及其消息 / 工具调用，至多 limit 个会话；返回删除数。
	PurgeDeleted(ctx context.Context, keep time.Duration, limit int) (int, error)
}

// 已删除会话的保留期与每次清理的条数（用户误删可在保留期内由管理员恢复；自主运行的会话由 core 清运行记录时软删）。
const (
	ConversationPurgeRetention = 7 * 24 * time.Hour
	ConversationPurgeBatch     = 200
)

// MessageRepo 消息仓储接口（data 层实现）。
type MessageRepo interface {
	// Append 追加消息；Seq 由仓储按会话内 max(seq)+1 分配并回填。
	Append(ctx context.Context, m *Message) error
	// List 返回会话完整历史（seq 正序）；面向用户的历史查询使用。
	List(ctx context.Context, conversationID string) ([]*Message, error)
	// ListRecent 返回会话最近 limit 条消息（seq 正序）；构建模型上下文使用，
	// 避免每轮加载全量历史。截断点可能落在 assistant 调用块中间（首部出现
	// 无主 tool 消息），由 contextWindow 在发送侧丢弃。
	ListRecent(ctx context.Context, conversationID string, limit int) ([]*Message, error)
	// UpdateToolCalls 覆写一条 assistant 消息的 tool_calls（调用结束后把参数里的
	// 敏感值打码落库）；消息不存在视为成功。
	UpdateToolCalls(ctx context.Context, m *Message) error
}

// ToolCallRepo 工具调用审计仓储接口（data 层实现）。
type ToolCallRepo interface {
	Create(ctx context.Context, tc *ToolCall) error
	// ListActive 返回一轮运行需要的审计记录：待确认的，以及属于指定 assistant 消息的
	//（messageID 为空则只有待确认的）；按发起时间正序。不加载整个会话的历史记录。
	ListActive(ctx context.Context, conversationID, messageID string) ([]*ToolCall, error)
	// ListSince 返回会话内 since 及之后发起的审计记录（零值 = 全部），按发起时间正序。
	ListSince(ctx context.Context, conversationID string, since time.Time) ([]*ToolCall, error)
	// Transition 条件状态迁移（status=from 才更新为 to），返回是否命中；
	// 用于 pending → approved/rejected/cancelled 的幂等处理。
	Transition(ctx context.Context, id, conversationID, from, to string, at time.Time) (bool, error)
	// Finish 写入终态（status/output/error/duration/resolve_time，以及外置的完整输出）。
	Finish(ctx context.Context, tc *ToolCall) error
	// GetOutput 本会话内某条调用的完整输出（没有外置的返回 nil）。
	GetOutput(ctx context.Context, id, conversationID string) (json.RawMessage, error)
}

// ChatRequest 一次模型调用的输入。
type ChatRequest struct {
	System   string
	Messages []*Message
	Tools    []ToolSpec
	// Tier 模型档位：空 = 缺省模型；TierFast = 快速档（摘要、执行说明、子代理等）。data 层按配置选模型，未配置快速档时回落缺省。
	Tier string
}

// 模型档位。
const (
	// TierFast 快速档：摘要、执行说明、子代理、结论核验等不需要强推理的调用。
	TierFast = "fast"
	// TierStrong 强档：本轮出现吃力迹象后升级（见 escalate.go）；未配置时数据层回落缺省模型。
	TierStrong = "strong"
)

// Delta 模型流式增量。
type Delta struct {
	Text      string
	Reasoning string
}

// Completion 模型一次完整输出。
type Completion struct {
	Content      string
	Reasoning    string
	ToolCalls    []ToolCallRef
	FinishReason string
	// Model 实际使用的模型名（轮次度量用）；Fallback 这次调用改走了备用接入点。
	Model    string
	Fallback bool
	// PromptTokens / CompletionTokens 模型接口回报的用量；接口不回报时为 0。
	PromptTokens     int64
	CompletionTokens int64
}

// ChatModel 模型客户端接口（data 层以 OpenAI 兼容协议实现）。onDelta 返回
// 错误时中止流式读取。
type ChatModel interface {
	Stream(ctx context.Context, req ChatRequest, onDelta func(Delta) error) (*Completion, error)
}

// InvokeResult 一次回环接口调用的结果；err 仅表示传输层失败。
type InvokeResult struct {
	// StatusCode HTTP 状态码。
	StatusCode int
	// Body 响应体（2xx 为接口响应 JSON；非 2xx 为 kratos 错误 JSON）。
	Body json.RawMessage
	// Reason / Message 非 2xx 时解析自 kratos 错误体。
	Reason  string
	Message string
}

// ToolInvoker 回环执行器接口（data 层以 net/http 实现）：以 bearer 身份调用
// 本服务接口，权限由既有中间件判定。
type ToolInvoker interface {
	Invoke(ctx context.Context, spec ToolSpec, input json.RawMessage, bearer string) (*InvokeResult, error)
}

// PermissionSource 跨域窄接口：用户有效授权操作 code 并集（system 域
// AuthzUsecase 实现；超管返回空集，由 ActorDescriber.IsAdmin 直通）。
type PermissionSource interface {
	EffectiveOperations(ctx context.Context, userID string) ([]string, error)
}

// ActorDescriber 跨域窄接口：当前操作者的展示信息（system 域 UserUsecase 实现）。
type ActorDescriber interface {
	DescribeActor(ctx context.Context, userID string) (username, nickname string, isAdmin bool, err error)
}

// ChatContext 页内助手上下文：用户正在查看的对象。
type ChatContext struct {
	Type string
	ID   string
}

// ContextProvider 跨域窄接口：按对象类型描述页内上下文（校验读权限后返回拼进系统提示的文本
// 与所属模块名）；类型不支持返回错误。由持有该对象的业务域实现。
type ContextProvider interface {
	DescribeContext(ctx context.Context, userID, typ, id string) (module, text string, err error)
}

// SkillSummary 技能索引项：进入系统提示的只有名称与一句描述（渐进披露），正文经 load_skill 按需加载。
type SkillSummary struct {
	Name        string
	Title       string
	Description string
	// Tools 技能建议使用的工具名（只收窄模型的注意力，不放大权限）。
	Tools []string
	// Modules 加载技能时顺带加载的工具模块。
	Modules []string
}

// Skill 技能（含正文与版本）。
type Skill struct {
	SkillSummary
	Body    string
	Version int32
	// OutputSchema 自主运行加载该技能后结论须符合的 JSON Schema（空 = 自由文本）。
	OutputSchema json.RawMessage
}

// ErrSkillNotFound 技能不存在或已停用（内部哨兵：回灌模型的是文案，不下发客户端）。
var ErrSkillNotFound = stderrors.New("assistant: skill not found")

// SkillStore 技能来源（data 层读 core 管理的 agent_skill 表，带短时缓存）。取不到时调用方降级为「本轮没有技能」。
type SkillStore interface {
	// ListEnabled 全部启用的技能摘要，按名称升序。
	ListEnabled(ctx context.Context) ([]SkillSummary, error)
	// GetEnabled 按名取启用的技能（含正文）；不存在 / 停用返回 ErrSkillNotFound。
	GetEnabled(ctx context.Context, name string) (*Skill, error)
}

// MCPTools 远程 MCP 服务的工具来源与执行器（data 层实现）：按运行规格放行的服务名给出已批准工具的定义
// （Source=mcp、External），调用经数据面直连 MCP 服务。nil = 不提供 MCP 工具。
type MCPTools interface {
	// Tools 这些服务的已批准工具定义；取不到返回错误（调用方降级为没有 MCP 工具）。
	Tools(ctx context.Context, servers []string) ([]ToolSpec, error)
	// Invoke 调用一个 MCP 工具（bearer 无用，与 ToolInvoker 同签名以便互换）。
	Invoke(ctx context.Context, spec ToolSpec, input json.RawMessage, bearer string) (*InvokeResult, error)
}

// Metrics 运行期指标（server 层以 OTel → Prometheus 实现；nil 安全，经 noopMetrics 兜底）。标签只有固定枚举值。
type Metrics interface {
	// ModelStep 一次模型调用结束：用量（接口不回报时为 0）。
	ModelStep(ctx context.Context, promptTokens, completionTokens int64)
	// ToolOutcome 一次工具调用的终态（source：platform / mcp / builtin；status：ToolStatus*）。
	ToolOutcome(ctx context.Context, source, status string)
	// Compaction 一次上下文压缩的结果（summarized / failed / skipped）。
	Compaction(ctx context.Context, result string)
	// Guard 内核的一次护栏动作（kind 见 Guard*）。
	Guard(ctx context.Context, kind string)
}

// 护栏动作（Metrics.Guard 的 kind，固定枚举）。
const (
	// GuardArgInvalid 参数前置校验拦下；GuardRepeatBlocked 重复调用拦下。
	GuardArgInvalid    = "arg_invalid"
	GuardRepeatBlocked = "repeat_blocked"
	// GuardEscalated 升级到强档；GuardAutoApproved 写操作自动放行。
	GuardEscalated    = "escalated"
	GuardAutoApproved = "auto_approved"
	// GuardVerifyPassed / GuardVerifyFailed 结论核验通过 / 发现无出处的陈述。
	GuardVerifyPassed = "verify_passed"
	GuardVerifyFailed = "verify_failed"
)

// noopMetrics 未装配指标时的空实现。
type noopMetrics struct{}

func (noopMetrics) ModelStep(context.Context, int64, int64)     {}
func (noopMetrics) ToolOutcome(context.Context, string, string) {}
func (noopMetrics) Compaction(context.Context, string)          {}
func (noopMetrics) Guard(context.Context, string)               {}
