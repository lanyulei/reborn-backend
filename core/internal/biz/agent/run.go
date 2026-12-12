package biz

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	agentv1 "github.com/lanyulei/reborn/backend/core/api/agent/v1"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/deps"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/go-kratos/kratos/v3/errors"
)

// 运行队列：core 写入（触发）与管理（裁决 / 取消 / 查询），AI 数据面的 worker 领取执行。状态机：
// pending（待领取或处理中）→ waiting（写操作挂起等人）→ pending（裁决后续跑）→ succeeded / failed / cancelled。

// 运行状态（agent_run.status）。
const (
	RunPending   = "pending"
	RunWaiting   = "waiting"
	RunSucceeded = "succeeded"
	RunFailed    = "failed"
	RunCancelled = "cancelled"
)

// 哨兵错误。
var (
	ErrRunNotFound = errors.NotFound(agentv1.ErrorReason_AGENT_RUN_NOT_FOUND.String(), "run not found")
	ErrRunState    = errors.Conflict(agentv1.ErrorReason_AGENT_RUN_STATE.String(), "run is not in a state that allows this operation")
)

// 委托令牌的有效期在一轮运行上限之外多留的时间（收尾写入）；maxDecisionNoteLen 裁决备注的字符上限。
const (
	runTokenGrace      = 2 * time.Minute
	maxDecisionNoteLen = 2000
)

// Run 运行（DO）。
type Run struct {
	ID        string
	AgentID   string
	AgentName string
	TriggerID string
	Kind      string
	Status    string
	// Running pending 且被某实例持有（next_time 在将来）。
	Running        bool
	Prompt         string
	AnchorType     string
	AnchorID       string
	DedupKey       string
	ConversationID string
	// PendingTool waiting 时挂起的写操作（jsonb 原样）。
	PendingTool json.RawMessage
	// Decision 待执行的裁决（jsonb 原样）。
	Decision json.RawMessage
	Result   string
	// ResultJSON 按技能 schema 校验通过的结构化结论（jsonb 原样；空 = 没有）。
	ResultJSON json.RawMessage
	// VerifyStatus 结论核验（verified / unverified / skipped；空 = 没有核验）；VerifyIssues 找不到出处的陈述。
	VerifyStatus string
	VerifyIssues []string
	// NotifyAttempts 当前状态的通知已失败次数（通知循环用）。
	NotifyAttempts int32
	// RootRunID 跟进链的起点运行（空 = 本身就是起点）；FollowupSeq 第几次跟进（0 = 原始运行）。
	RootRunID   string
	FollowupSeq int32
	// ChainDepth 接力深度（0 = 不是由别的 Agent 触发）；SourceRunID 上游运行；InputTainted 任务输入带有不可信来源的内容。
	ChainDepth   int32
	SourceRunID  string
	InputTainted bool
	// InputUntrusted 任务输入里带有平台内用户可写的自由文本：由告警 / 工单 / 故障事件构造的提示、非绑定账号本人（且非超管）
	// 自定义的手动提示、上游运行（接力 / 跟进）读过这类内容。数据面据此开局即不自动放行写操作（一律交给人裁决）；比
	// InputTainted 轻，不影响读工具、写记忆与登记跟进。
	InputUntrusted bool
	// AnchorPosted 结论已写回关联对象。
	AnchorPosted     bool
	LastError        string
	Attempts         int32
	Steps            int32
	PromptTokens     int64
	CompletionTokens int64
	RequestedBy      string
	RequestedByName  string
	DecidedBy        string
	DecidedByName    string
	DecideTime       *time.Time
	CreateTime       time.Time
	UpdateTime       time.Time
	FinishTime       *time.Time
}

// PendingTool 挂起的写操作（agent_run.pending_tool 的结构，与数据面写入的一致）。
type PendingTool struct {
	ID     string          `json:"id"`
	Tool   string          `json:"tool"`
	Title  string          `json:"title"`
	Input  json.RawMessage `json:"input,omitempty"`
	Intent string          `json:"intent,omitempty"`
}

// RunFilter 列表过滤。
type RunFilter struct {
	AgentID string
	Status  string
}

// RunReader 运行只读仓储。
type RunReader interface {
	// Get 按 ID 取（带 Agent 名）；不存在返回 ErrRunNotFound。
	Get(ctx context.Context, id string) (*Run, error)
	// List 分页，按创建时间倒序。
	List(ctx context.Context, filter RunFilter, page, pageSize int64) ([]*Run, int64, error)
}

// RunWriter 运行写仓储（状态迁移都是条件更新，多实例安全）。
type RunWriter interface {
	// CreateTx 事务内入队：去重键冲突（同 Agent 下未结束的同键运行）不插入，返回 false。
	CreateTx(ctx context.Context, tx txrun.Tx, run *Run) (bool, error)
	// Create 入队（连接池）；去重同上。
	Create(ctx context.Context, run *Run) (bool, error)
	// Decide waiting 且挂起的工具调用标识一致时写入裁决（含备注）并回到 pending（next_time = now、领取计数清零）；否则返回 false。
	Decide(ctx context.Context, id string, decision aicontract.AgentRunDecision, userID string) (bool, error)
	// Cancel pending / waiting → cancelled；否则返回 false。
	Cancel(ctx context.Context, id string) (bool, error)
}

// RunPurger 结束运行的清理（后台循环）。
type RunPurger interface {
	// PurgeFinishedTx 事务内删除结束超过 keep 的运行，至多 limit 条（跳过被别的实例锁住的行）；返回删除数与这些运行
	// 承载的会话（没有会话的运行不列）。
	PurgeFinishedTx(ctx context.Context, tx txrun.Tx, keep time.Duration, limit int) (int, []string, error)
}

// Conversations 运行所承载的会话（assistant 域；组合根绑定）。运行只持有会话 ID，会话的读写归会话运行时。
type Conversations interface {
	// Owner 会话的归属用户（当时的机器账号）；会话不存在返回空串。
	Owner(ctx context.Context, conversationID string) (string, error)
	// DiscardTx 事务内回收这些会话（连同派生的子代理会话）。
	DiscardTx(ctx context.Context, tx txrun.Tx, conversationIDs []string) error
}

// RunRepo 运行仓储。
type RunRepo interface {
	RunReader
	RunWriter
	RunPurger
}

// 运行记录的保留期与每次清理的条数：结束的运行只有审计价值，会话消息本身另有保留；定时触发器一年能产生十万级行。
const (
	runRetention  = 90 * 24 * time.Hour
	runPurgeBatch = 1000
)

// Purge 后台循环：清理结束超过保留期的运行，并在同一事务里回收它们承载的会话——否则机器账号名下的会话只增不减
// （幂等；多实例并发时各删各锁到的行）。
func (uc *RunUsecase) Purge(ctx context.Context) (int, error) {
	var n int
	err := uc.d.Txs.WithinTx(ctx, func(tx txrun.Tx) error {
		purged, conversations, err := uc.d.Repo.PurgeFinishedTx(ctx, tx, runRetention, runPurgeBatch)
		if err != nil {
			return err
		}
		if err := uc.d.Conversations.DiscardTx(ctx, tx, conversations); err != nil {
			return err
		}
		n = purged
		return nil
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

// Authz 跨域窄接口：机器账号的有效授权操作码（system 域 AuthzUsecase）。
type Authz interface {
	EffectiveOperations(ctx context.Context, userID string) ([]string, error)
}

// Delegator 跨域窄接口：为机器账号签委托令牌（system 域 TokenSigner）；passwordStamp 是账号当前口令的指纹
// （AccountInfo.PasswordStamp），口令改写后令牌失效。
type Delegator interface {
	SignDelegated(userID, username, passwordStamp, conversationID string, now time.Time, ttl time.Duration) (string, error)
}

// McpScope 同域：机器账号可用的 MCP 服务名（McpUsecase.AllowedServers）。
type McpScope interface {
	AllowedServers(ctx context.Context, userID string) ([]string, error)
}

// RunMessages 跨服务窄接口：运行所在会话的消息（组合根以机器账号身份经 AI 网关取）。
type RunMessages interface {
	ListMessages(ctx context.Context, machineUserID, conversationID string) ([]RunMessage, error)
}

// RunMessage 会话里的一条展示消息。
type RunMessage struct {
	Role       string
	Content    string
	Reasoning  string
	ToolCalls  []RunToolCall
	CreateTime time.Time
}

// RunToolCall 会话里的一次工具调用。
type RunToolCall struct {
	ID       string
	ToolName string
	Title    string
	Status   string
	Input    string
	Output   string
	Error    string
	Write    bool
	Intent   string
	// AutoApproved 按自动放行清单直接执行的写操作。
	AutoApproved bool
	CreateTime   time.Time
}

// RunDeps RunUsecase 的依赖。
type RunDeps struct {
	Repo      RunRepo
	Defs      DefinitionReader
	Triggers  TriggerReader
	Accounts  AccountSource
	Authz     Authz
	Catalog   ToolCatalog
	Delegator Delegator
	Mcp       McpScope
	Messages  RunMessages
	Dir       Directory
	// Conversations 运行承载的会话（归属查询、随运行清理回收）；Txs 清理的事务边界。
	Conversations Conversations
	Txs           txrun.Manager
}

// RunUsecase 运行用例：发起 / 裁决 / 取消 / 查询，以及给数据面的运行规格。
type RunUsecase struct {
	d   *RunDeps
	now func() time.Time
}

// NewRunUsecase new a RunUsecase.
func NewRunUsecase(d *RunDeps) (*RunUsecase, error) {
	if err := deps.Require("agent run usecase", map[string]any{
		"Repo": d.Repo, "Defs": d.Defs, "Triggers": d.Triggers, "Accounts": d.Accounts,
		"Authz": d.Authz, "Catalog": d.Catalog, "Delegator": d.Delegator,
		"Conversations": d.Conversations, "Txs": d.Txs,
	}); err != nil {
		return nil, err
	}
	return &RunUsecase{d: d, now: time.Now}, nil
}

// Start 手动发起一次运行；prompt 为空取手动触发器的缺省提示。停用的 Agent 不能发起。
func (uc *RunUsecase) Start(ctx context.Context, userID, agentID, prompt string) (*Run, error) {
	if !idgen.IsUUIDFold(agentID) {
		return nil, ErrAgentNotFound
	}
	def, err := uc.d.Defs.Get(ctx, agentID)
	if err != nil {
		return nil, err
	}
	if !def.Enabled {
		return nil, agentInvalidf("agent %s is disabled", def.Name)
	}
	custom := strings.TrimSpace(prompt) != ""
	if !custom {
		if prompt, err = uc.d.Triggers.ManualPrompt(ctx, agentID); err != nil {
			return nil, err
		}
	}
	if err := validPrompt(prompt); err != nil {
		return nil, err
	}
	untrusted := false
	if custom {
		// 自定义提示等于让机器账号按发起人的话做事。发起人不是绑定账号本人、也不是超管时，这段提示按不可信输入对待：
		// 运行照常进行，只是写操作不再自动放行、一律等人裁决（裁决人又须自己有权做该操作，见 Decide）。用手动触发器的
		// 缺省提示（只有绑定账号本人或超管能改）发起的不受影响。
		if untrusted, err = uc.foreignRequester(ctx, userID, def.UserID); err != nil {
			return nil, err
		}
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	run := &Run{ID: id, AgentID: agentID, Kind: TriggerManual, Status: RunPending, Prompt: prompt, RequestedBy: userID, InputUntrusted: untrusted}
	if _, err := uc.d.Repo.Create(ctx, run); err != nil {
		return nil, err
	}
	return uc.Get(ctx, id)
}

// foreignRequester 发起人是不是「外人」：既不是 Agent 绑定的账号本人，也不是超管。
func (uc *RunUsecase) foreignRequester(ctx context.Context, userID, boundUserID string) (bool, error) {
	if strings.EqualFold(userID, boundUserID) {
		return false, nil
	}
	acc, err := uc.d.Accounts.Describe(ctx, userID)
	if err != nil {
		return false, err
	}
	return acc == nil || !acc.IsAdmin, nil
}

// Decide 对挂起的写操作裁决：须 waiting 且工具调用标识一致。
func (uc *RunUsecase) Decide(ctx context.Context, userID, runID, toolCallID string, approved bool, note string) (*Run, error) {
	if !idgen.IsUUIDFold(runID) {
		return nil, ErrRunNotFound
	}
	if !idgen.IsUUIDFold(toolCallID) {
		return nil, agentInvalidf("tool_call_id must be a uuid")
	}
	note = strings.TrimSpace(note)
	if utf8.RuneCountInString(note) > maxDecisionNoteLen {
		return nil, agentInvalidf("note must be at most %d characters", maxDecisionNoteLen)
	}
	if approved {
		// 批准 = 让机器账号把这个写操作做出去：裁决人自己得有权做它。拒绝只是不让它发生，不需要。
		if err := uc.checkApprover(ctx, userID, runID, toolCallID); err != nil {
			return nil, err
		}
	}
	ok, err := uc.d.Repo.Decide(ctx, runID, aicontract.AgentRunDecision{ToolCallID: toolCallID, Approved: approved, Note: note}, userID)
	if err != nil {
		return nil, err
	}
	if !ok {
		if _, err := uc.d.Repo.Get(ctx, runID); err != nil {
			return nil, err
		}
		return nil, ErrRunState
	}
	return uc.Get(ctx, runID)
}

// checkApprover 批准挂起的写操作之前，核对裁决人对该操作本身具备权限——否则「能进运行页面」就等于「能借机器账号做
// 任何它能做的事」。口径与工具可用性一致：
//   - 超管直通；
//   - 平台工具：裁决人的有效授权 ∩ 工具目录里有这个工具（与数据面给交互式对话算可用工具是同一个换算）；
//   - MCP 工具（mcp__<服务>__<工具>）：该服务在裁决人的可用范围内（启用 + 角色范围）；
//   - 换算不出来的（工具已下线、不认识的来源）：不放行——这类调用批准了数据面也不会执行，只能拒绝或取消运行。
//
// 运行不在 waiting、或挂起的不是这个调用时不在这里判（返回 nil），交给后面的条件更新给出 409，口径不变。
// 核对与落库之间挂起的调用不会被换成别的：条件更新仍要求 pending_tool 的标识一致。
func (uc *RunUsecase) checkApprover(ctx context.Context, userID, runID, toolCallID string) error {
	run, err := uc.d.Repo.Get(ctx, runID)
	if err != nil {
		return err
	}
	if run.Status != RunWaiting || len(run.PendingTool) == 0 {
		return nil
	}
	var pt PendingTool
	if err := json.Unmarshal(run.PendingTool, &pt); err != nil || pt.ID != toolCallID {
		return nil
	}
	acc, err := uc.d.Accounts.Describe(ctx, userID)
	if err != nil {
		return err
	}
	if acc != nil && acc.IsAdmin {
		return nil
	}
	if strings.HasPrefix(pt.Tool, aicontract.MCPToolPrefix) {
		if uc.d.Mcp == nil {
			return errDecideForbidden(pt.Tool)
		}
		servers, err := uc.d.Mcp.AllowedServers(ctx, userID)
		if err != nil {
			return err
		}
		for _, s := range servers {
			if strings.HasPrefix(pt.Tool, aicontract.MCPToolPrefix+s+aicontract.MCPToolSeparator) {
				return nil
			}
		}
		return errDecideForbidden(pt.Tool)
	}
	codes, err := uc.d.Authz.EffectiveOperations(ctx, userID)
	if err != nil {
		return err
	}
	if pt.Tool == "" || !slices.Contains(uc.d.Catalog.NamesForCodes(codes), pt.Tool) {
		return errDecideForbidden(pt.Tool)
	}
	return nil
}

// reasonRunDecideForbidden 裁决人对被批准的操作没有权限（403）。
const reasonRunDecideForbidden = "AGENT_RUN_DECIDE_FORBIDDEN"

// errDecideForbidden 无权批准该操作。
func errDecideForbidden(tool string) error {
	return errors.Forbidden(reasonRunDecideForbidden,
		"you do not have permission to perform "+tool+" yourself, so you cannot approve it; reject it or ask someone who has the permission")
}

// Cancel 取消未结束的运行。
func (uc *RunUsecase) Cancel(ctx context.Context, runID string) (*Run, error) {
	if !idgen.IsUUIDFold(runID) {
		return nil, ErrRunNotFound
	}
	ok, err := uc.d.Repo.Cancel(ctx, runID)
	if err != nil {
		return nil, err
	}
	if !ok {
		if _, err := uc.d.Repo.Get(ctx, runID); err != nil {
			return nil, err
		}
		return nil, ErrRunState
	}
	return uc.Get(ctx, runID)
}

// Get 详情。
func (uc *RunUsecase) Get(ctx context.Context, runID string) (*Run, error) {
	if !idgen.IsUUIDFold(runID) {
		return nil, ErrRunNotFound
	}
	run, err := uc.d.Repo.Get(ctx, runID)
	if err != nil {
		return nil, err
	}
	if err := uc.fillNames(ctx, []*Run{run}); err != nil {
		return nil, err
	}
	return run, nil
}

// List 分页。
func (uc *RunUsecase) List(ctx context.Context, filter RunFilter, page, pageSize int64) ([]*Run, int64, error) {
	if filter.AgentID != "" && !idgen.IsUUIDFold(filter.AgentID) {
		return nil, 0, agentInvalidf("agent_id must be a uuid")
	}
	page, pageSize = paging.Normalize(page, pageSize)
	items, total, err := uc.d.Repo.List(ctx, filter, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	if err := uc.fillNames(ctx, items); err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

// Messages 运行所在会话的消息（以会话归属的机器账号身份向数据面取：换过机器账号、Agent 已删除都仍能看历史运行）。
// 还没有会话（未开始）返回空。
func (uc *RunUsecase) Messages(ctx context.Context, runID string) ([]RunMessage, error) {
	if !idgen.IsUUIDFold(runID) {
		return nil, ErrRunNotFound
	}
	run, err := uc.d.Repo.Get(ctx, runID)
	if err != nil {
		return nil, err
	}
	if run.ConversationID == "" || uc.d.Messages == nil {
		return []RunMessage{}, nil
	}
	userID, err := uc.d.Conversations.Owner(ctx, run.ConversationID)
	if err != nil {
		return nil, err
	}
	if userID == "" {
		return nil, ErrRunNotFound
	}
	return uc.d.Messages.ListMessages(ctx, userID, run.ConversationID)
}

// Spec 给数据面的运行规格（内部接口）：运行须是 pending；机器账号须可用；工具 = 账号授权 ∩ 目录 ∩ 定义白名单；
// MCP = 账号可用 ∩ 定义白名单；委托令牌有效期覆盖一轮运行。
func (uc *RunUsecase) Spec(ctx context.Context, runID string) (*aicontract.AgentRunSpecResponse, error) {
	if !idgen.IsUUIDFold(runID) {
		return nil, ErrRunNotFound
	}
	run, err := uc.d.Repo.Get(ctx, runID)
	if err != nil {
		return nil, err
	}
	if run.Status != RunPending {
		return nil, ErrRunState
	}
	def, err := uc.d.Defs.Get(ctx, run.AgentID)
	if err != nil {
		return nil, err
	}
	if !def.Enabled {
		return nil, agentInvalidf("agent %s is disabled", def.Name)
	}
	acc, err := uc.d.Accounts.Describe(ctx, def.UserID)
	if err != nil {
		return nil, err
	}
	if acc == nil || !acc.Enabled || acc.IsAdmin {
		return nil, agentInvalidf("machine account of agent %s is unavailable", def.Name)
	}
	codes, err := uc.d.Authz.EffectiveOperations(ctx, def.UserID)
	if err != nil {
		return nil, err
	}
	allowed := uc.d.Catalog.NamesForCodes(codes)
	spec := aicontract.RunSpec{
		WritePolicy: def.WritePolicy, Skills: def.Skills, MaxSteps: int(def.MaxSteps), Instructions: def.Instructions, AgentID: def.ID,
		RunID: run.ID, StrongSteps: int(def.StrongSteps), Tainted: run.InputTainted, Untrusted: run.InputUntrusted,
	}
	if def.MaxFollowups > 0 {
		// 跟进链上的位置：数据面据此决定还提不提供登记跟进的工具（到了最后一次不再提供）。
		root := run.RootRunID
		if root == "" {
			root = run.ID
		}
		spec.Followup = &aicontract.FollowupSpec{Seq: int(run.FollowupSeq), Max: int(def.MaxFollowups), RootRunID: root}
	}
	if run.AnchorType != "" && run.AnchorID != "" {
		spec.Anchor = run.AnchorType + ":" + run.AnchorID
	}
	if len(def.Tools) > 0 {
		spec.Tools = def.Tools
	}
	// 自动放行清单下发前再过一遍：仍在白名单内、账号仍有权、目录里仍是可放行的操作（定义保存之后三者都可能变）。
	for _, name := range def.AutoTools {
		if slices.Contains(def.Tools, name) && slices.Contains(allowed, name) && uc.d.Catalog.AutoApprovable(name) {
			spec.AutoApprove = append(spec.AutoApprove, name)
		}
	}
	if len(def.MCPServers) > 0 && uc.d.Mcp != nil {
		mine, err := uc.d.Mcp.AllowedServers(ctx, def.UserID)
		if err != nil {
			return nil, err
		}
		for _, s := range def.MCPServers {
			for _, m := range mine {
				if m == s {
					spec.MCPServers = append(spec.MCPServers, s)
					break
				}
			}
		}
	}
	timeout := time.Duration(def.RunTimeoutSeconds) * time.Second
	// 委托令牌带签发时的口令指纹：机器账号的口令在运行期间被重置，数据面的回环调用随之被拒（运行在下一次工具调用时失败）。
	token, err := uc.d.Delegator.SignDelegated(def.UserID, acc.Username, acc.PasswordStamp, run.ConversationID, uc.now(), timeout+runTokenGrace)
	if err != nil {
		return nil, err
	}
	out := &aicontract.AgentRunSpecResponse{
		UserID: def.UserID, Actor: aicontract.Actor{Username: acc.Username, Nickname: acc.Nickname}, Delegated: token,
		AllowedTools: allowed, Spec: spec, Prompt: run.Prompt, ConversationID: run.ConversationID,
		TimeoutSeconds: int(def.RunTimeoutSeconds), DailyTokenBudget: def.DailyTokenBudget, AgentID: def.ID,
	}
	if len(run.Decision) > 0 {
		var d aicontract.AgentRunDecision
		if err := json.Unmarshal(run.Decision, &d); err == nil && d.ToolCallID != "" {
			out.Decision = &d
		}
	}
	return out, nil
}

// fillNames 补齐发起人 / 裁决人显示名。
func (uc *RunUsecase) fillNames(ctx context.Context, items []*Run) error {
	if uc.d.Dir == nil || len(items) == 0 {
		return nil
	}
	ids := make([]string, 0, 2*len(items))
	for _, r := range items {
		if r.RequestedBy != "" {
			ids = append(ids, r.RequestedBy)
		}
		if r.DecidedBy != "" {
			ids = append(ids, r.DecidedBy)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	names, err := uc.d.Dir.UserNames(ctx, dedupe(ids))
	if err != nil {
		return err
	}
	for _, r := range items {
		r.RequestedByName = names[r.RequestedBy]
		r.DecidedByName = names[r.DecidedBy]
	}
	return nil
}

// dedupe 升序去重。
func dedupe(in []string) []string {
	out := make([]string, 0, len(in))
	seen := make(map[string]struct{}, len(in))
	for _, s := range in {
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}
