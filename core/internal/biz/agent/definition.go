package biz

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	agentv1 "github.com/lanyulei/reborn/backend/core/api/agent/v1"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/deps"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/operator"
	"github.com/lanyulei/reborn/backend/kit/paging"

	"github.com/go-kratos/kratos/v3/errors"
)

// Agent 定义：以某个机器账号的身份自主运行的助手配置。权限来自机器账号的角色；定义里的工具 / 技能 / MCP 白名单
// 只收窄、不放大；写操作缺省 propose（挂起等人裁决），一期没有自动通过。

// Agent 定义字段上限。
const (
	maxAgentNameLen         = 64
	maxAgentTitleLen        = 64
	maxAgentDescriptionLen  = 255
	maxAgentInstructionsLen = 16384
	maxAgentTools           = 256
	maxAgentSkills          = 64
	maxAgentMCPServers      = 32
	defaultAgentMaxSteps    = 20
	maxAgentMaxSteps        = 100
	defaultAgentTimeout     = 600
	minAgentTimeout         = 30
	maxAgentTimeout         = 3600
)

// agentNamePattern Agent 名（与库表 CHECK 一致）。
var agentNamePattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{1,63}$`)

// 哨兵错误。
var (
	ErrAgentNotFound   = errors.NotFound(agentv1.ErrorReason_AGENT_NOT_FOUND.String(), "agent not found")
	ErrAgentNameExists = errors.Conflict(agentv1.ErrorReason_AGENT_NAME_EXISTS.String(), "agent name already exists")
)

// agentInvalidf Agent 定义 / 触发器不合法（400）。
func agentInvalidf(format string, args ...any) error {
	return errors.BadRequest(agentv1.ErrorReason_AGENT_INVALID.String(), fmt.Sprintf(format, args...))
}

// Definition Agent 定义（DO）。
type Definition struct {
	ID           string
	Name         string
	Title        string
	Description  string
	Instructions string
	// UserID 机器账号；UserName 其显示名（用例层补齐）。
	UserID   string
	UserName string
	// Tools 工具白名单（升序去重）；空 = 账号能用的全部。
	Tools []string
	// Skills 技能白名单；nil = 全部启用的技能，空切片 = 不提供。
	Skills []string
	// MCPServers MCP 服务白名单；空 = 不提供。
	MCPServers []string
	// AutoTools 自动放行的写工具（升序去重）：须在 Tools 内、且契约认定可自动放行；空 = 全部写操作等人裁决。
	AutoTools []string
	// NotifyUserIDs 运行通知的收件人；NotifyEvents 要通知的运行状态（NotifyOn*）。
	NotifyUserIDs []string
	NotifyEvents  []string
	// NotifyUserNames 通知对象的显示名（与 NotifyUserIDs 一一对应；用例层补齐）。
	NotifyUserNames []string
	// MaxFollowups 一条跟进链最多跟进几次（0 = 不允许登记跟进）；PostResult 运行成功后把结论写回关联对象；
	// StrongSteps 一次运行里强档模型的步数预算（0 = 取数据面配置，-1 = 不升级）。
	MaxFollowups      int32
	PostResult        bool
	StrongSteps       int32
	WritePolicy       string
	MaxSteps          int32
	RunTimeoutSeconds int32
	DailyTokenBudget  int64
	Enabled           bool
	// Triggers 触发器（详情带）。
	Triggers       []Trigger
	CreateUser     string
	UpdateUser     string
	CreateTime     time.Time
	UpdateTime     time.Time
	UpdateUserName string
}

// RestrictSkills 是否限定了技能白名单。
func (d *Definition) RestrictSkills() bool { return d.Skills != nil }

// DefinitionFilter 列表过滤。
type DefinitionFilter struct {
	Keyword string
	Enabled *bool
}

// DefinitionInput 新建输入。Skills 为 nil = 不限定。
type DefinitionInput struct {
	Name              string
	Title             string
	Description       string
	Instructions      string
	UserID            string
	Tools             []string
	Skills            []string
	RestrictSkills    bool
	MCPServers        []string
	WritePolicy       string
	MaxSteps          int32
	RunTimeoutSeconds int32
	DailyTokenBudget  int64
	AutoTools         []string
	NotifyUserIDs     []string
	// NotifyEvents nil = 取缺省（待裁决、失败）；空切片 = 都不通知。
	NotifyEvents []string
	MaxFollowups int32
	PostResult   bool
	StrongSteps  int32
}

// DefinitionUpdate 更新：指针为 nil 表示不改。Skills 非 nil 时按 RestrictSkills 整组替换（RestrictSkills 为 false 清除白名单）。
type DefinitionUpdate struct {
	Title             *string
	Description       *string
	Instructions      *string
	UserID            *string
	Tools             *[]string
	Skills            *[]string
	RestrictSkills    *bool
	MCPServers        *[]string
	WritePolicy       *string
	MaxSteps          *int32
	RunTimeoutSeconds *int32
	DailyTokenBudget  *int64
	AutoTools         *[]string
	NotifyUserIDs     *[]string
	NotifyEvents      *[]string
	MaxFollowups      *int32
	PostResult        *bool
	StrongSteps       *int32
}

// 运行通知的状态（Definition.NotifyEvents；与运行状态同名）。
const (
	NotifyOnWaiting   = RunWaiting
	NotifyOnFailed    = RunFailed
	NotifyOnSucceeded = RunSucceeded
)

// Agent 定义的通知与自动放行上限。
const (
	maxAgentAutoTools   = 32
	maxAgentNotifyUsers = 20
)

// defaultNotifyEvents 缺省通知：有写操作待裁决、运行失败。
func defaultNotifyEvents() []string { return []string{NotifyOnFailed, NotifyOnWaiting} }

// DefinitionMutation 用例层在锁定的当前行上算出的改动。
type DefinitionMutation struct {
	Next *Definition
	Skip bool
}

// DefinitionReader Agent 定义只读仓储。
type DefinitionReader interface {
	// Get 按 ID 取定义（含触发器）；不存在或已删除返回 ErrAgentNotFound。
	Get(ctx context.Context, id string) (*Definition, error)
	// List 分页（不含触发器），按名称升序。
	List(ctx context.Context, filter DefinitionFilter, page, pageSize int64) ([]*Definition, int64, error)
}

// DefinitionWriter Agent 定义写仓储。
type DefinitionWriter interface {
	// Create 新建；名称已被占用返回 ErrAgentNameExists。
	Create(ctx context.Context, d *Definition) error
	// Mutate 锁行 → 用例层算改动 → 同一事务落库；不存在返回 ErrAgentNotFound。
	Mutate(ctx context.Context, id string, mutate func(current *Definition) (*DefinitionMutation, error)) error
	// SoftDelete 软删，同一事务停用全部触发器、取消未结束的运行；不存在返回 ErrAgentNotFound。
	SoftDelete(ctx context.Context, id string) error
}

// DefinitionRepo Agent 定义仓储。
type DefinitionRepo interface {
	DefinitionReader
	DefinitionWriter
}

// AccountSource 跨域窄接口：机器账号的存在性、启用状态与是否超管（system 域）。不存在返回 (nil, nil)。
type AccountSource interface {
	Describe(ctx context.Context, id string) (*AccountInfo, error)
}

// AccountInfo 账号描述。
type AccountInfo struct {
	Username string
	Nickname string
	Enabled  bool
	IsAdmin  bool
	// PasswordStamp 当前口令的指纹（system 域 PasswordStamp）：写进运行的委托令牌，口令改写后令牌失效。
	PasswordStamp string
}

// McpServerNames 同域的 MCP 服务名查询（McpUsecase 实现）：校验白名单里的服务确实存在。
type McpServerNames interface {
	ServerNames(ctx context.Context) ([]string, error)
}

// DefinitionDeps DefinitionUsecase 的依赖。
type DefinitionDeps struct {
	Repo     DefinitionRepo
	Accounts AccountSource
	Tools    ToolCatalog
	Mcp      McpServerNames
	Dir      Directory
}

// DefinitionUsecase Agent 定义用例。
type DefinitionUsecase struct {
	d *DefinitionDeps
}

// NewDefinitionUsecase new a DefinitionUsecase（必填：Repo / Accounts）。
func NewDefinitionUsecase(d *DefinitionDeps) (*DefinitionUsecase, error) {
	if err := deps.Require("agent definition usecase", map[string]any{"Repo": d.Repo, "Accounts": d.Accounts}); err != nil {
		return nil, err
	}
	return &DefinitionUsecase{d: d}, nil
}

// Create 新建 Agent 定义（缺省停用）。
func (uc *DefinitionUsecase) Create(ctx context.Context, in DefinitionInput) (*Definition, error) {
	if !agentNamePattern.MatchString(in.Name) {
		return nil, agentInvalidf("name must match %s", agentNamePattern.String())
	}
	d := &Definition{
		Name: in.Name, Title: strings.TrimSpace(in.Title), Description: strings.TrimSpace(in.Description), Instructions: in.Instructions,
		UserID: strings.ToLower(strings.TrimSpace(in.UserID)), WritePolicy: in.WritePolicy, MaxSteps: in.MaxSteps,
		RunTimeoutSeconds: in.RunTimeoutSeconds, DailyTokenBudget: in.DailyTokenBudget,
		MaxFollowups: in.MaxFollowups, PostResult: in.PostResult, StrongSteps: in.StrongSteps,
	}
	var err error
	if d.Tools, err = uc.normalizeTools(in.Tools); err != nil {
		return nil, err
	}
	if in.RestrictSkills {
		if d.Skills, err = normalizeSkillNames(in.Skills); err != nil {
			return nil, err
		}
	}
	if d.MCPServers, err = uc.normalizeMCPServers(ctx, in.MCPServers); err != nil {
		return nil, err
	}
	if d.AutoTools, err = normalizeNames("auto tool", in.AutoTools, toolNamePattern, maxAgentAutoTools); err != nil {
		return nil, err
	}
	if d.NotifyUserIDs, err = normalizeUserIDs(in.NotifyUserIDs); err != nil {
		return nil, err
	}
	if in.NotifyEvents == nil {
		d.NotifyEvents = defaultNotifyEvents()
	} else if d.NotifyEvents, err = normalizeNotifyEvents(in.NotifyEvents); err != nil {
		return nil, err
	}
	if err := uc.validate(ctx, d); err != nil {
		return nil, err
	}
	if err := uc.checkBinder(ctx, d.UserID); err != nil {
		return nil, err
	}
	if d.ID, err = idgen.NewID(); err != nil {
		return nil, err
	}
	now := time.Now()
	d.CreateTime, d.UpdateTime = now, now
	if err := uc.d.Repo.Create(ctx, d); err != nil {
		return nil, err
	}
	return uc.Get(ctx, d.ID)
}

// Update 更新 Agent 定义。
func (uc *DefinitionUsecase) Update(ctx context.Context, id string, upd DefinitionUpdate) (*Definition, error) {
	if !idgen.IsUUIDFold(id) {
		return nil, ErrAgentNotFound
	}
	var (
		tools, skills, servers           []string
		autoTools, notifyUsers, notifyOn []string
		err                              error
	)
	if upd.AutoTools != nil {
		if autoTools, err = normalizeNames("auto tool", *upd.AutoTools, toolNamePattern, maxAgentAutoTools); err != nil {
			return nil, err
		}
	}
	if upd.NotifyUserIDs != nil {
		if notifyUsers, err = normalizeUserIDs(*upd.NotifyUserIDs); err != nil {
			return nil, err
		}
	}
	if upd.NotifyEvents != nil {
		if notifyOn, err = normalizeNotifyEvents(*upd.NotifyEvents); err != nil {
			return nil, err
		}
	}
	if upd.Tools != nil {
		if tools, err = uc.normalizeTools(*upd.Tools); err != nil {
			return nil, err
		}
	}
	if upd.Skills != nil {
		if skills, err = normalizeSkillNames(*upd.Skills); err != nil {
			return nil, err
		}
	}
	if upd.MCPServers != nil {
		if servers, err = uc.normalizeMCPServers(ctx, *upd.MCPServers); err != nil {
			return nil, err
		}
	}
	err = uc.d.Repo.Mutate(ctx, id, func(current *Definition) (*DefinitionMutation, error) {
		next := *current
		next.Tools, next.Skills, next.MCPServers = slices.Clone(current.Tools), slices.Clone(current.Skills), slices.Clone(current.MCPServers)
		next.AutoTools, next.NotifyUserIDs, next.NotifyEvents = slices.Clone(current.AutoTools), slices.Clone(current.NotifyUserIDs), slices.Clone(current.NotifyEvents)
		if upd.AutoTools != nil {
			next.AutoTools = autoTools
		}
		if upd.NotifyUserIDs != nil {
			next.NotifyUserIDs = notifyUsers
		}
		if upd.NotifyEvents != nil {
			next.NotifyEvents = notifyOn
		}
		if upd.Title != nil {
			next.Title = strings.TrimSpace(*upd.Title)
		}
		if upd.Description != nil {
			next.Description = strings.TrimSpace(*upd.Description)
		}
		if upd.Instructions != nil {
			next.Instructions = *upd.Instructions
		}
		if upd.UserID != nil {
			next.UserID = strings.ToLower(strings.TrimSpace(*upd.UserID))
			if next.UserID != current.UserID && current.Enabled {
				// 机器账号是运行的身份：挂起中的运行会以旧账号的会话续跑，换账号必然失败。先停用（取消 / 排空运行）再换。
				return nil, agentInvalidf("disable the agent before changing its machine account")
			}
			if next.UserID != current.UserID {
				if err := uc.checkBinder(ctx, next.UserID); err != nil {
					return nil, err
				}
			}
		}
		if upd.Tools != nil {
			next.Tools = tools
		}
		if upd.RestrictSkills != nil && !*upd.RestrictSkills {
			next.Skills = nil
		} else if upd.Skills != nil {
			next.Skills = skills
		}
		if upd.MCPServers != nil {
			next.MCPServers = servers
		}
		if upd.WritePolicy != nil {
			next.WritePolicy = *upd.WritePolicy
		}
		if upd.MaxSteps != nil {
			next.MaxSteps = *upd.MaxSteps
		}
		if upd.RunTimeoutSeconds != nil {
			next.RunTimeoutSeconds = *upd.RunTimeoutSeconds
		}
		if upd.DailyTokenBudget != nil {
			next.DailyTokenBudget = *upd.DailyTokenBudget
		}
		if upd.MaxFollowups != nil {
			next.MaxFollowups = *upd.MaxFollowups
		}
		if upd.PostResult != nil {
			next.PostResult = *upd.PostResult
		}
		if upd.StrongSteps != nil {
			next.StrongSteps = *upd.StrongSteps
		}
		if err := uc.validate(ctx, &next); err != nil {
			return nil, err
		}
		if next.UserID == current.UserID && delegationChanged(current, &next) {
			// 没换账号、但改了「这个账号替人做什么」：与换绑同一个口径（换了账号的上面已经核过）。
			if err := uc.checkBinder(ctx, next.UserID); err != nil {
				return nil, err
			}
		}
		changed := next.Title != current.Title || next.Description != current.Description || next.Instructions != current.Instructions ||
			next.UserID != current.UserID || !slices.Equal(next.Tools, current.Tools) || !sameSkills(next.Skills, current.Skills) ||
			!slices.Equal(next.MCPServers, current.MCPServers) || next.WritePolicy != current.WritePolicy || next.MaxSteps != current.MaxSteps ||
			next.RunTimeoutSeconds != current.RunTimeoutSeconds || next.DailyTokenBudget != current.DailyTokenBudget ||
			!slices.Equal(next.AutoTools, current.AutoTools) || !slices.Equal(next.NotifyUserIDs, current.NotifyUserIDs) ||
			!slices.Equal(next.NotifyEvents, current.NotifyEvents) ||
			next.MaxFollowups != current.MaxFollowups || next.PostResult != current.PostResult || next.StrongSteps != current.StrongSteps
		return &DefinitionMutation{Next: &next, Skip: !changed}, nil
	})
	if err != nil {
		return nil, err
	}
	return uc.Get(ctx, id)
}

// sameSkills nil 与空切片不同（不限定 vs 不提供）。
func sameSkills(a, b []string) bool {
	if (a == nil) != (b == nil) {
		return false
	}
	return slices.Equal(a, b)
}

// SetEnabled 启停。
func (uc *DefinitionUsecase) SetEnabled(ctx context.Context, id string, enabled bool) (*Definition, error) {
	if !idgen.IsUUIDFold(id) {
		return nil, ErrAgentNotFound
	}
	err := uc.d.Repo.Mutate(ctx, id, func(current *Definition) (*DefinitionMutation, error) {
		if enabled {
			// 启用时再核一次机器账号（可能在停用期间被禁用或删除）。
			if err := uc.checkAccount(ctx, current.UserID); err != nil {
				return nil, err
			}
		}
		next := *current
		next.Enabled = enabled
		return &DefinitionMutation{Next: &next, Skip: current.Enabled == enabled}, nil
	})
	if err != nil {
		return nil, err
	}
	return uc.Get(ctx, id)
}

// Delete 软删（触发器停用、未结束的运行取消）。
func (uc *DefinitionUsecase) Delete(ctx context.Context, id string) error {
	if !idgen.IsUUIDFold(id) {
		return ErrAgentNotFound
	}
	return uc.d.Repo.SoftDelete(ctx, id)
}

// Get 详情（含触发器与显示名）。
func (uc *DefinitionUsecase) Get(ctx context.Context, id string) (*Definition, error) {
	if !idgen.IsUUIDFold(id) {
		return nil, ErrAgentNotFound
	}
	d, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := uc.fillNames(ctx, []*Definition{d}); err != nil {
		return nil, err
	}
	uc.fillSourceAgents(ctx, d.Triggers)
	return d, nil
}

// fillSourceAgents 给接力触发器补上上游 Agent 的名字（上游已删除的留空；只是展示信息，取不到不报错）。
func (uc *DefinitionUsecase) fillSourceAgents(ctx context.Context, triggers []Trigger) {
	names := map[string]string{}
	for i := range triggers {
		id := triggers[i].SourceAgentID
		if id == "" {
			continue
		}
		name, seen := names[id]
		if !seen {
			if src, err := uc.d.Repo.Get(ctx, id); err == nil {
				name = src.Title
			}
			names[id] = name
		}
		triggers[i].SourceAgentName = name
	}
}

// List 分页。
func (uc *DefinitionUsecase) List(ctx context.Context, filter DefinitionFilter, page, pageSize int64) ([]*Definition, int64, error) {
	filter.Keyword = strings.TrimSpace(filter.Keyword)
	if utf8.RuneCountInString(filter.Keyword) > maxSkillKeywordLen {
		return nil, 0, agentInvalidf("keyword is too long")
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

// validate 文本长度、策略、步数 / 时限缺省与范围、机器账号。
func (uc *DefinitionUsecase) validate(ctx context.Context, d *Definition) error {
	if msg := textProblem("title", d.Title, 1, maxAgentTitleLen); msg != "" {
		return agentInvalidf("%s", msg)
	}
	if utf8.RuneCountInString(d.Description) > maxAgentDescriptionLen {
		return agentInvalidf("description must be at most %d characters", maxAgentDescriptionLen)
	}
	if utf8.RuneCountInString(d.Instructions) > maxAgentInstructionsLen || len(d.Instructions) > aicontract.MaxInstructionsBytes*4 {
		return agentInvalidf("instructions must be at most %d characters", maxAgentInstructionsLen)
	}
	switch d.WritePolicy {
	case "":
		d.WritePolicy = aicontract.WritePolicyPropose
	case aicontract.WritePolicyPropose, aicontract.WritePolicyDeny:
	default:
		return agentInvalidf("write_policy must be propose or deny")
	}
	if d.MaxSteps == 0 {
		d.MaxSteps = defaultAgentMaxSteps
	}
	if d.MaxSteps < 1 || d.MaxSteps > maxAgentMaxSteps {
		return agentInvalidf("max_steps must be within 1..%d", maxAgentMaxSteps)
	}
	if d.RunTimeoutSeconds == 0 {
		d.RunTimeoutSeconds = defaultAgentTimeout
	}
	if d.RunTimeoutSeconds < minAgentTimeout || d.RunTimeoutSeconds > maxAgentTimeout {
		return agentInvalidf("run_timeout_seconds must be within %d..%d", minAgentTimeout, maxAgentTimeout)
	}
	if d.DailyTokenBudget < 0 {
		return agentInvalidf("daily_token_budget must be >= 0")
	}
	if d.MaxFollowups < 0 || d.MaxFollowups > aicontract.FollowupMaxPerChain {
		return agentInvalidf("max_followups must be within 0..%d", aicontract.FollowupMaxPerChain)
	}
	if d.StrongSteps < -1 || d.StrongSteps > maxAgentMaxSteps {
		return agentInvalidf("strong_steps must be within -1..%d", maxAgentMaxSteps)
	}
	if err := uc.checkAutoTools(d); err != nil {
		return err
	}
	return uc.checkAccount(ctx, d.UserID)
}

// checkAutoTools 自动放行清单的三条约束：写操作策略得是 propose（只读的 Agent 没有写操作可放行）；每个工具都在该 Agent 的
// 工具白名单内（白名单为空 = 账号能用的全部，不允许在此基础上自动放行——放行范围必须是显式圈过的）；每个工具都是契约
// 点名的低风险操作（kit/aicontract.AutoApprovable，目录不可用时退到只按点名清单判）。
func (uc *DefinitionUsecase) checkAutoTools(d *Definition) error {
	if len(d.AutoTools) == 0 {
		return nil
	}
	if d.WritePolicy != aicontract.WritePolicyPropose {
		return agentInvalidf("auto_tools requires write_policy propose")
	}
	if len(d.Tools) == 0 {
		return agentInvalidf("auto_tools requires an explicit tools whitelist")
	}
	for _, name := range d.AutoTools {
		if !slices.Contains(d.Tools, name) {
			return agentInvalidf("auto tool %q is not in the tools whitelist", name)
		}
		if !uc.autoApprovable(name) {
			return agentInvalidf("tool %q cannot be auto-approved: only low-risk additive operations are eligible", name)
		}
	}
	return nil
}

// autoApprovable 一个工具名能否登记为自动放行。
func (uc *DefinitionUsecase) autoApprovable(name string) bool {
	if uc.d.Tools != nil {
		return uc.d.Tools.AutoApprovable(name)
	}
	return slices.Contains(aicontract.AutoApprovableTools(), name)
}

// AutoToolOptions 可登记为自动放行的写工具（表单可选项）。
func (uc *DefinitionUsecase) AutoToolOptions() []AutoTool {
	if uc.d.Tools == nil {
		return nil
	}
	return uc.d.Tools.AutoTools()
}

// normalizeNames 名字清单：格式、去重排序、上限。
func normalizeNames(what string, names []string, pattern *regexp.Regexp, limit int) ([]string, error) {
	out := make([]string, 0, len(names))
	for _, n := range names {
		n = strings.TrimSpace(n)
		if !pattern.MatchString(n) {
			return nil, agentInvalidf("%s name %q is invalid", what, n)
		}
		out = append(out, n)
	}
	slices.Sort(out)
	out = slices.Compact(out)
	if len(out) > limit {
		return nil, agentInvalidf("at most %d %ss", limit, what)
	}
	return out, nil
}

// normalizeUserIDs 通知收件人：UUID、小写、去重排序、上限（存在性不校验：停用 / 删除的账号由通知域在投递时跳过）。
func normalizeUserIDs(ids []string) ([]string, error) {
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		id = strings.ToLower(strings.TrimSpace(id))
		if !idgen.IsUUIDFold(id) {
			return nil, agentInvalidf("notify user id %q is not a uuid", id)
		}
		out = append(out, id)
	}
	slices.Sort(out)
	out = slices.Compact(out)
	if len(out) > maxAgentNotifyUsers {
		return nil, agentInvalidf("at most %d notify users", maxAgentNotifyUsers)
	}
	return out, nil
}

// normalizeNotifyEvents 要通知的运行状态：只认 waiting / failed / succeeded，去重排序。
func normalizeNotifyEvents(events []string) ([]string, error) {
	out := make([]string, 0, len(events))
	for _, e := range events {
		switch e {
		case NotifyOnWaiting, NotifyOnFailed, NotifyOnSucceeded:
			out = append(out, e)
		default:
			return nil, agentInvalidf("notify event %q is invalid", e)
		}
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}

// checkBinder 谁能把 Agent 绑到某个账号上：运行以该账号的权限调工具，绑定等于取得它的权限。账号没有「机器账号」
// 标记，任何非超管用户都能被填进来——所以只有超管能绑定别人的账号，其余操作者只能绑定自己的账号（不产生越权）。
// 没有操作者的上下文（非请求路径）不限制。
//
// 同一个口径也用在「不换账号、但改变它替人做什么」的修改上（任务说明、工具 / 技能 / MCP 白名单、自动放行清单、写操作
// 策略，以及触发器的新建与修改）：否则有编辑权限的人不必换绑，改一句任务说明就能借别人的账号做事。
func (uc *DefinitionUsecase) checkBinder(ctx context.Context, userID string) error {
	return checkBinder(ctx, uc.d.Accounts, userID)
}

// checkBinder 见 DefinitionUsecase.checkBinder（定义与触发器两个用例共用）。
func checkBinder(ctx context.Context, accounts AccountSource, userID string) error {
	op := strings.ToLower(operator.FromContext(ctx))
	if op == "" || op == userID {
		return nil
	}
	acc, err := accounts.Describe(ctx, op)
	if err != nil {
		return err
	}
	if acc == nil || !acc.IsAdmin {
		return agentInvalidf("only a super administrator can bind an agent to another user's account or change what an agent bound to another user's account does (instructions, tools, skills, MCP servers, auto-approve list, write policy, triggers); use an agent bound to your own account instead")
	}
	return nil
}

// delegationChanged 这次修改有没有改变「机器账号替人做什么」：任务说明、工具 / 技能 / MCP 白名单、自动放行清单、写操作策略。
// 标题、说明、通知、步数 / 时限 / 预算、跟进次数这些运行参数不算。在 validate 之后比较（缺省值已补齐）。
func delegationChanged(current, next *Definition) bool {
	return next.Instructions != current.Instructions || !slices.Equal(next.Tools, current.Tools) || !sameSkills(next.Skills, current.Skills) ||
		!slices.Equal(next.MCPServers, current.MCPServers) || !slices.Equal(next.AutoTools, current.AutoTools) || next.WritePolicy != current.WritePolicy
}

// checkAccount 机器账号必须存在、可用且不是超管（超管账号会让 Agent 拿到全部权限，与「只收窄」的口径相悖）。
func (uc *DefinitionUsecase) checkAccount(ctx context.Context, userID string) error {
	if !idgen.IsUUIDFold(userID) {
		return agentInvalidf("user_id must be a uuid")
	}
	acc, err := uc.d.Accounts.Describe(ctx, userID)
	if err != nil {
		return err
	}
	switch {
	case acc == nil:
		return agentInvalidf("machine account %s does not exist", userID)
	case !acc.Enabled:
		return agentInvalidf("machine account %s is disabled", acc.Username)
	case acc.IsAdmin:
		return agentInvalidf("machine account %s is a super administrator; use a role-scoped account", acc.Username)
	}
	return nil
}

// normalizeTools 工具白名单：格式、存在性（目录可用时）、去重排序、上限。
func (uc *DefinitionUsecase) normalizeTools(tools []string) ([]string, error) {
	out := make([]string, 0, len(tools))
	for _, t := range tools {
		t = strings.TrimSpace(t)
		if !toolNamePattern.MatchString(t) {
			return nil, agentInvalidf("tool name %q is invalid", t)
		}
		// MCP 工具不在平台目录里（由 MCP 白名单控制），其余必须在目录内。
		if uc.d.Tools != nil && !strings.HasPrefix(t, aicontract.MCPToolPrefix) && !uc.d.Tools.HasTool(t) {
			return nil, agentInvalidf("tool %q is not in the tool catalog", t)
		}
		out = append(out, t)
	}
	slices.Sort(out)
	out = slices.Compact(out)
	if len(out) > maxAgentTools {
		return nil, agentInvalidf("at most %d tools", maxAgentTools)
	}
	return out, nil
}

// normalizeSkillNames 技能白名单（存在性不校验：技能可以后建；不存在的名字在运行时只是不出现）。
func normalizeSkillNames(names []string) ([]string, error) {
	out := make([]string, 0, len(names))
	for _, n := range names {
		n = strings.TrimSpace(n)
		if !skillNamePattern.MatchString(n) {
			return nil, agentInvalidf("skill name %q is invalid", n)
		}
		out = append(out, n)
	}
	slices.Sort(out)
	out = slices.Compact(out)
	if len(out) > maxAgentSkills {
		return nil, agentInvalidf("at most %d skills", maxAgentSkills)
	}
	return out, nil
}

// normalizeMCPServers MCP 白名单：格式、存在性（登记过的服务名）、去重排序、上限。
func (uc *DefinitionUsecase) normalizeMCPServers(ctx context.Context, names []string) ([]string, error) {
	out := make([]string, 0, len(names))
	for _, n := range names {
		n = strings.TrimSpace(n)
		if !mcpNamePattern.MatchString(n) {
			return nil, agentInvalidf("mcp server name %q is invalid", n)
		}
		out = append(out, n)
	}
	slices.Sort(out)
	out = slices.Compact(out)
	if len(out) > maxAgentMCPServers {
		return nil, agentInvalidf("at most %d mcp servers", maxAgentMCPServers)
	}
	if len(out) > 0 && uc.d.Mcp != nil {
		known, err := uc.d.Mcp.ServerNames(ctx)
		if err != nil {
			return nil, err
		}
		for _, n := range out {
			if !slices.Contains(known, n) {
				return nil, agentInvalidf("mcp server %q is not registered", n)
			}
		}
	}
	return out, nil
}

// fillNames 补齐机器账号与修改人显示名。
func (uc *DefinitionUsecase) fillNames(ctx context.Context, items []*Definition) error {
	if uc.d.Dir == nil || len(items) == 0 {
		return nil
	}
	ids := make([]string, 0, 2*len(items))
	for _, d := range items {
		ids = append(ids, d.UserID)
		if d.UpdateUser != "" {
			ids = append(ids, d.UpdateUser)
		}
		ids = append(ids, d.NotifyUserIDs...)
	}
	slices.Sort(ids)
	names, err := uc.d.Dir.UserNames(ctx, slices.Compact(ids))
	if err != nil {
		return err
	}
	for _, d := range items {
		d.UserName = names[d.UserID]
		d.UpdateUserName = names[d.UpdateUser]
		d.NotifyUserNames = make([]string, len(d.NotifyUserIDs))
		for i, id := range d.NotifyUserIDs {
			d.NotifyUserNames[i] = names[id]
		}
	}
	return nil
}
