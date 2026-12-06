// Package biz 是智能体域（agent）的业务核心：技能（Skill）的管理。
//
// 技能是沉淀下来的处置手册 / 排查经验（Agent Skills 格式：名称 + 一句描述 + 正文 + 建议工具），是「知识」不是
// 「能力」：助手在系统提示里只看到名称与描述，模型判断需要时经内置工具 load_skill 取正文；正文作为工具结果进入
// 上下文，走与别的工具输出相同的审计 / 截断 / 脱敏。技能声明的建议工具只能收窄模型的注意力，不放大权限。
// 本域由 core 管理（api/agent/v1），AI 数据面只读 agent_skill 表。
package biz

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	agentv1 "github.com/lanyulei/reborn/backend/core/api/agent/v1"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"

	"github.com/go-kratos/kratos/v3/errors"
)

// 技能字段的上限（与表列宽 / proto 校验同口径，按字符计）。
const (
	maxSkillNameLen        = 64
	maxSkillTitleLen       = 64
	maxSkillDescriptionLen = 255
	maxSkillBodyLen        = 65536
	maxSkillTools          = 32
	maxSkillKeywordLen     = 64
)

// skillNamePattern 技能名：小写字母开头，只含小写字母 / 数字 / 下划线 / 连字符（与库表 CHECK 一致）。
var skillNamePattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{1,63}$`)

// toolNamePattern 工具名（模型侧 ^[a-zA-Z0-9_-]{1,64}$，与 kit/aicontract.ToolSpec.Name 同口径）。
var toolNamePattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

// 哨兵错误（reason 来自 api/agent/v1 错误码枚举）。
var (
	ErrSkillNotFound   = errors.NotFound(agentv1.ErrorReason_AGENT_SKILL_NOT_FOUND.String(), "skill not found")
	ErrSkillNameExists = errors.Conflict(agentv1.ErrorReason_AGENT_SKILL_NAME_EXISTS.String(), "skill name already exists")
)

// invalidf 技能不合法（400）。
func invalidf(format string, args ...any) error {
	return errors.BadRequest(agentv1.ErrorReason_AGENT_SKILL_INVALID.String(), fmt.Sprintf(format, args...))
}

// Skill 技能领域模型（DO）。
type Skill struct {
	ID          string
	Name        string
	Title       string
	Description string
	// Body 正文（Markdown）；列表查询不带。
	Body string
	// Tools 建议使用的工具名（升序去重）。
	Tools   []string
	Enabled bool
	// Version 正文或建议工具每次变化 +1。
	Version int32
	// OutputSchema 自主运行加载该技能后结论须符合的 JSON Schema（空 = 自由文本）。
	OutputSchema json.RawMessage
	// Modules 加载技能时顺带加载的工具模块（升序去重）。
	Modules []string
	// Source manual / distilled；OriginRunID 蒸馏来源的运行。
	Source      string
	OriginRunID string
	CreateUser  string
	UpdateUser  string
	CreateTime  time.Time
	UpdateTime  time.Time
	// UpdateUserName 最近修改人显示名（用例层经组织目录补齐；查不到为空）。
	UpdateUserName string
}

// SkillFilter 技能列表过滤条件；零值表示不过滤。
type SkillFilter struct {
	// Keyword 模糊匹配名称 / 标题 / 描述。
	Keyword string
	// Enabled 只看启用（true）/ 停用（false）的；nil = 全部。
	Enabled *bool
}

// SkillInput 新建技能的输入。
type SkillInput struct {
	Name        string
	Title       string
	Description string
	Body        string
	Tools       []string
	Enabled     bool
	// OutputSchema 结论 schema（JSON 文本；空 = 自由文本）；Modules 顺带加载的模块。
	OutputSchema string
	Modules      []string
	// Source / OriginRunID 仅蒸馏路径设置；接口创建的一律 manual。
	Source      string
	OriginRunID string
}

// SkillUpdate 技能更新：指针为 nil 表示不改。名称不可改。
type SkillUpdate struct {
	Title       *string
	Description *string
	Body        *string
	// Tools 非 nil 时整组替换建议工具（指向空切片 = 清空）。
	Tools *[]string
	// OutputSchema 非 nil 时替换（指向空串 = 清空）；Modules 非 nil 时整组替换。
	OutputSchema *string
	Modules      *[]string
}

// SkillMutation 用例层在锁定的当前行上算出的改动：Next 为改后的技能；BumpVersion 为是否版本 +1；
// Skip 表示没有任何变化、什么都不写。
type SkillMutation struct {
	Next        *Skill
	BumpVersion bool
	Skip        bool
}

// SkillReader 技能只读仓储。
type SkillReader interface {
	// Get 按 ID 取技能（含正文）；不存在或已删除返回 ErrSkillNotFound。
	Get(ctx context.Context, id string) (*Skill, error)
	// List 分页查询未删除的技能（不含正文），按名称升序；page 从 1 起。
	List(ctx context.Context, filter SkillFilter, page, pageSize int64) ([]*Skill, int64, error)
}

// SkillWriter 技能写仓储。
type SkillWriter interface {
	// Create 新建；名称已被占用返回 ErrSkillNameExists。
	Create(ctx context.Context, s *Skill) error
	// Mutate 锁行 → mutate 算改动 → 同一事务落库；不存在返回 ErrSkillNotFound。
	Mutate(ctx context.Context, id string, mutate func(current *Skill) (*SkillMutation, error)) error
	// SoftDelete 软删；不存在返回 ErrSkillNotFound。
	SoftDelete(ctx context.Context, id string) error
}

// SkillRepo 技能仓储（data 层实现）。
type SkillRepo interface {
	SkillReader
	SkillWriter
}

// ToolCatalog 跨域窄接口：工具目录（aiplane 域的 Catalog 实现）——校验技能 / Agent 声明的工具确实存在，
// 以及把机器账号的授权码换成工具名。
type ToolCatalog interface {
	HasTool(name string) bool
	NamesForCodes(codes []string) []string
	// AutoApprovable 该工具是否在目录里、且契约认定可以自动放行。
	AutoApprovable(name string) bool
	// AutoTools 目录里可以自动放行的写工具（按名称升序）。
	AutoTools() []AutoTool
}

// AutoTool 可登记为自动放行的写工具。
type AutoTool struct {
	Name  string
	Title string
}

// Directory 跨域窄接口：用户显示名（system 域的 DirectoryUsecase 实现）。
type Directory interface {
	UserNames(ctx context.Context, ids []string) (map[string]string, error)
}

// SkillUsecase 技能管理用例。
type SkillUsecase struct {
	repo  SkillRepo
	tools ToolCatalog
	dir   Directory
}

// NewSkillUsecase new a SkillUsecase。tools / dir 为 nil 时分别跳过建议工具校验与显示名补齐。
func NewSkillUsecase(repo SkillRepo, tools ToolCatalog, dir Directory) *SkillUsecase {
	return &SkillUsecase{repo: repo, tools: tools, dir: dir}
}

// Create 新建技能。
func (uc *SkillUsecase) Create(ctx context.Context, in SkillInput) (*Skill, error) {
	if !skillNamePattern.MatchString(in.Name) {
		return nil, invalidf("name must match %s", skillNamePattern.String())
	}
	if err := validateText("title", in.Title, 1, maxSkillTitleLen); err != nil {
		return nil, err
	}
	if err := validateText("description", in.Description, 1, maxSkillDescriptionLen); err != nil {
		return nil, err
	}
	if err := validateText("body", in.Body, 1, maxSkillBodyLen); err != nil {
		return nil, err
	}
	tools, err := uc.normalizeTools(in.Tools)
	if err != nil {
		return nil, err
	}
	schema, err := normalizeOutputSchema(in.OutputSchema)
	if err != nil {
		return nil, err
	}
	modules, err := normalizeModules(in.Modules)
	if err != nil {
		return nil, err
	}
	source := in.Source
	if source == "" {
		source = SkillSourceManual
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	now := time.Now()
	s := &Skill{
		ID: id, Name: in.Name, Title: strings.TrimSpace(in.Title), Description: strings.TrimSpace(in.Description),
		Body: in.Body, Tools: tools, Enabled: in.Enabled, Version: 1, CreateTime: now, UpdateTime: now,
		OutputSchema: schema, Modules: modules, Source: source, OriginRunID: in.OriginRunID,
	}
	if err := uc.repo.Create(ctx, s); err != nil {
		return nil, err
	}
	return uc.decorate(ctx, s)
}

// Update 更新技能：只改传入的字段；正文或建议工具变化时版本 +1；什么都没变不写。
func (uc *SkillUsecase) Update(ctx context.Context, id string, upd SkillUpdate) (*Skill, error) {
	if !idgen.IsUUIDFold(id) {
		return nil, ErrSkillNotFound
	}
	if upd.Title != nil {
		if err := validateText("title", *upd.Title, 1, maxSkillTitleLen); err != nil {
			return nil, err
		}
	}
	if upd.Description != nil {
		if err := validateText("description", *upd.Description, 1, maxSkillDescriptionLen); err != nil {
			return nil, err
		}
	}
	if upd.Body != nil {
		if err := validateText("body", *upd.Body, 1, maxSkillBodyLen); err != nil {
			return nil, err
		}
	}
	var (
		tools, modules []string
		schema         json.RawMessage
	)
	if upd.Tools != nil {
		var err error
		if tools, err = uc.normalizeTools(*upd.Tools); err != nil {
			return nil, err
		}
	}
	if upd.OutputSchema != nil {
		var err error
		if schema, err = normalizeOutputSchema(*upd.OutputSchema); err != nil {
			return nil, err
		}
	}
	if upd.Modules != nil {
		var err error
		if modules, err = normalizeModules(*upd.Modules); err != nil {
			return nil, err
		}
	}
	err := uc.repo.Mutate(ctx, id, func(current *Skill) (*SkillMutation, error) {
		next := *current
		next.Tools, next.Modules = slices.Clone(current.Tools), slices.Clone(current.Modules)
		if upd.Title != nil {
			next.Title = strings.TrimSpace(*upd.Title)
		}
		if upd.Description != nil {
			next.Description = strings.TrimSpace(*upd.Description)
		}
		if upd.Body != nil {
			next.Body = *upd.Body
		}
		if upd.Tools != nil {
			next.Tools = tools
		}
		if upd.OutputSchema != nil {
			next.OutputSchema = schema
		}
		if upd.Modules != nil {
			next.Modules = modules
		}
		bump := next.Body != current.Body || !slices.Equal(next.Tools, current.Tools) ||
			string(next.OutputSchema) != string(current.OutputSchema) || !slices.Equal(next.Modules, current.Modules)
		changed := bump || next.Title != current.Title || next.Description != current.Description
		return &SkillMutation{Next: &next, BumpVersion: bump, Skip: !changed}, nil
	})
	if err != nil {
		return nil, err
	}
	return uc.Get(ctx, id)
}

// SetEnabled 启停技能（状态没变不写）。
func (uc *SkillUsecase) SetEnabled(ctx context.Context, id string, enabled bool) (*Skill, error) {
	if !idgen.IsUUIDFold(id) {
		return nil, ErrSkillNotFound
	}
	err := uc.repo.Mutate(ctx, id, func(current *Skill) (*SkillMutation, error) {
		next := *current
		next.Enabled = enabled
		return &SkillMutation{Next: &next, Skip: current.Enabled == enabled}, nil
	})
	if err != nil {
		return nil, err
	}
	return uc.Get(ctx, id)
}

// Delete 软删技能。
func (uc *SkillUsecase) Delete(ctx context.Context, id string) error {
	if !idgen.IsUUIDFold(id) {
		return ErrSkillNotFound
	}
	return uc.repo.SoftDelete(ctx, id)
}

// Get 技能详情（含正文与修改人显示名）。
func (uc *SkillUsecase) Get(ctx context.Context, id string) (*Skill, error) {
	if !idgen.IsUUIDFold(id) {
		return nil, ErrSkillNotFound
	}
	s, err := uc.repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return uc.decorate(ctx, s)
}

// List 分页查询技能（不含正文）。
func (uc *SkillUsecase) List(ctx context.Context, filter SkillFilter, page, pageSize int64) ([]*Skill, int64, error) {
	filter.Keyword = strings.TrimSpace(filter.Keyword)
	if utf8.RuneCountInString(filter.Keyword) > maxSkillKeywordLen {
		return nil, 0, invalidf("keyword is too long")
	}
	page, pageSize = paging.Normalize(page, pageSize)
	items, total, err := uc.repo.List(ctx, filter, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	if err := uc.fillNames(ctx, items); err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

// normalizeTools 校验并规整建议工具名：格式、数量、去重、升序；目录可用时还要求工具确实存在。
func (uc *SkillUsecase) normalizeTools(tools []string) ([]string, error) {
	out := make([]string, 0, len(tools))
	for _, t := range tools {
		t = strings.TrimSpace(t)
		if !toolNamePattern.MatchString(t) {
			return nil, invalidf("tool name %q is invalid", t)
		}
		if uc.tools != nil && !uc.tools.HasTool(t) {
			return nil, invalidf("tool %q is not in the tool catalog", t)
		}
		out = append(out, t)
	}
	slices.Sort(out)
	out = slices.Compact(out)
	if len(out) > maxSkillTools {
		return nil, invalidf("at most %d tools", maxSkillTools)
	}
	return out, nil
}

// knownTools 只保留工具目录里存在的名字（没有目录时原样返回）；蒸馏等模型给出的名单用。
func (uc *SkillUsecase) knownTools(names []string) []string {
	out := make([]string, 0, len(names))
	for _, n := range names {
		n = strings.TrimSpace(n)
		if n == "" || (uc.tools != nil && !uc.tools.HasTool(n)) {
			continue
		}
		out = append(out, n)
	}
	return out
}

// 结论 schema 与模块名的约束。
const (
	maxSkillOutputSchemaBytes = 16 << 10
	maxSkillModules           = 8
)

var skillModulePattern = regexp.MustCompile(`^[a-z][a-z0-9_]{1,31}$`)

// normalizeOutputSchema 校验 JSON Schema 文本：合法 JSON 对象、不超过上限；空 = 不限定（返回 nil）。
func normalizeOutputSchema(raw string) (json.RawMessage, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	if len(raw) > maxSkillOutputSchemaBytes {
		return nil, invalidf("output_schema must be at most %d bytes", maxSkillOutputSchemaBytes)
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(raw), &obj); err != nil {
		return nil, invalidf("output_schema must be a JSON object: %v", err)
	}
	compact, err := json.Marshal(obj)
	if err != nil {
		return nil, invalidf("output_schema is invalid")
	}
	return compact, nil
}

// normalizeModules 模块名：小写标识符，升序去重，至多 maxSkillModules 个。
func normalizeModules(in []string) ([]string, error) {
	out := make([]string, 0, len(in))
	for _, m := range in {
		m = strings.TrimSpace(m)
		if !skillModulePattern.MatchString(m) {
			return nil, invalidf("module name %q is invalid", m)
		}
		out = append(out, m)
	}
	slices.Sort(out)
	out = slices.Compact(out)
	if len(out) > maxSkillModules {
		return nil, invalidf("at most %d modules", maxSkillModules)
	}
	return out, nil
}

// validateText 按字符数校验文本长度（去掉首尾空白后不得为空），技能域的错误码。
func validateText(field, value string, minLen, maxLen int) error {
	if msg := textProblem(field, value, minLen, maxLen); msg != "" {
		return invalidf("%s", msg)
	}
	return nil
}

// textProblem 文本长度问题的描述（空 = 合法）：其它域用各自的错误码包装它，不要把 Kratos 错误的 Error() 再当文案。
func textProblem(field, value string, minLen, maxLen int) string {
	n := utf8.RuneCountInString(value)
	if utf8.RuneCountInString(strings.TrimSpace(value)) < minLen {
		return field + " is required"
	}
	if n > maxLen {
		return fmt.Sprintf("%s must be at most %d characters", field, maxLen)
	}
	return ""
}

// decorate 补齐单个技能的修改人显示名。
func (uc *SkillUsecase) decorate(ctx context.Context, s *Skill) (*Skill, error) {
	if err := uc.fillNames(ctx, []*Skill{s}); err != nil {
		return nil, err
	}
	return s, nil
}

// fillNames 一次查询补齐这些技能的修改人显示名（没有组织目录或没有修改人时跳过）。
func (uc *SkillUsecase) fillNames(ctx context.Context, items []*Skill) error {
	if uc.dir == nil || len(items) == 0 {
		return nil
	}
	ids := make([]string, 0, len(items))
	for _, s := range items {
		if s.UpdateUser != "" {
			ids = append(ids, s.UpdateUser)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	slices.Sort(ids)
	names, err := uc.dir.UserNames(ctx, slices.Compact(ids))
	if err != nil {
		return err
	}
	for _, s := range items {
		s.UpdateUserName = names[s.UpdateUser]
	}
	return nil
}
