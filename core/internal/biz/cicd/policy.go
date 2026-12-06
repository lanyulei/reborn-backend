package biz

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"
)

// ---------------------------------------------------------------------------
// 策略（§8.3）：预置规则 + 参数；范围 global → project → env_class 下级只能收紧；豁免限时留档；audit 试运行。
// 判定入口 Evaluate 被运行创建（必含步骤 / 镜像白名单 / 自动部署范围）、版本登记（质量门禁）与发布解析
// （来源限制 / 发布窗口 / 回滚审批）调用；功能开关 FeaturePolicy 关闭时一律放行。
// ---------------------------------------------------------------------------

// Policy 交付策略。
type Policy struct {
	ID          string
	Name        string
	Kind        string
	Scope       string
	ProjectID   string
	ProjectName string
	EnvClass    string
	Params      map[string]any
	Mode        string
	Enabled     bool
	Description string
	// Blocked30d / Audited30d / Exempted30d 近 30 天命中；ActiveExemptions 有效豁免数（用例填充）。
	Blocked30d       int64
	Audited30d       int64
	Exempted30d      int64
	ActiveExemptions int32
	Version          int32
	CreateTime       time.Time
	UpdateTime       time.Time
	UpdateUser       string
	UpdateUserName   string
}

// PolicyInput 新建 / 编辑策略的入参。
type PolicyInput struct {
	Name        string
	Kind        string
	Scope       string
	ProjectID   string
	EnvClass    string
	Params      map[string]any
	Mode        string
	Enabled     bool
	Description string
}

// PolicyFilter 策略列表过滤。
type PolicyFilter struct {
	Kind      string
	Scope     string
	ProjectID string
	Keyword   string
	Enabled   *bool
	// VisibleProjectIDs 非 nil 时 project 范围的策略只返回这些项目的（global / env_class 不受限）；nil = 不限（超管）。
	VisibleProjectIDs []string
}

// PolicyExemption 策略豁免。
type PolicyExemption struct {
	ID             string
	PolicyID       string
	PolicyName     string
	PolicyKind     string
	ProjectID      string
	ProjectName    string
	AppID          string
	AppName        string
	PipelineID     string
	PipelineName   string
	Reason         string
	ExpireTime     time.Time
	Revoked        bool
	CreateUser     string
	CreateUserName string
	CreateTime     time.Time
	RevokeUser     string
	RevokeUserName string
	RevokeTime     *time.Time
}

// Active 报告豁免此刻是否有效。
func (e *PolicyExemption) Active(now time.Time) bool { return !e.Revoked && e.ExpireTime.After(now) }

// ExemptionInput 新建豁免的入参。
type ExemptionInput struct {
	PolicyID   string
	ProjectID  string
	AppID      string
	PipelineID string
	Reason     string
	ExpireTime time.Time
}

// ExemptionFilter 豁免列表过滤。
type ExemptionFilter struct {
	PolicyID   string
	ProjectID  string
	ActiveOnly bool
}

// PolicyHit 一次策略命中。
type PolicyHit struct {
	ID           string
	PolicyID     string
	PolicyName   string
	ProjectID    string
	ProjectName  string
	AppID        string
	AppName      string
	PipelineID   string
	PipelineName string
	RunID        string
	ReleaseID    string
	Result       string
	Message      string
	Actor        string
	ActorName    string
	CreateTime   time.Time
}

// HitFilter 命中列表过滤。
type HitFilter struct {
	PolicyID  string
	ProjectID string
	Result    string
}

// PolicyCount 一条策略的命中计数。
type PolicyCount struct {
	PolicyID   string
	PolicyName string
	Kind       string
	Mode       string
	Blocked    int64
	Audited    int64
	Exempted   int64
}

// PolicyTrendPoint 某一天的命中情况。
type PolicyTrendPoint struct {
	Day      string
	Blocked  int64
	Audited  int64
	Exempted int64
}

// PolicyStats 策略统计。
type PolicyStats struct {
	Policies         []*PolicyCount
	Trend            []PolicyTrendPoint
	Blocked          int64
	Audited          int64
	Exempted         int64
	ActiveExemptions int32
	FeatureEnabled   bool
}

// PolicyRepo 策略。
type PolicyRepo interface {
	List(ctx context.Context, filter PolicyFilter, page, pageSize int64) ([]*Policy, int64, error)
	// Get 不存在返回 ErrPolicyNotFound。
	Get(ctx context.Context, id string) (*Policy, error)
	Create(ctx context.Context, p *Policy, actor string) error
	Update(ctx context.Context, p *Policy, expectVersion int32, actor string) error
	Delete(ctx context.Context, id, actor string) error
	// Applicable 启用的、作用于该项目 / 环境类别的策略：global 全部 + project 命中 + env_class 命中（envClass 为空不取 env_class 范围）。
	Applicable(ctx context.Context, projectID, envClass string) ([]*Policy, error)
	// Enabled 全部启用的策略（统计用）。
	Enabled(ctx context.Context) ([]*Policy, error)
}

// ExemptionRepo 策略豁免。
type ExemptionRepo interface {
	List(ctx context.Context, filter ExemptionFilter, page, pageSize int64) ([]*PolicyExemption, int64, error)
	// Get 不存在返回 ErrExemptionNotFound。
	Get(ctx context.Context, id string) (*PolicyExemption, error)
	Create(ctx context.Context, e *PolicyExemption) error
	// Revoke 撤销；不存在或已撤销返回 ErrExemptionNotFound。
	Revoke(ctx context.Context, id, actor string) error
	// Active 这些策略此刻有效、且范围覆盖 (projectID, appID, pipelineID) 的豁免（空范围列视为覆盖全部）。
	Active(ctx context.Context, policyIDs []string, projectID, appID, pipelineID string) ([]*PolicyExemption, error)
	// ActiveCounts 各策略此刻有效的豁免数。
	ActiveCounts(ctx context.Context) (map[string]int32, error)
}

// PolicyHitRepo 命中记录。
type PolicyHitRepo interface {
	Create(ctx context.Context, hits []*PolicyHit) error
	List(ctx context.Context, filter HitFilter, page, pageSize int64) ([]*PolicyHit, int64, error)
	// Counts since 以来各策略的命中计数（projectID 非空只统计该项目）。
	Counts(ctx context.Context, projectID string, since time.Time) (map[string]*PolicyCount, error)
	// Trend since 以来按天的命中趋势。
	Trend(ctx context.Context, projectID string, since time.Time) ([]PolicyTrendPoint, error)
}

// PolicyDeps 策略用例的依赖。
type PolicyDeps struct {
	Repo       PolicyRepo
	Exemptions ExemptionRepo
	Hits       PolicyHitRepo
	Projects   ProjectRepo
	Apps       ApplicationRepo
	Pipelines  PipelineRepo
	Envs       EnvironmentRepo
	Settings   SettingRepo
	Scopes     *ScopeUsecase
	Dir        Directory
	Clock      Clock
	Log        *slog.Logger
}

// PolicyUsecase 策略：管理（CRUD / 豁免 / 命中 / 统计）与判定（Evaluate）。
type PolicyUsecase struct {
	d PolicyDeps
}

// NewPolicyUsecase new a PolicyUsecase.
func NewPolicyUsecase(d PolicyDeps) *PolicyUsecase {
	if d.Clock == nil {
		d.Clock = time.Now
	}
	if d.Log == nil {
		d.Log = slog.Default()
	}
	return &PolicyUsecase{d: d}
}

// maxExemptionDays 豁免最长时限。
const maxExemptionDays = 90

// ---------------------------------------------------------------------------
// 策略管理
// ---------------------------------------------------------------------------

// requireScope 按策略范围判权：project 范围须持有该项目的管理档位；global / env_class 由接口权限（中间件）把关。
func (uc *PolicyUsecase) requireScope(ctx context.Context, userID, scope, projectID string) error {
	if scope != cc.PolicyScopeProject {
		return nil
	}
	_, err := uc.d.Scopes.Require(ctx, userID, projectID, cc.LevelAdmin)
	return err
}

// normalize 规整并校验入参。
func (in *PolicyInput) normalize() error {
	in.Name = strings.TrimSpace(in.Name)
	in.Description = strings.TrimSpace(in.Description)
	in.ProjectID = strings.TrimSpace(in.ProjectID)
	in.EnvClass = strings.TrimSpace(in.EnvClass)
	if in.Mode == "" {
		in.Mode = cc.PolicyModeEnforce
	}
	switch {
	case in.Name == "" || len([]rune(in.Name)) > 64:
		return detail(ErrPolicyInvalid, "name must be 1-64 characters")
	case !cc.ValidPolicyKind(in.Kind):
		return detail(ErrPolicyInvalid, "unknown policy kind %q", in.Kind)
	case in.Mode != cc.PolicyModeEnforce && in.Mode != cc.PolicyModeAudit:
		return detail(ErrPolicyInvalid, "mode must be enforce or audit")
	case len([]rune(in.Description)) > 255:
		return detail(ErrPolicyInvalid, "description is too long")
	}
	switch in.Scope {
	case cc.PolicyScopeGlobal:
		in.ProjectID, in.EnvClass = "", ""
	case cc.PolicyScopeProject:
		if !idgen.IsUUID(in.ProjectID) {
			return detail(ErrPolicyInvalid, "project_id is required for a project-scoped policy")
		}
		in.EnvClass = ""
	case cc.PolicyScopeEnvClass:
		if !cc.ValidEnvClass(in.EnvClass) {
			return detail(ErrPolicyInvalid, "env_class must be one of dev / test / staging / prod")
		}
		in.ProjectID = ""
	default:
		return detail(ErrPolicyInvalid, "scope must be global, project or env_class")
	}
	if _, err := parsePolicyParams(in.Kind, in.Params); err != nil {
		return detail(ErrPolicyInvalid, "%s", err.Error())
	}
	if in.Params == nil {
		in.Params = map[string]any{}
	}
	return nil
}

// List 分页查询策略（project_id 过滤须有该项目查看档）。
func (uc *PolicyUsecase) List(ctx context.Context, userID string, filter PolicyFilter, page, pageSize int64) ([]*Policy, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	if filter.ProjectID != "" {
		if _, err := uc.d.Scopes.Require(ctx, userID, filter.ProjectID, cc.LevelView); err != nil {
			return nil, 0, err
		}
	} else {
		// 不指定项目：非超管只能看到自己有档位的项目的 project 范围策略；global / env_class 策略对所有人可见。
		access, err := uc.d.Scopes.Resolve(ctx, userID)
		if err != nil {
			return nil, 0, err
		}
		filter.VisibleProjectIDs, _ = VisibleProjectIDs(access, "")
	}
	filter.Keyword = strings.TrimSpace(filter.Keyword)
	items, total, err := uc.d.Repo.List(ctx, filter, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	uc.fill(ctx, items)
	return items, total, nil
}

// Get 策略详情：project 范围的策略须对该项目有查看档（否则视为不存在）。
func (uc *PolicyUsecase) Get(ctx context.Context, userID, id string) (*Policy, error) {
	p, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if p.Scope == cc.PolicyScopeProject && p.ProjectID != "" {
		if _, err := uc.d.Scopes.Require(ctx, userID, p.ProjectID, cc.LevelView); err != nil {
			if errorsIs(err, ErrProjectNotFound) {
				return nil, ErrPolicyNotFound
			}
			return nil, err
		}
	}
	uc.fill(ctx, []*Policy{p})
	return p, nil
}

// fill 填项目名、更新人、近 30 天命中与有效豁免数。
func (uc *PolicyUsecase) fill(ctx context.Context, items []*Policy) {
	if len(items) == 0 {
		return
	}
	var projects, users []string
	for _, p := range items {
		if p.ProjectID != "" {
			projects = append(projects, p.ProjectID)
		}
		if p.UpdateUser != "" {
			users = append(users, p.UpdateUser)
		}
	}
	projectNames, _ := uc.d.Projects.Names(ctx, projects)
	userNames, _ := uc.d.Dir.UserNames(ctx, users)
	counts, _ := uc.d.Hits.Counts(ctx, "", uc.d.Clock().AddDate(0, 0, -30))
	active, _ := uc.d.Exemptions.ActiveCounts(ctx)
	for _, p := range items {
		p.ProjectName = projectNames[p.ProjectID]
		p.UpdateUserName = userNames[p.UpdateUser]
		if c := counts[p.ID]; c != nil {
			p.Blocked30d, p.Audited30d, p.Exempted30d = c.Blocked, c.Audited, c.Exempted
		}
		p.ActiveExemptions = active[p.ID]
	}
}

// Create 新建策略。
func (uc *PolicyUsecase) Create(ctx context.Context, userID string, in PolicyInput) (*Policy, error) {
	if err := in.normalize(); err != nil {
		return nil, err
	}
	if err := uc.requireScope(ctx, userID, in.Scope, in.ProjectID); err != nil {
		return nil, err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	p := &Policy{
		ID: id, Name: in.Name, Kind: in.Kind, Scope: in.Scope, ProjectID: in.ProjectID, EnvClass: in.EnvClass, Params: in.Params,
		Mode: in.Mode, Enabled: in.Enabled, Description: in.Description,
	}
	if err := uc.d.Repo.Create(ctx, p, userID); err != nil {
		return nil, err
	}
	return uc.Get(ctx, userID, id)
}

// Update 编辑策略（类型与范围不可改）。
func (uc *PolicyUsecase) Update(ctx context.Context, userID, id string, in PolicyInput, version int32) (*Policy, error) {
	cur, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := uc.requireScope(ctx, userID, cur.Scope, cur.ProjectID); err != nil {
		return nil, err
	}
	in.Kind, in.Scope, in.ProjectID, in.EnvClass = cur.Kind, cur.Scope, cur.ProjectID, cur.EnvClass
	if err := in.normalize(); err != nil {
		return nil, err
	}
	p := &Policy{
		ID: id, Name: in.Name, Kind: cur.Kind, Scope: cur.Scope, ProjectID: cur.ProjectID, EnvClass: cur.EnvClass, Params: in.Params,
		Mode: in.Mode, Enabled: in.Enabled, Description: in.Description,
	}
	if err := uc.d.Repo.Update(ctx, p, version, userID); err != nil {
		return nil, err
	}
	return uc.Get(ctx, userID, id)
}

// Delete 删除策略（软删；命中记录保留）。
func (uc *PolicyUsecase) Delete(ctx context.Context, userID, id string) error {
	cur, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return err
	}
	if err := uc.requireScope(ctx, userID, cur.Scope, cur.ProjectID); err != nil {
		return err
	}
	return uc.d.Repo.Delete(ctx, id, userID)
}

// ---------------------------------------------------------------------------
// 豁免
// ---------------------------------------------------------------------------

// ListExemptions 查询豁免。
func (uc *PolicyUsecase) ListExemptions(ctx context.Context, userID string, filter ExemptionFilter, page, pageSize int64) ([]*PolicyExemption, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	if filter.ProjectID != "" {
		if _, err := uc.d.Scopes.Require(ctx, userID, filter.ProjectID, cc.LevelView); err != nil {
			return nil, 0, err
		}
	}
	items, total, err := uc.d.Exemptions.List(ctx, filter, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	uc.fillExemptions(ctx, items)
	return items, total, nil
}

func (uc *PolicyUsecase) fillExemptions(ctx context.Context, items []*PolicyExemption) {
	if len(items) == 0 {
		return
	}
	var projects, apps, pipelines, users []string
	for _, e := range items {
		if e.ProjectID != "" {
			projects = append(projects, e.ProjectID)
		}
		if e.AppID != "" {
			apps = append(apps, e.AppID)
		}
		if e.PipelineID != "" {
			pipelines = append(pipelines, e.PipelineID)
		}
		users = append(users, e.CreateUser)
		if e.RevokeUser != "" {
			users = append(users, e.RevokeUser)
		}
	}
	projectNames, _ := uc.d.Projects.Names(ctx, projects)
	appNames, _ := uc.d.Apps.Names(ctx, apps)
	userNames, _ := uc.d.Dir.UserNames(ctx, users)
	pipelineNames := map[string]string{}
	for _, id := range pipelines {
		if p, err := uc.d.Pipelines.Get(ctx, id); err == nil {
			pipelineNames[id] = p.Name
		}
	}
	for _, e := range items {
		e.ProjectName, e.AppName, e.PipelineName = projectNames[e.ProjectID], appNames[e.AppID], pipelineNames[e.PipelineID]
		e.CreateUserName, e.RevokeUserName = userNames[e.CreateUser], userNames[e.RevokeUser]
	}
}

// CreateExemption 新建豁免：原因 ≥ 4 字、到期 ≤ 90 天；非超管须限定项目并持有其管理档位；应用 / 流水线须属于该项目。
func (uc *PolicyUsecase) CreateExemption(ctx context.Context, userID string, in ExemptionInput) (*PolicyExemption, error) {
	policy, err := uc.d.Repo.Get(ctx, in.PolicyID)
	if err != nil {
		return nil, err
	}
	in.Reason = strings.TrimSpace(in.Reason)
	now := uc.d.Clock()
	switch {
	case len([]rune(in.Reason)) < 4 || len([]rune(in.Reason)) > 512:
		return nil, detail(ErrExemptionInvalid, "reason must be 4-512 characters")
	case !in.ExpireTime.After(now):
		return nil, detail(ErrExemptionInvalid, "expire_time must be in the future")
	case in.ExpireTime.After(now.AddDate(0, 0, maxExemptionDays)):
		return nil, detail(ErrExemptionInvalid, "an exemption can last at most %d days", maxExemptionDays)
	}
	if policy.Scope == cc.PolicyScopeProject {
		if in.ProjectID == "" {
			in.ProjectID = policy.ProjectID
		} else if in.ProjectID != policy.ProjectID {
			return nil, detail(ErrExemptionInvalid, "the policy only applies to another project")
		}
	}
	if in.ProjectID == "" {
		access, err := uc.d.Scopes.Resolve(ctx, userID)
		if err != nil {
			return nil, err
		}
		if !access.Unrestricted() {
			return nil, detail(ErrExemptionInvalid, "project_id is required: only administrators may create platform-wide exemptions")
		}
	} else if _, err := uc.d.Scopes.Require(ctx, userID, in.ProjectID, cc.LevelAdmin); err != nil {
		return nil, err
	}
	if in.AppID != "" {
		app, err := uc.d.Apps.Get(ctx, in.AppID)
		if err != nil {
			return nil, err
		}
		if in.ProjectID != "" && app.ProjectID != in.ProjectID {
			return nil, detail(ErrExemptionInvalid, "application belongs to another project")
		}
	}
	if in.PipelineID != "" {
		p, err := uc.d.Pipelines.Get(ctx, in.PipelineID)
		if err != nil {
			return nil, err
		}
		if in.ProjectID != "" && p.ProjectID != in.ProjectID {
			return nil, detail(ErrExemptionInvalid, "pipeline belongs to another project")
		}
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	e := &PolicyExemption{ID: id, PolicyID: policy.ID, ProjectID: in.ProjectID, AppID: in.AppID, PipelineID: in.PipelineID, Reason: in.Reason, ExpireTime: in.ExpireTime, CreateUser: userID}
	if err := uc.d.Exemptions.Create(ctx, e); err != nil {
		return nil, err
	}
	return uc.GetExemption(ctx, id)
}

// GetExemption 单条豁免。
func (uc *PolicyUsecase) GetExemption(ctx context.Context, id string) (*PolicyExemption, error) {
	e, err := uc.d.Exemptions.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	uc.fillExemptions(ctx, []*PolicyExemption{e})
	return e, nil
}

// RevokeExemption 撤销豁免（记录保留）。
func (uc *PolicyUsecase) RevokeExemption(ctx context.Context, userID, id string) (*PolicyExemption, error) {
	e, err := uc.d.Exemptions.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if e.ProjectID == "" {
		access, err := uc.d.Scopes.Resolve(ctx, userID)
		if err != nil {
			return nil, err
		}
		if !access.Unrestricted() {
			return nil, detail(ErrForbidden, "only administrators may revoke platform-wide exemptions")
		}
	} else if _, err := uc.d.Scopes.Require(ctx, userID, e.ProjectID, cc.LevelAdmin); err != nil {
		return nil, err
	}
	if err := uc.d.Exemptions.Revoke(ctx, id, userID); err != nil {
		return nil, err
	}
	return uc.GetExemption(ctx, id)
}

// ---------------------------------------------------------------------------
// 命中与统计
// ---------------------------------------------------------------------------

// ListHits 某策略的命中记录。
func (uc *PolicyUsecase) ListHits(ctx context.Context, userID, policyID string, filter HitFilter, page, pageSize int64) ([]*PolicyHit, int64, error) {
	if _, err := uc.d.Repo.Get(ctx, policyID); err != nil {
		return nil, 0, err
	}
	page, pageSize = paging.Normalize(page, pageSize)
	if filter.ProjectID != "" {
		if _, err := uc.d.Scopes.Require(ctx, userID, filter.ProjectID, cc.LevelView); err != nil {
			return nil, 0, err
		}
	}
	filter.PolicyID = policyID
	items, total, err := uc.d.Hits.List(ctx, filter, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	uc.fillHits(ctx, items)
	return items, total, nil
}

func (uc *PolicyUsecase) fillHits(ctx context.Context, items []*PolicyHit) {
	if len(items) == 0 {
		return
	}
	var projects, apps, users, policies []string
	for _, h := range items {
		projects = append(projects, h.ProjectID)
		if h.AppID != "" {
			apps = append(apps, h.AppID)
		}
		if h.Actor != "" {
			users = append(users, h.Actor)
		}
		policies = append(policies, h.PolicyID)
	}
	projectNames, _ := uc.d.Projects.Names(ctx, projects)
	appNames, _ := uc.d.Apps.Names(ctx, apps)
	userNames, _ := uc.d.Dir.UserNames(ctx, users)
	policyNames := map[string]string{}
	for _, id := range dedupe(policies...) {
		if p, err := uc.d.Repo.Get(ctx, id); err == nil {
			policyNames[id] = p.Name
		}
	}
	pipelineNames := map[string]string{}
	for _, h := range items {
		h.ProjectName, h.AppName, h.ActorName, h.PolicyName = projectNames[h.ProjectID], appNames[h.AppID], userNames[h.Actor], policyNames[h.PolicyID]
		if h.PipelineID != "" {
			if name, ok := pipelineNames[h.PipelineID]; ok {
				h.PipelineName = name
			} else if p, err := uc.d.Pipelines.Get(ctx, h.PipelineID); err == nil {
				pipelineNames[h.PipelineID] = p.Name
				h.PipelineName = p.Name
			}
		}
	}
}

// Stats 策略统计：各启用策略的命中计数（含 0）、按天趋势、有效豁免数、开关状态。
func (uc *PolicyUsecase) Stats(ctx context.Context, userID string, days int, projectID string) (*PolicyStats, error) {
	if projectID != "" {
		if _, err := uc.d.Scopes.Require(ctx, userID, projectID, cc.LevelView); err != nil {
			return nil, err
		}
	}
	if days <= 0 || days > 90 {
		days = 7
	}
	since := uc.d.Clock().AddDate(0, 0, -days)
	policies, err := uc.d.Repo.Enabled(ctx)
	if err != nil {
		return nil, err
	}
	counts, err := uc.d.Hits.Counts(ctx, projectID, since)
	if err != nil {
		return nil, err
	}
	trend, err := uc.d.Hits.Trend(ctx, projectID, since)
	if err != nil {
		return nil, err
	}
	out := &PolicyStats{Trend: trend, FeatureEnabled: true}
	for _, p := range policies {
		c := &PolicyCount{PolicyID: p.ID, PolicyName: p.Name, Kind: p.Kind, Mode: p.Mode}
		if got := counts[p.ID]; got != nil {
			c.Blocked, c.Audited, c.Exempted = got.Blocked, got.Audited, got.Exempted
		}
		out.Policies = append(out.Policies, c)
	}
	for _, c := range counts {
		out.Blocked += c.Blocked
		out.Audited += c.Audited
		out.Exempted += c.Exempted
	}
	if active, err := uc.d.Exemptions.ActiveCounts(ctx); err == nil {
		for _, n := range active {
			out.ActiveExemptions += n
		}
	}
	if s, err := uc.d.Settings.Get(ctx); err == nil {
		out.FeatureEnabled = s.FeatureEnabled(cc.FeaturePolicy)
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// 判定
// ---------------------------------------------------------------------------

// 判定阶段：运行创建 / 版本登记 / 发布解析。
const (
	PolicyPhaseRun     = "run"
	PolicyPhaseReport  = "report"
	PolicyPhaseRelease = "release"
)

// phaseKinds 各阶段关心的规则类型。
var phaseKinds = map[string][]string{
	PolicyPhaseRun:     {cc.PolicyRequiredStep, cc.PolicyImageAllowlist, cc.PolicyAutoDeployScope},
	PolicyPhaseReport:  {cc.PolicyQualityGate},
	PolicyPhaseRelease: {cc.PolicySourceRestriction, cc.PolicyReleaseWindow, cc.PolicyRollbackApproval, cc.PolicyRequireSignature, cc.PolicyRequireSBOM},
}

// PolicySubject 一次判定的对象。
type PolicySubject struct {
	Phase      string
	ProjectID  string
	AppID      string
	PipelineID string
	Actor      string
	// EnvClass 目标环境类别（发布阶段）；运行阶段为空。
	EnvClass string
	Trigger  int32
	// RunID / ReleaseID 命中记录归属。
	RunID     string
	ReleaseID string
	// Spec / Vars 运行阶段：待建运行的规格（必含步骤会被就地注入）与已合并的变量。
	Spec *cc.Spec
	Vars map[string]string
	// Reports 版本登记阶段：合并后的报告摘要。
	Reports *cc.Reports
	// Version / Rollback 发布阶段：待发布的版本与是否为回滚。
	Version  *Version
	Rollback bool
	// DryRun 只判定、不记命中（发布预览）。
	DryRun bool
}

// PolicyDecision 判定结果（未被拦截时返回）。
type PolicyDecision struct {
	// Hits 本次记录的命中。
	Hits []*PolicyHit
	// Injected 注入的必含步骤名（运行阶段）。
	Injected []string
	// RollbackSkipApproval 回滚免审批（发布阶段；没有 rollback_approval 规则时为假）。
	RollbackSkipApproval bool
}

// Evaluate 对一个对象判定本阶段的全部适用策略：豁免 → exempted；audit → audited 不拦；enforce 违反 → blocked 并返回
// ErrPolicyBlocked（说明含规则名与申请豁免的提示）。命中尽力记录（独立于调用方事务，失败只记日志）。
// 功能开关关闭或没有适用策略时直接放行。
func (uc *PolicyUsecase) Evaluate(ctx context.Context, subj *PolicySubject) (*PolicyDecision, error) {
	out := &PolicyDecision{}
	if uc == nil || subj == nil {
		return out, nil
	}
	if s, err := uc.d.Settings.Get(ctx); err != nil {
		return nil, err
	} else if !s.FeatureEnabled(cc.FeaturePolicy) {
		return out, nil
	}
	all, err := uc.d.Repo.Applicable(ctx, subj.ProjectID, subj.EnvClass)
	if err != nil {
		return nil, err
	}
	kinds := phaseKinds[subj.Phase]
	policies := make([]*Policy, 0, len(all))
	for _, p := range all {
		if containsStr(kinds, p.Kind) {
			policies = append(policies, p)
		}
	}
	if len(policies) == 0 {
		return out, nil
	}
	sort.SliceStable(policies, func(i, j int) bool {
		if a, b := scopeRank(policies[i].Scope), scopeRank(policies[j].Scope); a != b {
			return a < b
		}
		return policies[i].Name < policies[j].Name
	})
	ids := make([]string, 0, len(policies))
	for _, p := range policies {
		ids = append(ids, p.ID)
	}
	exempt := map[string]bool{}
	if active, err := uc.d.Exemptions.Active(ctx, ids, subj.ProjectID, subj.AppID, subj.PipelineID); err != nil {
		return nil, err
	} else {
		for _, e := range active {
			exempt[e.PolicyID] = true
		}
	}
	var blocked *PolicyHit
	var blockedBy *Policy
	// violate 登记一次违反：按豁免 / 模式决定结果；返回是否拦截。
	violate := func(p *Policy, msg string) bool {
		h := &PolicyHit{PolicyID: p.ID, PolicyName: p.Name, ProjectID: subj.ProjectID, AppID: subj.AppID, PipelineID: subj.PipelineID, RunID: subj.RunID, ReleaseID: subj.ReleaseID, Actor: subj.Actor, Message: truncateRunes(msg, 512)}
		switch {
		case exempt[p.ID]:
			h.Result = cc.PolicyHitExempted
		case p.Mode == cc.PolicyModeAudit:
			h.Result = cc.PolicyHitAudited
		default:
			h.Result = cc.PolicyHitBlocked
		}
		out.Hits = append(out.Hits, h)
		if h.Result == cc.PolicyHitBlocked && blocked == nil {
			blocked, blockedBy = h, p
		}
		return h.Result == cc.PolicyHitBlocked
	}
	if err := uc.evaluateKinds(ctx, subj, policies, exempt, violate, out); err != nil {
		return nil, err
	}
	if !subj.DryRun {
		uc.recordHits(ctx, out.Hits)
	}
	if blocked != nil {
		return out, detail(ErrPolicyBlocked, "策略「%s」拦截：%s。可向项目管理员申请豁免", blockedBy.Name, blocked.Message)
	}
	return out, nil
}

// scopeRank 范围的合并顺序：global → project → env_class。
func scopeRank(scope string) int {
	switch scope {
	case cc.PolicyScopeGlobal:
		return 0
	case cc.PolicyScopeProject:
		return 1
	}
	return 2
}

// evaluateKinds 逐类型判定。违反 enforce 规则的继续判完（命中全记），拦截由调用方统一返回。
func (uc *PolicyUsecase) evaluateKinds(ctx context.Context, subj *PolicySubject, policies []*Policy, exempt map[string]bool, violate func(*Policy, string) bool, out *PolicyDecision) error {
	var steps []*policyStepParams
	stepOwner := map[string]*Policy{}
	var rollback []*policyRollbackParams
	var envClasses map[string]string
	for _, p := range policies {
		parsed, err := parsePolicyParams(p.Kind, p.Params)
		if err != nil {
			uc.d.Log.WarnContext(ctx, "cicd: policy has invalid params, skipped", "policy_id", p.ID, "error", err)
			continue
		}
		switch rule := parsed.(type) {
		case *policyStepParams:
			if _, dup := stepOwner[rule.key()]; !dup {
				stepOwner[rule.key()] = p
				steps = append(steps, rule)
			}
		case *policyAllowlistParams:
			if subj.Spec == nil {
				continue
			}
			if bad := imagesOutside(subj.Spec, subj.Vars, rule.Prefixes); len(bad) > 0 {
				violate(p, fmt.Sprintf("镜像 %s 不在白名单（%s）内", strings.Join(bad, ", "), strings.Join(rule.Prefixes, ", ")))
			}
		case *policyScopeParams:
			if subj.Spec == nil {
				continue
			}
			targets := deployTargets(subj.Spec, subj.Vars)
			if len(targets) == 0 {
				continue
			}
			if envClasses == nil {
				envClasses = map[string]string{}
				if envs, err := uc.d.Envs.List(ctx, subj.ProjectID); err == nil {
					for _, e := range envs {
						envClasses[e.Name] = e.Class
					}
				}
			}
			for _, name := range targets {
				if class, ok := envClasses[name]; ok && !containsStr(rule.EnvClasses, class) {
					violate(p, fmt.Sprintf("platform/deploy 不允许自动部署到 %s 类环境 %q（允许：%s）", class, name, strings.Join(rule.EnvClasses, ", ")))
					break
				}
			}
		case *policyGateParams:
			if msg := gateViolation(rule, subj.Reports); msg != "" {
				violate(p, "质量门禁未通过："+msg)
			}
		case *policySourceParams:
			if !classApplies(rule.EnvClasses, subj.EnvClass) {
				continue
			}
			if msg := sourceViolation(rule, subj.Version); msg != "" {
				violate(p, msg)
			}
		case *policyWindowParams:
			if !classApplies(rule.EnvClasses, subj.EnvClass) {
				continue
			}
			if msg := windowViolation(rule, uc.d.Clock()); msg != "" {
				violate(p, msg)
			}
		case supplyChainRule:
			if msg, err := uc.supplyChainViolation(ctx, rule, subj); err != nil {
				return err
			} else if msg != "" {
				violate(p, msg)
			}
		case *policyRollbackParams:
			if subj.Rollback && p.Mode == cc.PolicyModeEnforce && !exempt[p.ID] {
				rollback = append(rollback, rule)
			}
		}
	}
	// 必含步骤：缺失即注入（enforce 且未豁免）；audit / 豁免只记命中、不注入。
	if subj.Spec != nil {
		for _, rs := range mergeSteps(steps) {
			if hasStep(subj.Spec, rs) {
				continue
			}
			owner := stepOwner[rs.key()]
			if exempt[owner.ID] || owner.Mode == cc.PolicyModeAudit {
				violate(owner, fmt.Sprintf("缺少必含步骤 %s", firstNonEmpty(rs.Uses, rs.Name, "run")))
				continue
			}
			if job := injectStep(subj.Spec, rs); job != "" {
				out.Injected = append(out.Injected, rs.step().Name)
			}
		}
	}
	out.RollbackSkipApproval = mergeSkip(rollback)
	return nil
}

// recordHits 尽力写命中记录：不跟随调用方事务与超时，失败只记日志。
func (uc *PolicyUsecase) recordHits(ctx context.Context, hits []*PolicyHit) {
	if len(hits) == 0 {
		return
	}
	for _, h := range hits {
		if id, err := idgen.NewID(); err == nil {
			h.ID = id
		}
	}
	wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := uc.d.Hits.Create(wctx, hits); err != nil {
		uc.d.Log.WarnContext(ctx, "cicd: record policy hits failed", "count", len(hits), "error", err)
	}
}
