package biz

import (
	"context"
	"regexp"
	"sort"
	"strings"

	"github.com/go-kratos/kratos/v3/errors"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"
)

var (
	projectCodePattern = regexp.MustCompile(`^[a-z][a-z0-9-]{1,31}$`)
	envNamePattern     = regexp.MustCompile(`^[a-z][a-z0-9-]{0,31}$`)
	// namespacePattern 命名空间模板：K8s 命名空间字符加 ${VAR} 引用。
	namespacePattern = regexp.MustCompile(`^([a-z0-9-]|\$\{[A-Z_]+\})+$`)
)

// 缺省配额。
const (
	defaultMaxConcurrent int32 = 10
	defaultRetentionDays int32 = 180
)

// ProjectUsecase 项目与环境。
type ProjectUsecase struct {
	repo      ProjectRepo
	envs      EnvironmentRepo
	appEnvs   AppEnvRepo
	scopes    *ScopeUsecase
	dir       Directory
	deployer  Deployer
	approvals Approvals
	hostJobs  HostJobs
	// stacks 资源编排域的占用检查；nil = 不检查（见 ProjectUsage）。
	stacks ProjectUsage
}

// ProjectDeps ProjectUsecase 的依赖（wire.Struct 填充）；Approvals 校验环境的审批模板（组合根以工单域适配）。
type ProjectDeps struct {
	Repo      ProjectRepo
	Envs      EnvironmentRepo
	AppEnvs   AppEnvRepo
	Scopes    *ScopeUsecase
	Dir       Directory
	Deployer  Deployer
	Approvals Approvals
	// HostJobs 主机目标的作业模板校验（job 域适配；可为 nil = 不允许主机目标）。
	HostJobs HostJobs
	// Stacks 资源编排域的占用检查（组合根适配）：项目下还有资源栈时不能删除；nil = 不检查。
	Stacks ProjectUsage
}

// NewProjectUsecase new a ProjectUsecase.
func NewProjectUsecase(d ProjectDeps) *ProjectUsecase {
	return &ProjectUsecase{repo: d.Repo, envs: d.Envs, appEnvs: d.AppEnvs, scopes: d.Scopes, dir: d.Dir, deployer: d.Deployer, approvals: d.Approvals, hostJobs: d.HostJobs, stacks: d.Stacks}
}

// List 当前用户有数据范围的项目。
func (uc *ProjectUsecase) List(ctx context.Context, userID, keyword string, page, pageSize int64) ([]*Project, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	access, err := uc.scopes.Resolve(ctx, userID)
	if err != nil {
		return nil, 0, err
	}
	ids, _ := VisibleProjectIDs(access, "")
	if ids != nil && len(ids) == 0 {
		return nil, 0, nil
	}
	items, total, err := uc.repo.List(ctx, ids, strings.TrimSpace(keyword), page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	for _, p := range items {
		p.Level = access.Level(p.ID)
	}
	uc.fillNames(ctx, items)
	return items, total, nil
}

// Options 当前用户可见项目的最小信息。
func (uc *ProjectUsecase) Options(ctx context.Context, userID string) ([]*Project, error) {
	access, err := uc.scopes.Resolve(ctx, userID)
	if err != nil {
		return nil, err
	}
	ids, _ := VisibleProjectIDs(access, "")
	if ids != nil && len(ids) == 0 {
		return nil, nil
	}
	items, err := uc.repo.Options(ctx, ids)
	if err != nil {
		return nil, err
	}
	for _, p := range items {
		p.Level = access.Level(p.ID)
	}
	return items, nil
}

// Get 项目详情（须有查看档位）。
func (uc *ProjectUsecase) Get(ctx context.Context, userID, id string) (*Project, []*Environment, error) {
	access, err := uc.scopes.Require(ctx, userID, id, cc.LevelView)
	if err != nil {
		return nil, nil, err
	}
	p, err := uc.repo.Get(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	p.Level = access.Level(id)
	uc.fillNames(ctx, []*Project{p})
	envs, err := uc.Environments(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	return p, envs, nil
}

// fillNames 填更新人显示名。
func (uc *ProjectUsecase) fillNames(ctx context.Context, items []*Project) {
	ids := make([]string, 0, len(items))
	for _, p := range items {
		if p.UpdateUser != "" {
			ids = append(ids, p.UpdateUser)
		}
	}
	if len(ids) == 0 {
		return
	}
	names, err := uc.dir.UserNames(ctx, ids)
	if err != nil {
		return
	}
	for _, p := range items {
		p.UpdateUserName = names[p.UpdateUser]
	}
}

func (in *ProjectInput) normalize() error {
	in.Name = strings.TrimSpace(in.Name)
	in.Code = strings.ToLower(strings.TrimSpace(in.Code))
	in.Description = strings.TrimSpace(in.Description)
	switch {
	case in.Name == "":
		return detail(ErrProjectInvalid, "name must not be blank")
	case !projectCodePattern.MatchString(in.Code):
		return detail(ErrProjectInvalid, "code must be 2-32 lowercase letters, digits or hyphens, starting with a letter")
	}
	if in.MaxConcurrent == 0 {
		in.MaxConcurrent = defaultMaxConcurrent
	}
	if in.RetentionDays == 0 {
		in.RetentionDays = defaultRetentionDays
	}
	if in.RetentionDaysMR == 0 {
		in.RetentionDaysMR = cc.DefaultRetentionDaysMR
	}
	if in.MaxConcurrent < 1 || in.MaxConcurrent > 500 || in.RetentionDays < 1 || in.RetentionDays > 3650 || in.RetentionDaysMR < 1 || in.RetentionDaysMR > 3650 {
		return detail(ErrProjectInvalid, "quota out of range")
	}
	switch {
	case in.CacheQuotaMiB == 0:
		in.CacheQuotaMiB = cc.DefaultCacheQuotaMiB
	case in.CacheQuotaMiB == -1:
		in.CacheQuotaMiB = 0 // 禁用
	case in.CacheQuotaMiB < 0 || in.CacheQuotaMiB > 1024*1024:
		return detail(ErrProjectInvalid, "cache quota out of range (-1 = disabled, up to 1048576 MiB)")
	}
	return nil
}

// Create 新建项目；创建人自动获得管理档位。任何登录用户持有该接口权限即可建项目。
func (uc *ProjectUsecase) Create(ctx context.Context, userID string, in ProjectInput) (*Project, error) {
	if err := in.normalize(); err != nil {
		return nil, err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	p := &Project{ID: id, Name: in.Name, Code: in.Code, Description: in.Description, MaxConcurrent: in.MaxConcurrent, RetentionDays: in.RetentionDays, RetentionDaysMR: in.RetentionDaysMR, CacheQuotaMiB: in.CacheQuotaMiB}
	if err := uc.repo.Create(ctx, p, userID); err != nil {
		return nil, err
	}
	if err := uc.scopes.GrantCreator(ctx, userID, id); err != nil {
		return nil, err
	}
	created, err := uc.repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	created.Level = cc.LevelAdmin
	return created, nil
}

// Update 编辑项目（标识不可改；须管理档位）。
func (uc *ProjectUsecase) Update(ctx context.Context, userID, id string, in ProjectInput, version int32) (*Project, error) {
	access, err := uc.scopes.Require(ctx, userID, id, cc.LevelAdmin)
	if err != nil {
		return nil, err
	}
	cur, err := uc.repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	in.Code = cur.Code
	if err := in.normalize(); err != nil {
		return nil, err
	}
	p := &Project{ID: id, Name: in.Name, Code: cur.Code, Description: in.Description, MaxConcurrent: in.MaxConcurrent, RetentionDays: in.RetentionDays, RetentionDaysMR: in.RetentionDaysMR, CacheQuotaMiB: in.CacheQuotaMiB}
	if err := uc.repo.Update(ctx, p, version, userID); err != nil {
		return nil, err
	}
	updated, err := uc.repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	updated.Level = access.Level(id)
	return updated, nil
}

// Delete 删除项目（须管理档位；仍有应用 / 流水线时拒绝）。
func (uc *ProjectUsecase) Delete(ctx context.Context, userID, id string) error {
	if _, err := uc.scopes.Require(ctx, userID, id, cc.LevelAdmin); err != nil {
		return err
	}
	// 占用检查（应用、流水线、资源编排的资源栈）都在删除事务里、锁住项目行之后做。
	return uc.repo.Delete(ctx, id, userID, uc.stacks)
}

// ---------------------------------------------------------------------------
// 环境
// ---------------------------------------------------------------------------

// Environments 项目的环境（按顺序），带集群名、审批模板名、锁定人名。
func (uc *ProjectUsecase) Environments(ctx context.Context, projectID string) ([]*Environment, error) {
	envs, err := uc.envs.List(ctx, projectID)
	if err != nil {
		return nil, err
	}
	uc.decorate(ctx, envs)
	return envs, nil
}

// Environment 单个环境（带装饰）。
func (uc *ProjectUsecase) Environment(ctx context.Context, id string) (*Environment, error) {
	e, err := uc.envs.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	uc.decorate(ctx, []*Environment{e})
	return e, nil
}

// decorate 填集群显示名、审批模板名、锁定人名（任何一项取不到都不影响主数据）。
func (uc *ProjectUsecase) decorate(ctx context.Context, envs []*Environment) {
	var clusterIDs, userIDs []string
	for _, e := range envs {
		for _, t := range e.Targets {
			if t.ClusterID != "" {
				clusterIDs = append(clusterIDs, t.ClusterID)
			}
		}
		if e.LockUser != "" {
			userIDs = append(userIDs, e.LockUser)
		}
	}
	clusters := map[string]string{}
	if len(clusterIDs) > 0 {
		if m, err := uc.deployer.ClusterNames(ctx, clusterIDs); err == nil {
			clusters = m
		}
	}
	users := map[string]string{}
	if len(userIDs) > 0 {
		if m, err := uc.dir.UserNames(ctx, userIDs); err == nil {
			users = m
		}
	}
	for _, e := range envs {
		for i := range e.Targets {
			e.Targets[i].ClusterName = clusters[e.Targets[i].ClusterID]
		}
		e.LockUserName = users[e.LockUser]
		if e.ApprovalTemplateID != "" && uc.approvals != nil {
			if name, err := uc.approvals.CheckTemplate(ctx, e.ApprovalTemplateID); err == nil {
				e.ApprovalTemplateName = name
			}
		}
	}
}

// normalizeEnv 规整并校验环境内容；集群存在性在这里查（跨域只读）；主机目标以编辑人身份校验作业模板。
func (uc *ProjectUsecase) normalizeEnv(ctx context.Context, userID string, in *EnvironmentInput) error {
	in.Name = strings.ToLower(strings.TrimSpace(in.Name))
	in.Class = strings.TrimSpace(in.Class)
	switch {
	case !envNamePattern.MatchString(in.Name):
		return detail(ErrEnvInvalid, "name must be 1-32 lowercase letters, digits or hyphens, starting with a letter")
	case !cc.ValidEnvClass(in.Class):
		return detail(ErrEnvInvalid, "class must be dev, test, staging or prod")
	case len(in.Targets) == 0:
		return detail(ErrEnvInvalid, "at least one deploy target is required")
	case len(in.Targets) > 10:
		return detail(ErrEnvInvalid, "at most 10 deploy targets")
	case in.BatchSize < 0 || in.BatchSize > 10:
		return detail(ErrEnvInvalid, "batch_size must be 0-10")
	}
	if in.BatchSize >= int32(len(in.Targets)) { //nolint:gosec // ≤ 10
		in.BatchSize = 0 // 一批就放得下 = 不分批
	}
	if in.BatchSize == 0 {
		in.BatchPause = false
	}
	if err := normalizeAutoRollback(in); err != nil {
		return err
	}
	if err := validateVarNames(in.Variables, ErrEnvInvalid); err != nil {
		return err
	}
	ids := make([]string, 0, len(in.Targets))
	seen := map[string]struct{}{}
	hosts, clusters := 0, 0
	for i := range in.Targets {
		t := &in.Targets[i]
		t.Kind = strings.TrimSpace(t.Kind)
		t.Namespace = strings.TrimSpace(t.Namespace)
		if t.Kind == cc.TargetKindHost {
			if err := normalizeHostTarget(ctx, uc.hostJobs, userID, t); err != nil {
				return err
			}
			key := "host/" + t.JobTemplateID
			if _, dup := seen[key]; dup {
				return detail(ErrEnvInvalid, "duplicate host target %s", t.JobTemplateID)
			}
			seen[key] = struct{}{}
			hosts++
			continue
		}
		clusters++
		t.JobTemplateID, t.Params = "", nil
		switch {
		case t.Kind != TargetK8s:
			return detail(ErrEnvInvalid, "target kind must be k8s or host")
		case !idgen.IsUUID(t.ClusterID):
			return detail(ErrEnvInvalid, "target cluster is required")
		case !namespacePattern.MatchString(t.Namespace) || len(t.Namespace) > 128:
			return detail(ErrEnvInvalid, "namespace %q is invalid (lowercase letters, digits, hyphens and ${VAR})", t.Namespace)
		}
		key := t.ClusterID + "/" + t.Namespace
		if _, dup := seen[key]; dup {
			return detail(ErrEnvInvalid, "duplicate target %s", key)
		}
		seen[key] = struct{}{}
		ids = append(ids, t.ClusterID)
	}
	// 一个环境只能是一种目标：主机目标走作业模板、k8s 目标走集群部署，发布方式 / 版本类型按应用种类二选一，混用无法执行。
	if hosts > 0 && clusters > 0 {
		return detail(ErrEnvInvalid, "an environment cannot mix host and k8s deploy targets")
	}
	if len(ids) > 0 {
		names, err := uc.deployer.ClusterNames(ctx, ids)
		if err != nil {
			return err
		}
		for _, id := range ids {
			if _, ok := names[id]; !ok {
				return detail(ErrEnvInvalid, "cluster %s does not exist", id)
			}
		}
	}
	required := cc.ApprovalDefault(in.Class)
	if in.ApprovalRequired != nil {
		required = *in.ApprovalRequired
	}
	in.ApprovalRequired = &required
	in.ApprovalTemplateID = strings.TrimSpace(in.ApprovalTemplateID)
	if required {
		if in.ApprovalTemplateID == "" {
			return detail(ErrEnvInvalid, "an approval ticket template is required when approval is enabled")
		}
		if uc.approvals != nil {
			if _, err := uc.approvals.CheckTemplate(ctx, in.ApprovalTemplateID); err != nil {
				return detail(ErrEnvInvalid, "approval template: %s", Message(err))
			}
		}
	}
	return nil
}

// validateVarNames 校验一组变量名（环境 / 应用 / 流水线变量共用）。
func validateVarNames(vars map[string]string, base *errors.Error) error {
	if len(vars) > cc.MaxVariables {
		return detail(base, "at most %d variables", cc.MaxVariables)
	}
	for k, v := range vars {
		if !cc.ValidEnvName(k) {
			return detail(base, "variable name %q is invalid (letters, digits and _, not starting with REBORN_ / CI_)", k)
		}
		if len(v) > 16<<10 || strings.ContainsRune(v, 0) {
			return detail(base, "value of %q is too long", k)
		}
	}
	if hits := ScanSecretsVars(vars); len(hits) > 0 {
		return secretHitError(base, hits, "variable")
	}
	return nil
}

// CreateEnvironment 新建环境（须管理档位）。
func (uc *ProjectUsecase) CreateEnvironment(ctx context.Context, userID, projectID string, in EnvironmentInput) (*Environment, error) {
	if _, err := uc.scopes.Require(ctx, userID, projectID, cc.LevelAdmin); err != nil {
		return nil, err
	}
	if err := uc.normalizeEnv(ctx, userID, &in); err != nil {
		return nil, err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	e := &Environment{
		ID: id, ProjectID: projectID, Name: in.Name, Class: in.Class, Position: in.Position,
		ApprovalRequired: *in.ApprovalRequired, ApprovalTemplateID: in.ApprovalTemplateID, Targets: in.Targets, Variables: in.Variables,
		BatchSize: in.BatchSize, BatchPause: in.BatchPause, AutoRollback: in.AutoRollback, AutoRollbackWindowS: in.AutoRollbackWindowS,
	}
	if err := uc.envs.Create(ctx, e, userID); err != nil {
		return nil, err
	}
	return uc.Environment(ctx, id)
}

// UpdateEnvironment 编辑环境（名称不可改；须管理档位）。
func (uc *ProjectUsecase) UpdateEnvironment(ctx context.Context, userID, id string, in EnvironmentInput, version int32) (*Environment, error) {
	cur, err := uc.envs.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if _, err := uc.scopes.Require(ctx, userID, cur.ProjectID, cc.LevelAdmin); err != nil {
		return nil, err
	}
	in.Name = cur.Name
	if err := uc.normalizeEnv(ctx, userID, &in); err != nil {
		return nil, err
	}
	e := &Environment{
		ID: id, ProjectID: cur.ProjectID, Name: cur.Name, Class: in.Class, Position: in.Position,
		ApprovalRequired: *in.ApprovalRequired, ApprovalTemplateID: in.ApprovalTemplateID, Targets: in.Targets, Variables: in.Variables,
		BatchSize: in.BatchSize, BatchPause: in.BatchPause, AutoRollback: in.AutoRollback, AutoRollbackWindowS: in.AutoRollbackWindowS,
	}
	if err := uc.envs.Update(ctx, e, version, userID); err != nil {
		return nil, err
	}
	return uc.Environment(ctx, id)
}

// DeleteEnvironment 删除环境（须管理档位；仍有应用绑定时拒绝）。
func (uc *ProjectUsecase) DeleteEnvironment(ctx context.Context, userID, id string) error {
	cur, err := uc.envs.Get(ctx, id)
	if err != nil {
		return err
	}
	if _, err := uc.scopes.Require(ctx, userID, cur.ProjectID, cc.LevelAdmin); err != nil {
		return err
	}
	n, err := uc.appEnvs.CountByEnv(ctx, id)
	if err != nil {
		return err
	}
	if n > 0 {
		return detail(ErrEnvInUse, "%d application(s) are still bound to this environment", n)
	}
	return uc.envs.Delete(ctx, id, userID)
}

// Lock 锁定 / 解锁环境。非生产环境开发档即可锁定；生产环境须管理档。解锁只能由锁定人或管理档。
func (uc *ProjectUsecase) Lock(ctx context.Context, userID, id string, locked bool, reason string) (*Environment, error) {
	cur, err := uc.envs.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	need := cc.LevelDevelop
	if cur.Class == cc.EnvProd {
		need = cc.LevelAdmin
	}
	access, err := uc.scopes.Require(ctx, userID, cur.ProjectID, need)
	if err != nil {
		return nil, err
	}
	if !locked && cur.Locked() && cur.LockUser != userID && !access.Allows(cur.ProjectID, cc.LevelAdmin) {
		return nil, detail(ErrForbidden, "only the user who locked the environment or a project admin can unlock it")
	}
	if locked && cur.Locked() && cur.LockUser != userID {
		return nil, detail(ErrEnvLocked, "environment is already locked by someone else")
	}
	who := ""
	if locked {
		who = userID
	}
	if err := uc.envs.Lock(ctx, id, who, strings.TrimSpace(reason)); err != nil {
		return nil, err
	}
	return uc.Environment(ctx, id)
}

// RenderNamespace 展开命名空间模板里的变量。
func RenderNamespace(tpl string, project *Project, env *Environment, app *Application) string {
	vars := map[string]string{"PROJECT": project.Code, "ENV": env.Name}
	if app != nil {
		vars["APP"] = app.Name
	}
	return cc.Expand(tpl, vars)
}

// SortedVarNames 变量名排序（展示与冻结顺序稳定）。
func SortedVarNames(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
