package biz

import (
	"context"
	"errors"
	"slices"
	"strings"

	cmdbv1 "github.com/lanyulei/reborn/backend/core/api/cmdb/v1"
	jobv1 "github.com/lanyulei/reborn/backend/core/api/job/v1"
	bizcmdb "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	bizjob "github.com/lanyulei/reborn/backend/core/internal/biz/job"
	bizk8s "github.com/lanyulei/reborn/backend/core/internal/biz/k8s"
	bizoncall "github.com/lanyulei/reborn/backend/core/internal/biz/oncall"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	bizticket "github.com/lanyulei/reborn/backend/core/internal/biz/ticket"
	bizworkflow "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"
	"github.com/lanyulei/reborn/backend/kit/paging"
)

// 工单表单的平台数据字段（bizticket.RefSource）：各来源在这里用对应业务域**已有的公开用例方法**实现，
// 工单域不 import 那些域，那些域也不知道工单的存在（单向依赖 ticket → cmdb / system / k8s / oncall 的只读查询）。
//
// 共同的口径：候选项与校验结果只带标识、名称和一行说明，不带任何属性值、凭据或配置内容；「可选全部」
// （RefScopeAll）是模板设计者的明确选择，用于「申请自己还没有的权限」这类工单。

// 编译期断言：真实的组织目录提供部门成员查询（流程引擎的部门成员规则、工单模板的启用检查都按可选能力
// 取用它——少了这个方法不会编译报错，只会让那些规则解析为空）。
var (
	_ bizworkflow.MemberDirectory = (*bizsystem.DirectoryUsecase)(nil)
	_ bizticket.LeaderDirectory   = (*bizsystem.DirectoryUsecase)(nil)
	_ bizticket.HandlerDeptFlows  = (*bizworkflow.DefinitionUsecase)(nil)
)

// TicketRefDeps 工单平台数据字段各来源的依赖。
type TicketRefDeps struct {
	Models        *bizcmdb.ModelUsecase
	Cis           *bizcmdb.CIUsecase
	Scopes        *bizcmdb.ScopeUsecase
	Authz         *bizsystem.AuthzUsecase
	Roles         *bizsystem.RoleUsecase
	Clusters      *bizk8s.ClusterUsecase
	ClusterReader bizk8s.ClusterReader
	Schedules     *bizoncall.ScheduleUsecase
	JobTemplates  *bizjob.TemplateUsecase
}

// NewTicketRefSources 登记平台数据字段的全部数据来源。
func NewTicketRefSources(d TicketRefDeps) bizticket.RefSources {
	return bizticket.RefSources{
		bizticket.SourceJobTemplate: ticketJobTemplateRefs{templates: d.JobTemplates, authz: d.Authz},
		bizticket.SourceCI:          ticketCIRefs{models: d.Models, cis: d.Cis, scopes: d.Scopes, authz: d.Authz},
		bizticket.SourceRole:        ticketRoleRefs{roles: d.Roles},
		bizticket.SourceCluster:     ticketClusterRefs{clusters: d.Clusters, reader: d.ClusterReader},
		bizticket.SourceSchedule:    ticketScheduleRefs{schedules: d.Schedules},
	}
}

// refMatches 候选项按关键字过滤（不区分大小写，匹配名称或说明）。
func refMatches(keyword string, texts ...string) bool {
	if keyword == "" {
		return true
	}
	keyword = strings.ToLower(keyword)
	return slices.ContainsFunc(texts, func(s string) bool { return strings.Contains(strings.ToLower(s), keyword) })
}

// pickRefs 从全量候选项里取出 ids 指定的那些。
func pickRefs(all []bizticket.RefOption, ids []string) []bizticket.RefOption {
	out := make([]bizticket.RefOption, 0, len(ids))
	for _, o := range all {
		if slices.Contains(ids, strings.ToLower(o.Value)) {
			out = append(out, o)
		}
	}
	return out
}

// filterRefs 按关键字过滤并截到 limit 条。
func filterRefs(all []bizticket.RefOption, q bizticket.RefQuery) []bizticket.RefOption {
	out := make([]bizticket.RefOption, 0, min(len(all), q.Limit))
	for _, o := range all {
		if len(out) >= q.Limit {
			break
		}
		if refMatches(q.Keyword, o.Label, o.Description) {
			out = append(out, o)
		}
	}
	return out
}

// ---------------------------------------------------------------------------
// CMDB 资源
// ---------------------------------------------------------------------------

type ticketCIRefs struct {
	models *bizcmdb.ModelUsecase
	cis    *bizcmdb.CIUsecase
	scopes *bizcmdb.ScopeUsecase
	authz  *bizsystem.AuthzUsecase
}

// Models implements bizticket.RefModelLister：全部启用的资源类型（编码与名称）。
func (r ticketCIRefs) Models(ctx context.Context) ([]bizticket.RefOption, error) {
	enabled := bizcmdb.ModelStatusEnabled
	var out []bizticket.RefOption
	for page := int64(1); ; page++ {
		items, total, err := r.models.ListModels(ctx, bizcmdb.ModelFilter{Status: &enabled}, page, paging.MaxPageSize)
		if err != nil {
			return nil, err
		}
		for _, m := range items {
			out = append(out, bizticket.RefOption{Value: m.Code, Label: m.Name})
		}
		if len(items) == 0 || int64(len(out)) >= total {
			return out, nil
		}
	}
}

// CheckField implements bizticket.RefSource：缺省只能选有权查看的资源；限定的资源类型须存在；
// 「可选全部」必须限定资源类型（不让一个字段把全部资源的名称都暴露给提单人）。
func (r ticketCIRefs) CheckField(ctx context.Context, f *bizticket.FormField) (string, error) {
	if f.RefScope == "" {
		f.RefScope = bizticket.RefScopeOwn
	}
	if f.RefScope == bizticket.RefScopeAll && len(f.RefModels) == 0 {
		return "must be limited to resource models when every resource is selectable", nil
	}
	for _, code := range f.RefModels {
		if _, _, _, err := r.models.GetModel(ctx, code); err != nil {
			if errors.Is(err, bizcmdb.ErrModelNotFound) {
				return "is limited to a resource model that does not exist", nil
			}
			return "", err
		}
	}
	return "", nil
}

// visible 该用户按字段配置可以选的范围：ok = false 表示什么都不能选（没有资源查看权限）。
func (r ticketCIRefs) visible(ctx context.Context, userID string, f *bizticket.FormField) (bizcmdb.Scope, bool, error) {
	if f.RefScope == bizticket.RefScopeAll {
		return bizcmdb.Scope{Unrestricted: true}, true, nil
	}
	// 与工单的关联资源同一口径：持有资源列表接口权限，且资源在他的数据范围内。
	ok, err := r.authz.Allowed(ctx, userID, bizsystem.OperationCode(cmdbv1.OperationCmdbCIServiceListCIs))
	if err != nil || !ok {
		return bizcmdb.Scope{}, false, err
	}
	scope, err := r.scopes.Resolve(ctx, userID)
	return scope, err == nil, err
}

// allowedModels 字段可选的资源类型：字段限定的（没有限定则全部启用的）∩ 用户可见的。
func (r ticketCIRefs) allowedModels(ctx context.Context, scope bizcmdb.Scope, f *bizticket.FormField) ([]bizticket.RefOption, error) {
	all, err := r.Models(ctx)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(all, func(m bizticket.RefOption) bool {
		return (len(f.RefModels) > 0 && !slices.Contains(f.RefModels, m.Value)) || !scope.AllowsModel(m.Value)
	}), nil
}

func ciRefOption(ci *bizcmdb.CI, modelName string) bizticket.RefOption {
	desc := modelName
	if ci.Env != "" {
		desc += " · " + ci.Env
	}
	return bizticket.RefOption{
		Value: ci.ID, Label: ci.Name, Description: desc,
		Resource: &bizticket.Resource{ID: ci.ID, Name: ci.Name, ModelName: modelName},
	}
}

// Options implements bizticket.RefSource：按名称搜索可选范围内未退役的资源。
func (r ticketCIRefs) Options(ctx context.Context, userID string, f *bizticket.FormField, q bizticket.RefQuery) (items, models []bizticket.RefOption, err error) {
	scope, ok, err := r.visible(ctx, userID, f)
	if err != nil || !ok {
		return nil, nil, err
	}
	if models, err = r.allowedModels(ctx, scope, f); err != nil || len(models) == 0 {
		return nil, nil, err
	}
	names := make(map[string]string, len(models))
	// 逐角色的授权交给仓储判定（类型与环境须落在同一个角色的范围里）；下面的类型 / 环境集合只是粗筛。
	filter := bizcmdb.CIFilter{Keyword: q.Keyword, NoCount: true, Grants: scope.GrantFilter()}
	for _, m := range models {
		names[m.Value] = m.Label
		filter.ModelCodes = append(filter.ModelCodes, m.Value)
	}
	if q.Model != "" {
		if _, ok := names[q.Model]; !ok {
			return nil, models, nil
		}
		filter.ModelCode, filter.ModelCodes = q.Model, nil
	}
	if !scope.Unrestricted && !scope.EnvUnrestricted {
		for env := range scope.Envs {
			filter.Envs = append(filter.Envs, env)
		}
		if len(filter.Envs) == 0 {
			return nil, models, nil
		}
	}
	cis, _, err := r.cis.List(ctx, filter, 1, int64(q.Limit))
	if err != nil {
		return nil, nil, err
	}
	items = make([]bizticket.RefOption, 0, len(cis))
	for _, ci := range cis {
		if ci.Status != bizcmdb.CIStatusRetired {
			items = append(items, ciRefOption(ci, names[ci.ModelCode]))
		}
	}
	return items, models, nil
}

// Resolve implements bizticket.RefSource：未删除、未退役、类型在字段限定之内、且在可选范围内的资源。
func (r ticketCIRefs) Resolve(ctx context.Context, userID string, f *bizticket.FormField, ids []string) ([]bizticket.RefOption, error) {
	scope, ok, err := r.visible(ctx, userID, f)
	if err != nil || !ok {
		return nil, err
	}
	models, err := r.allowedModels(ctx, scope, f)
	if err != nil || len(models) == 0 {
		return nil, err
	}
	cis, err := r.cis.GetByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	out := make([]bizticket.RefOption, 0, len(cis))
	for _, ci := range cis {
		i := slices.IndexFunc(models, func(m bizticket.RefOption) bool { return m.Value == ci.ModelCode })
		if i < 0 || ci.Status == bizcmdb.CIStatusRetired || !scope.Allows(ci.ModelCode, ci.Env) {
			continue
		}
		out = append(out, ciRefOption(ci, models[i].Label))
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// 平台角色
// ---------------------------------------------------------------------------

// ticketRoleRefs 平台角色：角色没有「谁能看见哪些角色」的数据范围，一律是全部启用的角色（名称与标识）。
type ticketRoleRefs struct {
	roles *bizsystem.RoleUsecase
}

// CheckField implements bizticket.RefSource：限定的角色须存在。
func (r ticketRoleRefs) CheckField(ctx context.Context, f *bizticket.FormField) (string, error) {
	f.RefScope = bizticket.RefScopeAll
	for _, id := range f.RefItems {
		if _, err := r.roles.Get(ctx, id); err != nil {
			if errors.Is(err, bizsystem.ErrRoleNotFound) {
				return "is limited to a role that does not exist", nil
			}
			return "", err
		}
	}
	return "", nil
}

// Items implements bizticket.RefItemLister：全部角色（模板设计器里圈定可选角色用；停用的也列出，提单时选不到）。
func (r ticketRoleRefs) Items(ctx context.Context) ([]bizticket.RefOption, error) {
	ids, names, codes, err := r.roles.ListRoleRefs(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]bizticket.RefOption, 0, len(ids))
	for i := range ids {
		out = append(out, bizticket.RefOption{Value: ids[i], Label: names[i], Description: codes[i]})
	}
	return out, nil
}

// allowed 字段没有限定可选角色、或该角色在限定之内。
func roleAllowed(f *bizticket.FormField, id string) bool {
	return len(f.RefItems) == 0 || slices.Contains(f.RefItems, strings.ToLower(id))
}

func roleRefOption(role *bizsystem.Role) bizticket.RefOption {
	return bizticket.RefOption{Value: role.ID, Label: role.Name, Description: role.Code}
}

// Options implements bizticket.RefSource.
func (r ticketRoleRefs) Options(ctx context.Context, userID string, f *bizticket.FormField, q bizticket.RefQuery) (items, models []bizticket.RefOption, err error) {
	// 限定了可选角色：只在限定的那些里找（数量有上限，逐个取即可）。
	if len(f.RefItems) > 0 {
		found, err := r.Resolve(ctx, userID, f, f.RefItems)
		if err != nil {
			return nil, nil, err
		}
		return filterRefs(found, q), nil, nil
	}
	enabled := bizsystem.RoleStatusEnabled
	roles, _, err := r.roles.List(ctx, bizsystem.RoleFilter{Keyword: q.Keyword, Status: &enabled}, 1, int64(q.Limit))
	if err != nil {
		return nil, nil, err
	}
	items = make([]bizticket.RefOption, 0, len(roles))
	for _, role := range roles {
		items = append(items, roleRefOption(role))
	}
	return items, nil, nil
}

// Resolve implements bizticket.RefSource：存在且启用的角色。
func (r ticketRoleRefs) Resolve(ctx context.Context, _ string, f *bizticket.FormField, ids []string) ([]bizticket.RefOption, error) {
	out := make([]bizticket.RefOption, 0, len(ids))
	for _, id := range ids {
		if !roleAllowed(f, id) {
			continue
		}
		role, err := r.roles.Get(ctx, id)
		if errors.Is(err, bizsystem.ErrRoleNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if role.Status == bizsystem.RoleStatusEnabled {
			out = append(out, roleRefOption(role))
		}
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// 容器平台的集群
// ---------------------------------------------------------------------------

// ticketClusterRefs 已启用的集群：缺省可选全部（申请集群权限的人本来就没有权限），也可以配置为只能选
// 自己有授权的集群。只带名称与环境。
type ticketClusterRefs struct {
	clusters *bizk8s.ClusterUsecase
	reader   bizk8s.ClusterReader
}

// CheckField implements bizticket.RefSource.
func (r ticketClusterRefs) CheckField(_ context.Context, f *bizticket.FormField) (string, error) {
	if f.RefScope == "" {
		f.RefScope = bizticket.RefScopeAll
	}
	return "", nil
}

func (r ticketClusterRefs) all(ctx context.Context, userID string, f *bizticket.FormField) ([]bizticket.RefOption, error) {
	var (
		items []*bizk8s.ClusterOption
		err   error
	)
	if f.RefScope == bizticket.RefScopeOwn {
		items, err = r.clusters.Options(ctx, userID)
	} else {
		items, err = r.reader.Options(ctx, true, nil)
	}
	if err != nil {
		return nil, err
	}
	out := make([]bizticket.RefOption, 0, len(items))
	for _, c := range items {
		label := c.DisplayName
		if label == "" {
			label = c.Name
		}
		out = append(out, bizticket.RefOption{Value: c.ID, Label: label, Description: c.Env})
	}
	return out, nil
}

// Options implements bizticket.RefSource.
func (r ticketClusterRefs) Options(ctx context.Context, userID string, f *bizticket.FormField, q bizticket.RefQuery) (items, models []bizticket.RefOption, err error) {
	all, err := r.all(ctx, userID, f)
	if err != nil {
		return nil, nil, err
	}
	return filterRefs(all, q), nil, nil
}

// Resolve implements bizticket.RefSource.
func (r ticketClusterRefs) Resolve(ctx context.Context, userID string, f *bizticket.FormField, ids []string) ([]bizticket.RefOption, error) {
	all, err := r.all(ctx, userID, f)
	if err != nil {
		return nil, err
	}
	return pickRefs(all, ids), nil
}

// ---------------------------------------------------------------------------
// 值班表
// ---------------------------------------------------------------------------

// ticketScheduleRefs 启用中的值班表（名称与所属值班组）：流程可以按表单里选的值班表找当班人
// （处理人规则 formOncall）。
type ticketScheduleRefs struct {
	schedules *bizoncall.ScheduleUsecase
}

// CheckField implements bizticket.RefSource.
func (r ticketScheduleRefs) CheckField(_ context.Context, f *bizticket.FormField) (string, error) {
	f.RefScope = bizticket.RefScopeAll
	return "", nil
}

func (r ticketScheduleRefs) all(ctx context.Context) ([]bizticket.RefOption, error) {
	items, err := r.schedules.List(ctx, "")
	if err != nil {
		return nil, err
	}
	out := make([]bizticket.RefOption, 0, len(items))
	for _, s := range items {
		if s.Status == bizoncall.StatusEnabled {
			out = append(out, bizticket.RefOption{Value: s.ID, Label: s.Name, Description: s.GroupName})
		}
	}
	return out, nil
}

// Options implements bizticket.RefSource.
func (r ticketScheduleRefs) Options(ctx context.Context, _ string, _ *bizticket.FormField, q bizticket.RefQuery) (items, models []bizticket.RefOption, err error) {
	all, err := r.all(ctx)
	if err != nil {
		return nil, nil, err
	}
	return filterRefs(all, q), nil, nil
}

// Resolve implements bizticket.RefSource.
func (r ticketScheduleRefs) Resolve(ctx context.Context, _ string, _ *bizticket.FormField, ids []string) ([]bizticket.RefOption, error) {
	all, err := r.all(ctx)
	if err != nil {
		return nil, err
	}
	return pickRefs(all, ids), nil
}

// ---------------------------------------------------------------------------
// 作业模板
// ---------------------------------------------------------------------------

// ticketJobTemplateRefs 启用中的作业模板（名称与所属项目）。作业模板没有按人划分的数据范围：缺省只有
// 持有「查看作业模板」接口权限的人能选；配置为可选全部时谁都能选（只看得到名称）。
type ticketJobTemplateRefs struct {
	templates *bizjob.TemplateUsecase
	authz     *bizsystem.AuthzUsecase
}

// CheckField implements bizticket.RefSource.
func (r ticketJobTemplateRefs) CheckField(_ context.Context, f *bizticket.FormField) (string, error) {
	if f.RefScope == "" {
		f.RefScope = bizticket.RefScopeOwn
	}
	return "", nil
}

func (r ticketJobTemplateRefs) visible(ctx context.Context, userID string, f *bizticket.FormField) (bool, error) {
	if f.RefScope == bizticket.RefScopeAll {
		return true, nil
	}
	return r.authz.Allowed(ctx, userID, bizsystem.OperationCode(jobv1.OperationJobTemplateServiceListJobTemplates))
}

func jobTemplateRefOption(t *bizjob.Template) bizticket.RefOption {
	return bizticket.RefOption{Value: t.ID, Label: t.Name, Description: t.ProjectName}
}

// Options implements bizticket.RefSource.
func (r ticketJobTemplateRefs) Options(ctx context.Context, userID string, f *bizticket.FormField, q bizticket.RefQuery) (items, models []bizticket.RefOption, err error) {
	ok, err := r.visible(ctx, userID, f)
	if err != nil || !ok {
		return nil, nil, err
	}
	enabled := true
	found, _, err := r.templates.List(ctx, userID, bizjob.TemplateFilter{Keyword: q.Keyword, Enabled: &enabled}, 1, int64(q.Limit))
	if err != nil {
		return nil, nil, err
	}
	items = make([]bizticket.RefOption, 0, len(found))
	for _, t := range found {
		items = append(items, jobTemplateRefOption(t))
	}
	return items, nil, nil
}

// Resolve implements bizticket.RefSource：存在且启用的作业模板。
func (r ticketJobTemplateRefs) Resolve(ctx context.Context, userID string, f *bizticket.FormField, ids []string) ([]bizticket.RefOption, error) {
	ok, err := r.visible(ctx, userID, f)
	if err != nil || !ok {
		return nil, err
	}
	out := make([]bizticket.RefOption, 0, len(ids))
	for _, id := range ids {
		t, err := r.templates.Get(ctx, userID, id)
		if errors.Is(err, bizjob.ErrTemplateNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if t.Enabled {
			out = append(out, jobTemplateRefOption(t))
		}
	}
	return out, nil
}
