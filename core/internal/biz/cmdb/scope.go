package biz

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/paging"
)

// RoleScope 角色数据范围。cmdb_role_scope 没有单独的「不限」列：已配置且 ModelCodes 为空的行
// 就是显式的「类型不限」标记（Envs 为空同理表示环境不限）。没有行的角色不贡献任何范围。
type RoleScope struct {
	RoleID     string
	ModelCodes []string
	Envs       []string
	UpdateUser string
	UpdateTime time.Time
}

// ScopeGrant 一个角色授予的范围：类型与环境要同时落在同一条里才算可见。
type ScopeGrant struct {
	// Models 可见类型；nil = 类型不限。
	Models []string `json:"m"`
	// Envs 可见环境；nil = 环境不限。
	Envs []string `json:"e"`
}

// allows 报告资源是否落在这一条授权里。
func (g ScopeGrant) allows(modelCode, env string) bool {
	return (g.Models == nil || slices.Contains(g.Models, modelCode)) && (g.Envs == nil || slices.Contains(g.Envs, env))
}

// Scope 用户有效数据范围：各启用角色的范围逐条保留（Grants），资源要落在其中某一个角色的
// 「类型 × 环境」里才可见。
//
// 此前各角色的类型、环境分别取并集再组合：角色 A（主机 × 测试）加角色 B（数据库 × 生产）的人能看到并
// 修改「主机 × 生产」——哪个角色都没授过的组合。
//
// Models / Envs / ModelUnrestricted / EnvUnrestricted 是各条授权在单个维度上的并集，只回答「这个类型
// （或环境）有没有可能可见」：用来给前端回显、提前拒绝整个维度都不可见的请求、在 SQL 里做能走索引的
// 粗筛。单凭它们不能判定一个资源可见——判定用 Allows，查询另叠 GrantFilter。
type Scope struct {
	// Unrestricted 完全不限：超管，或某个角色的范围为「类型不限且环境不限」。
	Unrestricted bool
	// Grants 逐角色的授权。nil 表示调用方手工构造了只有并集的范围（仅测试），此时按并集判定。
	Grants []ScopeGrant
	// ModelUnrestricted 存在类型不限的授权；为真时忽略 Models。
	ModelUnrestricted bool
	// Models 各授权可见类型的并集；ModelUnrestricted=true 时忽略。
	Models map[string]struct{}
	// Envs 各授权可见环境的并集；EnvUnrestricted=true 时忽略。
	Envs            map[string]struct{}
	EnvUnrestricted bool
}

// AllowsModel 报告类型是否可能可见（在某条授权里；不看环境）。
func (s Scope) AllowsModel(code string) bool {
	if s.Unrestricted || s.ModelUnrestricted {
		return true
	}
	_, ok := s.Models[code]
	return ok
}

// AllowsEnv 报告环境是否可能可见（在某条授权里；不看类型。空环境视为"未分环境"，仅环境不限时可见）。
func (s Scope) AllowsEnv(env string) bool {
	if s.Unrestricted || s.EnvUnrestricted {
		return true
	}
	_, ok := s.Envs[env]
	return ok
}

// Allows 报告资源是否在范围内：类型与环境须落在同一条授权里。
func (s Scope) Allows(modelCode, env string) bool {
	if s.Unrestricted {
		return true
	}
	if s.Grants == nil {
		return s.AllowsModel(modelCode) && s.AllowsEnv(env)
	}
	return slices.ContainsFunc(s.Grants, func(g ScopeGrant) bool { return g.allows(modelCode, env) })
}

// ModelsIn 在某个环境里可见的类型：all = 该环境下类型不限；否则是类型列表（空 = 该环境下什么都看不到）。
func (s Scope) ModelsIn(env string) (models []string, all bool) {
	if s.Unrestricted {
		return nil, true
	}
	if s.Grants == nil {
		if !s.AllowsEnv(env) {
			return []string{}, false
		}
		if s.ModelUnrestricted {
			return nil, true
		}
		return scopeKeyList(s.Models), false
	}
	models = []string{}
	for _, g := range s.Grants {
		if g.Envs != nil && !slices.Contains(g.Envs, env) {
			continue
		}
		if g.Models == nil {
			return nil, true
		}
		for _, m := range g.Models {
			if !slices.Contains(models, m) {
				models = append(models, m)
			}
		}
	}
	return models, false
}

// GrantFilter 查询时除并集粗筛之外还要叠加的逐条授权；nil = 不必叠加（并集已经精确：不限、只有一条
// 授权、或各条授权在某个维度上完全相同）。
func (s Scope) GrantFilter() []ScopeGrant {
	if s.Unrestricted || len(s.Grants) < 2 {
		return nil
	}
	sameModels, sameEnvs := true, true
	for _, g := range s.Grants[1:] {
		sameModels = sameModels && sameSet(g.Models, s.Grants[0].Models)
		sameEnvs = sameEnvs && sameSet(g.Envs, s.Grants[0].Envs)
	}
	if sameModels || sameEnvs {
		return nil
	}
	return s.Grants
}

// ScopeFilter 数据范围落到查询里的形态：ModelCodes / Envs 是能走索引的并集粗筛（nil = 该维度不限，
// 非 nil 的空集合 = 什么都看不到），Grants 非空时资源还须落在其中某一条授权里。零值 = 不叠加任何范围。
type ScopeFilter struct {
	ModelCodes []string
	Envs       []string
	Grants     []ScopeGrant
}

// IsZero 报告是否不叠加任何范围。
func (f ScopeFilter) IsZero() bool {
	return f.ModelCodes == nil && f.Envs == nil && len(f.Grants) == 0
}

// Matches 报告资源是否通过这组过滤（仓储 SQL 的参照语义；内存桩用它保持同一口径）。
func (f ScopeFilter) Matches(modelCode, env string) bool {
	if (f.ModelCodes != nil && !slices.Contains(f.ModelCodes, modelCode)) || (f.Envs != nil && !slices.Contains(f.Envs, env)) {
		return false
	}
	return GrantsAllow(f.Grants, modelCode, env)
}

// GrantsAllow 报告资源是否落在某一条授权里；没有授权（不叠加）恒为真。
func GrantsAllow(grants []ScopeGrant, modelCode, env string) bool {
	return len(grants) == 0 || slices.ContainsFunc(grants, func(g ScopeGrant) bool { return g.allows(modelCode, env) })
}

// Filter 数据范围的查询形态；完全不限时是零值。
func (s Scope) Filter() ScopeFilter {
	if s.Unrestricted {
		return ScopeFilter{}
	}
	f := ScopeFilter{Grants: s.GrantFilter()}
	if !s.ModelUnrestricted {
		f.ModelCodes = scopeKeyList(s.Models)
	}
	if !s.EnvUnrestricted {
		f.Envs = scopeKeyList(s.Envs)
	}
	return f
}

// sameSet 两个集合是否相同（nil 表示不限，只与 nil 相同）。
func sameSet(a, b []string) bool {
	if (a == nil) != (b == nil) || len(a) != len(b) {
		return false
	}
	for _, x := range a {
		if !slices.Contains(b, x) {
			return false
		}
	}
	return true
}

// ScopeRepo 角色范围仓储接口。
type ScopeRepo interface {
	// ListByRoles 按角色 ID 读取已配置的范围（未配置的角色不在结果里）。
	ListByRoles(ctx context.Context, roleIDs []string) ([]*RoleScope, error)
	ListAll(ctx context.Context) ([]*RoleScope, error)
	Upsert(ctx context.Context, scope *RoleScope) error
	// Delete 删除角色的范围配置（幂等）。
	Delete(ctx context.Context, roleID string) error
}

// RoleSource 跨域窄接口：用户启用角色（system 域 AuthzUsecase 实现）。
type RoleSource interface {
	// EnabledRoleIDs 超管返回 (true, nil)；非可用用户返回 (false, 空)。
	EnabledRoleIDs(ctx context.Context, userID string) (isAdmin bool, roleIDs []string, err error)
	// Allowed 用户是否持有某接口操作的权限（operationCode 为操作的稳定标识）。
	Allowed(ctx context.Context, userID, operationCode string) (bool, error)
}

// RoleDirectory 跨域窄接口：全部未删除角色的 ID/名称/编码（system 域 RoleUsecase 实现）。
type RoleDirectory interface {
	ListRoleRefs(ctx context.Context) (ids, names, codes []string, err error)
}

// ScopeUsecase 数据范围用例：解析用户有效范围、维护角色范围。
type ScopeUsecase struct {
	scopes ScopeRepo
	roles  RoleSource
	dir    RoleDirectory
	models ModelRepo
}

// NewScopeUsecase new a ScopeUsecase.
func NewScopeUsecase(scopes ScopeRepo, roles RoleSource, dir RoleDirectory, models ModelRepo) *ScopeUsecase {
	return &ScopeUsecase{scopes: scopes, roles: roles, dir: dir, models: models}
}

// SelfRolePrefix 容器平台自助授权的用户专属角色标识前缀（k8s_self_<用户 ID>）：这类角色只承载
// 集群数据范围，不参与 CMDB 范围解析（即便有人给它配了范围行也忽略）。
const SelfRolePrefix = "k8s_self_"

// Resolve 解析用户有效范围（fail-closed）：超管不限；否则只看启用角色里配置了范围行的那些——
// 没有范围行的角色不贡献任何范围；范围行存在且类型为空 → 类型不限（见 RoleScope）；
// 环境同理。各角色的范围逐条保留，资源须落在某一个角色的「类型 × 环境」里；某个角色类型与环境都不限
// 才是完全不限。k8s_self_ 前缀的专属角色一律跳过。非可用用户 / 无启用角色 / 全部角色
// 未配置 → 受限且为空（什么都看不到；接口权限层通常已拒绝）。
func (uc *ScopeUsecase) Resolve(ctx context.Context, userID string) (Scope, error) {
	isAdmin, roleIDs, err := uc.roles.EnabledRoleIDs(ctx, userID)
	if err != nil {
		return Scope{}, err
	}
	if isAdmin {
		return Scope{Unrestricted: true}, nil
	}
	scope := Scope{Grants: []ScopeGrant{}, Models: map[string]struct{}{}, Envs: map[string]struct{}{}}
	if len(roleIDs) == 0 {
		return scope, nil
	}
	configured, err := uc.scopes.ListByRoles(ctx, roleIDs)
	if err != nil {
		return Scope{}, err
	}
	if len(configured) == 0 {
		return scope, nil
	}
	selfRoles, err := uc.selfRoleIDs(ctx)
	if err != nil {
		return Scope{}, err
	}
	for _, rs := range configured {
		if _, skip := selfRoles[rs.RoleID]; skip {
			continue
		}
		grant := ScopeGrant{}
		if len(rs.ModelCodes) == 0 {
			scope.ModelUnrestricted = true // 显式配置的「类型不限」
		} else {
			grant.Models = dedupe(rs.ModelCodes)
		}
		for _, code := range rs.ModelCodes {
			scope.Models[code] = struct{}{}
		}
		if len(rs.Envs) == 0 {
			scope.EnvUnrestricted = true
		} else {
			grant.Envs = dedupe(rs.Envs)
		}
		for _, env := range rs.Envs {
			scope.Envs[env] = struct{}{}
		}
		if grant.Models == nil && grant.Envs == nil {
			return Scope{Unrestricted: true}, nil // 这个角色类型与环境都不限
		}
		scope.Grants = append(scope.Grants, grant)
	}
	return scope, nil
}

// dedupe 去重并排序（不改入参）。
func dedupe(items []string) []string {
	out := slices.Clone(items)
	slices.Sort(out)
	return slices.Compact(out)
}

// AllModelCodes 全部类型的编码（类型不限时回显给前端：前端按 modelCodes 过滤可见类型）。
func (uc *ScopeUsecase) AllModelCodes(ctx context.Context) ([]string, error) {
	out := []string{}
	for page := int64(1); ; page++ {
		items, _, err := uc.models.List(ctx, ModelFilter{}, page, paging.MaxPageSize)
		if err != nil {
			return nil, err
		}
		for _, m := range items {
			out = append(out, m.Code)
		}
		if len(items) < int(paging.MaxPageSize) {
			return out, nil
		}
	}
}

// selfRoleIDs 当前全部 k8s_self_ 专属角色的 ID 集合；未装配角色目录（仅测试）时为空。
func (uc *ScopeUsecase) selfRoleIDs(ctx context.Context) (map[string]struct{}, error) {
	out := map[string]struct{}{}
	if uc.dir == nil {
		return out, nil
	}
	ids, _, codes, err := uc.dir.ListRoleRefs(ctx)
	if err != nil {
		return nil, err
	}
	for i, code := range codes {
		if i < len(ids) && strings.HasPrefix(code, SelfRolePrefix) {
			out[ids[i]] = struct{}{}
		}
	}
	return out, nil
}

// ListRoleScopes 全部角色及其范围（未配置 = 空）。
func (uc *ScopeUsecase) ListRoleScopes(ctx context.Context) (ids, names, codes []string, scopes map[string]*RoleScope, err error) {
	ids, names, codes, err = uc.dir.ListRoleRefs(ctx)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	all, err := uc.scopes.ListAll(ctx)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	scopes = make(map[string]*RoleScope, len(all))
	for _, rs := range all {
		scopes[rs.RoleID] = rs
	}
	return ids, names, codes, scopes, nil
}

// SetRoleScope 设置角色范围：角色须存在，类型编码须存在。
func (uc *ScopeUsecase) SetRoleScope(ctx context.Context, actor Actor, roleID string, modelCodes, envs []string) (*RoleScope, error) {
	ids, _, _, err := uc.dir.ListRoleRefs(ctx)
	if err != nil {
		return nil, err
	}
	if !slices.Contains(ids, roleID) {
		return nil, ErrRoleNotFound
	}
	for _, code := range modelCodes {
		if _, err := uc.models.Get(ctx, code); err != nil {
			return nil, err
		}
	}
	rs := &RoleScope{RoleID: roleID, ModelCodes: slices.Clone(modelCodes), Envs: slices.Clone(envs), UpdateUser: actor.UserID, UpdateTime: time.Now()}
	if rs.ModelCodes == nil {
		rs.ModelCodes = []string{}
	}
	if rs.Envs == nil {
		rs.Envs = []string{}
	}
	if err := uc.scopes.Upsert(ctx, rs); err != nil {
		return nil, err
	}
	return rs, nil
}

// RemoveRoleScope 收回角色的数据范围：删除配置，之后该角色不贡献任何可见范围。
//
// 「把类型全部取消勾选再保存」得到的是「类型不限」而不是收回（空列表就是不限的标记，见 RoleScope）；
// 要收回只能删掉这一行。角色须存在；本来就没有配置时是空操作。
func (uc *ScopeUsecase) RemoveRoleScope(ctx context.Context, roleID string) error {
	ids, _, _, err := uc.dir.ListRoleRefs(ctx)
	if err != nil {
		return err
	}
	if !slices.Contains(ids, roleID) {
		return ErrRoleNotFound
	}
	return uc.scopes.Delete(ctx, roleID)
}

// Allowed 用户是否持有某接口操作的权限（一个接口的行为需要以另一个接口的权限为前提时用）。
func (uc *ScopeUsecase) Allowed(ctx context.Context, userID, operationCode string) (bool, error) {
	return uc.roles.Allowed(ctx, userID, operationCode)
}
