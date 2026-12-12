package biz

import (
	"context"
	"slices"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// maxRawGrants 规整前的 Grant 数上限（规则条数 + 容器平台的集群数）。规整是平方复杂度且在请求路径上，
// 超过即按「范围过于复杂」拒绝，不去算。
const maxRawGrants = 1024

// ScopeInput 范围计算的全部输入（ComputeScope 是纯函数，便于单测）。
type ScopeInput struct {
	// IsAdmin 系统管理员。
	IsAdmin bool
	// Datasource 目标数据源（用到 Kind 与 Spec 的 Mapping / K8sScope / K8sCluster / ClickHouse）。
	Datasource *Datasource
	// Rules 用户各启用角色在该数据源上生效的范围规则（ScopeRuleRepo.ForRoles 的结果）。停用的、属于别的数据源的
	// 规则即使混进来也会被跳过。
	Rules []*ScopeRule
	// K8s 用户在容器平台的范围；只在数据源 k8s_scope=true 时使用。
	K8s []K8sClusterScope
}

// ComputeScope 按 spec §3.2 计算数据范围：
//  1. 系统管理员 → unrestricted；
//  2. 每条规则 = 一个 Grant；
//  3. 数据源 k8s_scope=true 时并入容器平台的范围：全部命名空间可见 → {cluster=c}；部分可见 →
//     {cluster=c, namespace IN [...]}。数据源设了 k8s_cluster 时只取该集群的授权并省去 cluster 条件；
//  4. 条件里用到的标准字段在该数据源没有映射（且不是被 k8s_cluster 省去的 cluster）→ 该 Grant 无法强制，丢弃；
//  5. 规整（tc.NormalizeScope）：任一 Grant 条件为空 → unrestricted，去掉被包含的 Grant，超过 tc.MaxGrants 返回
//     ErrScopeTooComplex。
//
// 第 4 步先于规整：被丢弃的 Grant 不参与「包含」判定，也不占 Grant 上限。
//
// 结果 Scope.Denied()（unrestricted=false 且没有 Grant）= 无权，调用方返回 ErrScopeDenied，不转发到数据面。
// 注意：K8s 为空表示「容器平台里没有任何授权」，不产生 Grant，绝不是不受限。出错时返回的 Scope 恒为无权。
func ComputeScope(in ScopeInput) (tc.Scope, error) {
	if in.IsAdmin {
		return tc.Unrestricted(), nil
	}
	ds := in.Datasource
	if ds == nil {
		return tc.Scope{}, nil
	}
	var grants []tc.Grant
	for _, r := range in.Rules {
		if r == nil || !r.Enabled || (r.DatasourceID != "" && r.DatasourceID != ds.ID) {
			continue
		}
		if g, ok := enforceableGrant(ds, tc.Grant{Conds: r.Conditions}); ok {
			grants = append(grants, g)
		}
	}
	if ds.Spec.K8sScope {
		for _, k := range in.K8s {
			g, ok := k8sGrant(ds, k)
			if !ok {
				continue
			}
			if g, ok = enforceableGrant(ds, g); ok {
				grants = append(grants, g)
			}
		}
	}
	if len(grants) > maxRawGrants {
		return tc.Scope{}, Detail(ErrScopeTooComplex, "data scope has %d grants before merging, at most %d are supported", len(grants), maxRawGrants)
	}
	scope, err := tc.NormalizeScope(grants)
	if err != nil {
		return tc.Scope{}, contractError(err)
	}
	return scope, nil
}

// enforceableGrant 把一个 Grant 换成该数据源上可以强制的形态；ok=false 表示无法强制或匹配不到任何行，应丢弃。
//   - 数据源设了 k8s_cluster（只装这一个集群的数据）：cluster 条件当场判定——取值含该集群则条件恒真、省去，
//     不含则这个 Grant 在该数据源上匹配不到任何行。不论数据源有没有映射 cluster 都这样处理：这里是全链唯一做
//     这个换算的地方，下发给数据面的范围里因此不会有这类数据源的 cluster 条件，数据面（用例层的复核与各适配器的
//     注入）只按收到的范围强制，不认识 k8s_cluster；
//   - 其余条件的字段必须是范围字段且在数据源上有映射（生效的映射，见 tc.EffectiveMapping），否则数据面既注入不了
//     也复核不了，整个 Grant 丢弃（只丢这一个条件等于放宽，绝不能做）。
func enforceableGrant(ds *Datasource, g tc.Grant) (tc.Grant, bool) {
	m := effectiveMapping(ds)
	conds := make([]tc.Cond, 0, len(g.Conds))
	for _, c := range g.Conds {
		if c.Field == tc.StdCluster && ds.Spec.K8sCluster != "" {
			if !slices.Contains(c.Values, ds.Spec.K8sCluster) {
				return tc.Grant{}, false
			}
			continue
		}
		if !tc.IsScopeField(c.Field) || m.Field(c.Field) == "" || len(c.Values) == 0 {
			return tc.Grant{}, false
		}
		conds = append(conds, c)
	}
	return tc.Grant{Conds: conds}, true
}

// k8sGrant 把用户在容器平台一个集群上的范围换成 Grant；ok=false 表示这条范围不产生授权（集群名为空、
// 不是该数据源声明的集群、或没有任何命名空间）。
func k8sGrant(ds *Datasource, k K8sClusterScope) (tc.Grant, bool) {
	if k.ClusterName == "" {
		return tc.Grant{}, false
	}
	// cluster 条件照常带上：数据源设了 k8s_cluster 时由 enforceableGrant 判定并省去（别的集群的授权在那里被丢弃）。
	conds := []tc.Cond{{Field: tc.StdCluster, Values: []string{k.ClusterName}}}
	if !k.AllNamespaces {
		if len(k.Namespaces) == 0 {
			return tc.Grant{}, false
		}
		conds = append(conds, tc.Cond{Field: tc.StdNamespace, Values: slices.Clone(k.Namespaces)})
	}
	return tc.Grant{Conds: conds}, true
}

// ScopeDeps ScopeCalculator 的依赖。
type ScopeDeps struct {
	Roles RoleSource
	Rules ScopeRuleRepo
	K8s   K8sScopeSource
}

// ScopeCalculator 取齐输入并计算调用者在数据源上的数据范围（查询网关、数据源选项、关联解析、可用状态共用）。
// 这是整个模块的授权核心：任何一步取数失败都返回错误与「无权」的 Scope，绝不降级成不受限。
type ScopeCalculator struct {
	d ScopeDeps
}

// NewScopeCalculator new a ScopeCalculator.
func NewScopeCalculator(d ScopeDeps) *ScopeCalculator { return &ScopeCalculator{d: d} }

// For 调用者在该数据源上的数据范围。返回的 Scope 可能是 Denied()：由调用方决定是报 ErrScopeDenied 还是过滤掉。
// 只在数据源 k8s_scope=true 时才去读容器平台的范围。err 非 nil 时 Scope 恒为无权。
func (c *ScopeCalculator) For(ctx context.Context, userID string, ds *Datasource) (tc.Scope, error) {
	if userID == "" || ds == nil {
		return tc.Scope{}, nil
	}
	isAdmin, roleIDs, err := c.d.Roles.EnabledRoleIDs(ctx, userID)
	if err != nil {
		return tc.Scope{}, err
	}
	if isAdmin {
		return tc.Unrestricted(), nil
	}
	// 没有启用的角色：范围规则与容器平台的授权都挂在角色上，不必再查。
	if len(roleIDs) == 0 {
		return tc.Scope{}, nil
	}
	rules, err := c.d.Rules.ForRoles(ctx, roleIDs, ds.ID)
	if err != nil {
		return tc.Scope{}, err
	}
	var k8s []K8sClusterScope
	if ds.Spec.K8sScope {
		if k8s, err = c.d.K8s.K8sScopes(ctx, userID); err != nil {
			return tc.Scope{}, err
		}
	}
	return ComputeScope(ScopeInput{Datasource: ds, Rules: rulesOfRoles(rules, roleIDs), K8s: k8s})
}

// IsAdmin 调用者是否系统管理员（不受数据范围约束）。
func (c *ScopeCalculator) IsAdmin(ctx context.Context, userID string) (bool, error) {
	if userID == "" {
		return false, nil
	}
	admin, _, err := c.d.Roles.EnabledRoleIDs(ctx, userID)
	return admin, err
}

// Visible 从 list 里筛出调用者有数据范围（!Scope.Denied()）的数据源，保持原顺序。角色、规则与容器平台范围各只读一次。
// 范围过于复杂（ErrScopeTooComplex）的数据源仍算可见：调用者确有授权，查询时会得到明确的 400，而不是凭空消失。
func (c *ScopeCalculator) Visible(ctx context.Context, userID string, list []*Datasource) ([]*Datasource, error) {
	if userID == "" || len(list) == 0 {
		return nil, nil
	}
	isAdmin, roleIDs, err := c.d.Roles.EnabledRoleIDs(ctx, userID)
	if err != nil {
		return nil, err
	}
	if isAdmin {
		return slices.Clone(list), nil
	}
	if len(roleIDs) == 0 {
		return nil, nil
	}
	rules, err := c.d.Rules.AllForRoles(ctx, roleIDs)
	if err != nil {
		return nil, err
	}
	rules = rulesOfRoles(rules, roleIDs)
	var k8s []K8sClusterScope
	if slices.ContainsFunc(list, func(ds *Datasource) bool { return ds != nil && ds.Spec.K8sScope }) {
		if k8s, err = c.d.K8s.K8sScopes(ctx, userID); err != nil {
			return nil, err
		}
	}
	out := make([]*Datasource, 0, len(list))
	for _, ds := range list {
		if ds == nil {
			continue
		}
		// ComputeScope 自己按数据源挑规则（datasource_id 为空或等于它）。
		scope, err := ComputeScope(ScopeInput{Datasource: ds, Rules: rules, K8s: k8s})
		if err != nil || !scope.Denied() {
			out = append(out, ds)
		}
	}
	return out, nil
}

// rulesOfRoles 只留下属于这些角色的规则：仓储按角色查，这里再核一遍，免得仓储的条件写错时把别的角色的规则算进来。
func rulesOfRoles(rules []*ScopeRule, roleIDs []string) []*ScopeRule {
	out := make([]*ScopeRule, 0, len(rules))
	for _, r := range rules {
		if r != nil && slices.Contains(roleIDs, r.RoleID) {
			out = append(out, r)
		}
	}
	return out
}
