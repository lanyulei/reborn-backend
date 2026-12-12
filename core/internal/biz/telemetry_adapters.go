package biz

import (
	"context"
	"slices"

	telemetryv1 "github.com/lanyulei/reborn/backend/core/api/telemetry/v1"
	bizk8s "github.com/lanyulei/reborn/backend/core/internal/biz/k8s"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	biztelemetry "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
	kc "github.com/lanyulei/reborn/backend/kit/k8scontract"

	"github.com/google/wire"
)

// 日志链路域（telemetry）的跨域接线：system（角色与是否管理员、显示名、按钮权限）与 k8s（用户可见的集群与
// 命名空间）。单向依赖 telemetry → system / k8s；telemetry 不读其它域的表。
// biztelemetry.RoleSource 由 *bizsystem.AuthzUsecase 直接满足（绑定在 biz.go）。

// TelemetryProviderSet 日志链路域的跨域适配器。
var TelemetryProviderSet = wire.NewSet(NewTelemetryPermissions, NewTelemetryDirectory, NewTelemetryK8sScopes)

// ---------------------------------------------------------------------------
// system：按钮权限 / 显示名
// ---------------------------------------------------------------------------

// telemetryGates 日志链路域的按钮权限：原生查询、导出、查看未脱敏内容（三个权限标记接口），以及编辑数据源
// （测试未保存配置时沿用已保存凭据的前提）。
type telemetryGates struct{ native, export, unmask, updateDatasource bizsystem.PermissionGate }

// NewTelemetryPermissions 构造日志链路域的接口权限判定器（每个都是 AuthzUsecase.Gate 的一行转发，与授权中间件
// 同一口径：超管恒为 true，用户不存在 / 非可用恒为 false）。
func NewTelemetryPermissions(authz *bizsystem.AuthzUsecase) biztelemetry.Permissions {
	return telemetryGates{
		native:           authz.Gate(telemetryv1.OperationTelemetryLogServiceCheckLogNative),
		export:           authz.Gate(telemetryv1.OperationTelemetryLogServiceCheckLogExport),
		unmask:           authz.Gate(telemetryv1.OperationTelemetryMaskServiceCheckUnmask),
		updateDatasource: authz.Gate(telemetryv1.OperationTelemetryDatasourceServiceUpdateTelemetryDatasource),
	}
}

func (g telemetryGates) CanNative(ctx context.Context, userID string) (bool, error) {
	return g.native(ctx, userID)
}

func (g telemetryGates) CanExport(ctx context.Context, userID string) (bool, error) {
	return g.export(ctx, userID)
}

func (g telemetryGates) CanUnmask(ctx context.Context, userID string) (bool, error) {
	return g.unmask(ctx, userID)
}

func (g telemetryGates) CanUpdateDatasource(ctx context.Context, userID string) (bool, error) {
	return g.updateDatasource(ctx, userID)
}

// telemetryDirectory 用户与角色的显示名。
type telemetryDirectory struct {
	dir   *bizsystem.DirectoryUsecase
	roles *bizsystem.RoleUsecase
}

// NewTelemetryDirectory 构造显示名适配器。
func NewTelemetryDirectory(dir *bizsystem.DirectoryUsecase, roles *bizsystem.RoleUsecase) biztelemetry.Directory {
	return telemetryDirectory{dir: dir, roles: roles}
}

// UserNames implements biztelemetry.Directory.
func (d telemetryDirectory) UserNames(ctx context.Context, ids []string) (map[string]string, error) {
	if len(ids) == 0 {
		return map[string]string{}, nil
	}
	return d.dir.UserNames(ctx, ids)
}

// RoleNames implements biztelemetry.Directory：角色不多（全表一次读出再挑），已删除的角色不在结果里。
func (d telemetryDirectory) RoleNames(ctx context.Context, ids []string) (map[string]string, error) {
	out := make(map[string]string, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	allIDs, names, _, err := d.roles.ListRoleRefs(ctx)
	if err != nil {
		return nil, err
	}
	for i, id := range allIDs {
		if slices.Contains(ids, id) {
			out[id] = names[i]
		}
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// k8s：用户可见的集群与命名空间
// ---------------------------------------------------------------------------

// telemetryK8sScopes 把容器平台的角色数据范围（k8s_role_scope）折成「集群名称 → 命名空间」。
type telemetryK8sScopes struct {
	roles  *bizsystem.AuthzUsecase
	grants bizk8s.GrantSource
}

// NewTelemetryK8sScopes 构造容器平台范围适配器。
func NewTelemetryK8sScopes(roles *bizsystem.AuthzUsecase, grants bizk8s.GrantSource) biztelemetry.K8sScopeSource {
	return telemetryK8sScopes{roles: roles, grants: grants}
}

// K8sScopes implements biztelemetry.K8sScopeSource。
//
// 语义照容器平台自己的 bizk8s.NewAccess：一行授权 = 某角色在某集群某命名空间上的档位，namespace 为 "*"
// （kc.AllNamespaces）表示该集群的全部命名空间；用户的范围是其全部启用角色的并集。这里只关心「看得见」，
// 任何档位（含只读）都算。GrantSource 只返回未删除且启用的集群。
//
// 「没有范围」不是「全部」：没有启用角色、或角色在容器平台没有任何授权，返回空切片。系统管理员在容器平台不走
// 角色授权（bizk8s.Access.All），EnabledRoleIDs 对管理员返回空角色，所以这里对管理员同样返回空——管理员不受限
// 由日志链路域范围计算的第一条规则保证，本接口不负责把「管理员」翻译成「全部集群」（也无法枚举）。
//
// 集群用名称而不是 ID：日志 / 链路数据里的 cluster 字段是集群名称。同名集群（名称在未删除行内唯一，正常不会出现）
// 的授权按名称合并。
func (s telemetryK8sScopes) K8sScopes(ctx context.Context, userID string) ([]biztelemetry.K8sClusterScope, error) {
	_, roleIDs, err := s.roles.EnabledRoleIDs(ctx, userID)
	if err != nil {
		return nil, err
	}
	if len(roleIDs) == 0 {
		return nil, nil
	}
	grants, err := s.grants.Grants(ctx, roleIDs)
	if err != nil {
		return nil, err
	}
	return k8sScopesOf(grants), nil
}

// k8sScopesOf 把授权行按集群名称折叠：有 "*" 的集群标记 AllNamespaces（此时不再列命名空间），否则列出去重排序后的
// 命名空间。集群名称或命名空间为空的行丢弃（无法用来约束数据）。结果按集群名称排序。
func k8sScopesOf(grants []*bizk8s.RoleScope) []biztelemetry.K8sClusterScope {
	byName := make(map[string]*biztelemetry.K8sClusterScope, len(grants))
	for _, g := range grants {
		if g == nil || g.ClusterName == "" || g.Namespace == "" {
			continue
		}
		sc := byName[g.ClusterName]
		if sc == nil {
			sc = &biztelemetry.K8sClusterScope{ClusterName: g.ClusterName}
			byName[g.ClusterName] = sc
		}
		if g.Namespace == kc.AllNamespaces {
			sc.AllNamespaces = true
			continue
		}
		sc.Namespaces = append(sc.Namespaces, g.Namespace)
	}
	out := make([]biztelemetry.K8sClusterScope, 0, len(byName))
	for _, sc := range byName {
		if sc.AllNamespaces {
			sc.Namespaces = nil
		} else {
			slices.Sort(sc.Namespaces)
			sc.Namespaces = slices.Compact(sc.Namespaces)
		}
		out = append(out, *sc)
	}
	slices.SortFunc(out, func(a, b biztelemetry.K8sClusterScope) int {
		if a.ClusterName < b.ClusterName {
			return -1
		}
		if a.ClusterName > b.ClusterName {
			return 1
		}
		return 0
	})
	return out
}
