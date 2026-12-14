package biz

import (
	"context"

	costv1 "github.com/lanyulei/reborn/backend/core/api/cost/v1"
	bizcost "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"

	"github.com/google/wire"
)

// 成本域（cost）的跨域接线：system（「查看全部成本」的接口权限、部门树）、cmdb（按资源标识查资源，
// 见 cost_adapters_cmdb.go）与 monitor（低利用率识别的指标查询，见 cost_adapters_monitor.go）。
// 单向依赖 cost → system / cmdb / monitor；cost 不读其它域的表。

// CostProviderSet 成本域的跨域适配器。
var CostProviderSet = wire.NewSet(NewCostPermissions, NewCostDepts, NewCostCILookup, NewCostCloudAssets, NewCostMetrics, NewCostLineRetention)

// costGates 成本域的接口权限：查看全部成本（权限标记接口）。
type costGates struct{ viewAll bizsystem.PermissionGate }

// NewCostPermissions 构造成本域的接口权限判定器（AuthzUsecase.Gate 的一行转发，与授权中间件同一口径）。
func NewCostPermissions(authz *bizsystem.AuthzUsecase) bizcost.Permissions {
	return costGates{viewAll: authz.Gate(costv1.OperationCostReportServiceCheckCostViewAll)}
}

// CanViewAll implements bizcost.Permissions.
func (g costGates) CanViewAll(ctx context.Context, userID string) (bool, error) {
	return g.viewAll(ctx, userID)
}

// costDepts 部门树的只读视图。部门不多（整棵树一次读出，在内存里展开下级）。
type costDepts struct{ depts *bizsystem.DeptUsecase }

// NewCostDepts 构造部门适配器。
func NewCostDepts(depts *bizsystem.DeptUsecase) bizcost.Depts { return costDepts{depts: depts} }

// deptTree 一次读出的部门树。
type deptTree struct {
	all      []*bizsystem.Dept
	children map[string][]string
}

func (d costDepts) tree(ctx context.Context) (*deptTree, error) {
	all, err := d.depts.List(ctx)
	if err != nil {
		return nil, err
	}
	t := &deptTree{all: all, children: make(map[string][]string, len(all))}
	for _, dept := range all {
		t.children[dept.ParentID] = append(t.children[dept.ParentID], dept.ID)
	}
	return t, nil
}

// expand roots 连同全部下级（去重，保持首次出现的顺序）。
func (t *deptTree) expand(roots []string) []string {
	seen := make(map[string]bool, len(roots))
	out := make([]string, 0, len(roots))
	queue := append([]string(nil), roots...)
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		if seen[id] {
			continue
		}
		seen[id] = true
		out = append(out, id)
		queue = append(queue, t.children[id]...)
	}
	return out
}

// VisibleTo implements bizcost.Depts：用户所在的部门与他负责的部门，连同它们的全部下级。
func (d costDepts) VisibleTo(ctx context.Context, userID string) ([]string, error) {
	if userID == "" {
		return []string{}, nil
	}
	t, err := d.tree(ctx)
	if err != nil {
		return nil, err
	}
	memberOf, err := d.depts.UserDepts(ctx, []string{userID})
	if err != nil {
		return nil, err
	}
	roots := make([]string, 0, 4)
	for _, m := range memberOf[userID] {
		roots = append(roots, m.ID)
	}
	for _, dept := range t.all {
		for _, l := range dept.Leaders {
			if l.UserID == userID {
				roots = append(roots, dept.ID)
				break
			}
		}
	}
	return t.expand(roots), nil
}

// Expand implements bizcost.Depts.
func (d costDepts) Expand(ctx context.Context, ids []string) ([]string, error) {
	if len(ids) == 0 {
		return []string{}, nil
	}
	t, err := d.tree(ctx)
	if err != nil {
		return nil, err
	}
	return t.expand(ids), nil
}

// Names implements bizcost.Depts.
func (d costDepts) Names(ctx context.Context, ids []string) (map[string]string, error) {
	out := make(map[string]string, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	t, err := d.tree(ctx)
	if err != nil {
		return nil, err
	}
	want := make(map[string]bool, len(ids))
	for _, id := range ids {
		want[id] = true
	}
	for _, dept := range t.all {
		if want[dept.ID] {
			out[dept.ID] = dept.Name
		}
	}
	return out, nil
}
