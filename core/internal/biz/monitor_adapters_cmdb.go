package biz

import (
	"context"
	"slices"
	"strings"

	cmdbv1 "github.com/lanyulei/reborn/backend/core/api/cmdb/v1"

	kerrors "github.com/go-kratos/kratos/v3/errors"

	bizcmdb "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	bizmonitor "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/paging"
)

// ---------------------------------------------------------------------------
// CMDB
// ---------------------------------------------------------------------------

// monitorImpactScan 展开影响面时向 CMDB 读取的拓扑节点数上限（cmdb 域自身的上限）。
const monitorImpactScan = bizcmdb.TopologyMaxNodes

type monitorCMDBViewer struct {
	scopes    *bizcmdb.ScopeUsecase
	cis       *bizcmdb.CIUsecase
	relations *bizcmdb.RelationUsecase
	topology  []bizmonitor.TopologyRelation
}

// NewMonitorCMDBViewer 构造监控域的 CMDB 资源查看适配器。
func NewMonitorCMDBViewer(scopes *bizcmdb.ScopeUsecase, cis *bizcmdb.CIUsecase, relations *bizcmdb.RelationUsecase, c *conf.Monitor) (bizmonitor.CMDBViewer, error) {
	topology, err := bizmonitor.TopologyRelations(c)
	if err != nil {
		return nil, err
	}
	return monitorCMDBViewer{scopes: scopes, cis: cis, relations: relations, topology: topology}, nil
}

// access 调用方在资源管理里的可见性判定：须持有「查询资源详情」接口权限，再按他的 CMDB 数据范围逐个判断。
// 没有接口权限时返回恒假的判定。
func (m monitorCMDBViewer) access(ctx context.Context, userID string) (func(modelCode, env string) bool, error) {
	ok, err := m.scopes.Allowed(ctx, userID, bizsystem.OperationCode(cmdbv1.OperationCmdbCIServiceGetCI))
	if err != nil {
		return nil, err
	}
	if !ok {
		return func(string, string) bool { return false }, nil
	}
	scope, err := m.scopes.Resolve(ctx, userID)
	if err != nil {
		return nil, err
	}
	return scope.Allows, nil
}

// Card implements bizmonitor.CMDBViewer.
func (m monitorCMDBViewer) Card(ctx context.Context, userID, ciID string) (*bizmonitor.CICard, bool, error) {
	ci, err := m.cis.GetByID(ctx, ciID)
	if kerrors.Is(err, bizcmdb.ErrCINotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	allows, err := m.access(ctx, userID)
	if err != nil {
		return nil, false, err
	}
	if !allows(ci.ModelCode, ci.Env) {
		return nil, true, nil
	}
	return &bizmonitor.CICard{
		ID: ci.ID, Name: ci.Name, ModelCode: ci.ModelCode, ModelName: ci.ModelName, Env: ci.Env, Status: ci.Status,
		Owner: ci.Owner, OwnerName: ci.OwnerName, Tags: slices.Clone(ci.Tags),
	}, true, nil
}

// Impact implements bizmonitor.CMDBViewer。先向 CMDB 读出资源周围的拓扑（不分方向、至多三层），再只沿
// 配置的拓扑关系、按「上游 → 下游」的方向在内存里展开——CMDB 的拓扑接口只能按 src → dst 一个方向过滤，
// 而拓扑关系里上游可能在任一侧（如 uplink 的上游是 dst）。
func (m monitorCMDBViewer) Impact(ctx context.Context, userID, ciID string, depth, limit int) ([]bizmonitor.CIImpact, bool, error) {
	nodes, edges, truncated, err := m.relations.Neighbors(ctx, ciID, "", bizcmdb.TopologyMaxDepth, monitorImpactScan)
	if kerrors.Is(err, bizcmdb.ErrCINotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	allows, err := m.access(ctx, userID)
	if err != nil {
		return nil, false, err
	}
	byID := make(map[string]*bizcmdb.TopologyNode, len(nodes))
	for _, n := range nodes {
		byID[n.ID] = n
	}
	down := make(map[string][]string, len(edges))
	for _, e := range edges {
		i := slices.IndexFunc(m.topology, func(r bizmonitor.TopologyRelation) bool { return r.TypeCode == e.TypeCode })
		if i < 0 {
			continue
		}
		up, lower := e.SrcID, e.DstID
		if !m.topology[i].UpstreamSrc {
			up, lower = e.DstID, e.SrcID
		}
		down[up] = append(down[up], lower)
	}
	seen := map[string]struct{}{ciID: {}}
	frontier := []string{ciID}
	out := make([]bizmonitor.CIImpact, 0, 16)
	for level := 1; level <= depth && len(frontier) > 0; level++ {
		var layer []bizmonitor.CIImpact
		for _, cur := range frontier {
			for _, id := range down[cur] {
				n := byID[id]
				if _, dup := seen[id]; dup || n == nil {
					continue
				}
				seen[id] = struct{}{}
				item := bizmonitor.CIImpact{ID: n.ID, Name: n.Name, Depth: int32(level)} // #nosec G115 -- 层数至多 3
				if allows(n.ModelCode, n.Env) {
					item.ModelCode, item.ModelName, item.CanView = n.ModelCode, n.ModelName, true
				}
				layer = append(layer, item)
			}
		}
		slices.SortStableFunc(layer, func(a, b bizmonitor.CIImpact) int { return strings.Compare(a.Name, b.Name) })
		frontier = frontier[:0]
		for _, item := range layer {
			frontier = append(frontier, item.ID)
		}
		out = append(out, layer...)
	}
	if len(out) > limit {
		return out[:limit], true, nil
	}
	return out, truncated, nil
}

type monitorCMDBCatalog struct {
	models *bizcmdb.ModelUsecase
}

// NewMonitorCMDBCatalog 构造监控域的 CMDB 模型候选项适配器。
func NewMonitorCMDBCatalog(models *bizcmdb.ModelUsecase) bizmonitor.CMDBCatalog {
	return monitorCMDBCatalog{models: models}
}

// Models implements bizmonitor.CMDBCatalog：启用的模型，按名称排序。
func (m monitorCMDBCatalog) Models(ctx context.Context) ([]bizmonitor.CIModel, error) {
	enabled := bizcmdb.ModelStatusEnabled
	models, err := monitorPages(func(page, pageSize int64) ([]*bizcmdb.Model, int64, error) {
		return m.models.ListModels(ctx, bizcmdb.ModelFilter{Status: &enabled}, page, pageSize)
	})
	if err != nil {
		return nil, err
	}
	out := make([]bizmonitor.CIModel, 0, len(models))
	for _, md := range models {
		out = append(out, bizmonitor.CIModel{Code: md.Code, Name: md.Name})
	}
	slices.SortStableFunc(out, func(a, b bizmonitor.CIModel) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

// 资源索引同步读取拓扑关系时的上限：有这类关系的上游资源数、读到的关系条数。超出即报告「不完整」，
// 同步方保留上一次的结果。
const (
	monitorTopologyUpstreams = 5000
	monitorTopologyEdges     = 200000
)

type monitorCISource struct {
	cis       *bizcmdb.CIUsecase
	relations *bizcmdb.RelationUsecase
	topology  []bizmonitor.TopologyRelation
}

// NewMonitorCISource 构造监控域资源索引的同步来源。
func NewMonitorCISource(cis *bizcmdb.CIUsecase, relations *bizcmdb.RelationUsecase, c *conf.Monitor) (bizmonitor.CISource, error) {
	topology, err := bizmonitor.TopologyRelations(c)
	if err != nil {
		return nil, err
	}
	return monitorCISource{cis: cis, relations: relations, topology: topology}, nil
}

// Page implements bizmonitor.CISource：CMDB 资源列表的键集分页（更新时间倒序），不统计总数。敏感属性在
// CMDB 的读路径上已是掩码（同步方不收掩码）。
func (m monitorCISource) Page(ctx context.Context, deleted bool, cursor string, limit int) ([]bizmonitor.SourceCI, string, error) {
	items, _, err := m.cis.List(ctx, bizcmdb.CIFilter{Cursor: cursor, NoCount: true, Deleted: deleted}, 1, int64(limit))
	if err != nil {
		return nil, "", err
	}
	out := make([]bizmonitor.SourceCI, 0, len(items))
	for _, ci := range items {
		out = append(out, bizmonitor.SourceCI{
			ID: ci.ID, ModelCode: ci.ModelCode, Name: ci.Name, Env: ci.Env, Status: ci.Status, Owner: ci.Owner,
			Tags: ci.Tags, Attrs: ci.Attrs, UpdateTime: ci.UpdateTime,
		})
	}
	next := ""
	if len(items) > 0 && len(items) >= min(limit, int(paging.MaxPageSize)) {
		next = bizcmdb.EncodeCursor(items[len(items)-1])
	}
	return out, next, nil
}

// Upstreams implements bizmonitor.CISource。CMDB 没有「按关系类型列出全部关系」的公开方法：对每种拓扑关系，
// 先列出处在上游一侧的资源（资源列表的关联条件），再逐个读它的对端（下游）。调用次数 = 上游资源数 ×
// 每个上游的下游页数——上游（宿主机、交换机）通常远少于下游。
func (m monitorCISource) Upstreams(ctx context.Context) (map[string][]string, bool, error) {
	direct := map[string][]string{}
	upstreams, edges := 0, 0
	for _, rel := range m.topology {
		// 上游在 src 一侧：上游资源是关系的发出方（outgoing），它的对端即下游。
		direction := bizcmdb.DirectionIncoming
		if rel.UpstreamSrc {
			direction = bizcmdb.DirectionOutgoing
		}
		filter := bizcmdb.CIFilter{RelType: rel.TypeCode, RelDirection: direction, NoCount: true}
		for {
			ups, _, err := m.cis.List(ctx, filter, 1, paging.MaxPageSize)
			if err != nil {
				return nil, false, err
			}
			for _, up := range ups {
				if upstreams++; upstreams > monitorTopologyUpstreams {
					return direct, false, nil
				}
				for page := int64(1); ; page++ {
					related, _, err := m.relations.ListRelated(ctx, up.ID, rel.TypeCode, direction, "", page, paging.MaxPageSize)
					if kerrors.Is(err, bizcmdb.ErrCINotFound) || kerrors.Is(err, bizcmdb.ErrRelationTypeNotFound) {
						break // 读的过程中资源或关系类型被删除
					}
					if err != nil {
						return nil, false, err
					}
					for _, r := range related {
						if edges++; edges > monitorTopologyEdges {
							return direct, false, nil
						}
						if !slices.Contains(direct[r.CI.ID], up.ID) {
							direct[r.CI.ID] = append(direct[r.CI.ID], up.ID)
						}
					}
					if int64(len(related)) < paging.MaxPageSize {
						break
					}
				}
			}
			if int64(len(ups)) < paging.MaxPageSize {
				break
			}
			filter.Cursor = bizcmdb.EncodeCursor(ups[len(ups)-1])
		}
	}
	return direct, true, nil
}
