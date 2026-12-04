package biz

import (
	"context"
	"slices"
	"strings"

	kerrors "github.com/go-kratos/kratos/v3/errors"

	bizcmdb "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	bizmonitor "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/paging"
)

// ---------------------------------------------------------------------------
// CMDB
// ---------------------------------------------------------------------------

type monitorCMDB struct {
	port   *CIPort
	models *bizcmdb.ModelUsecase
}

// NewMonitorCMDB 构造监控域的 CMDB 适配器：资源查看一行转发到 CIPort（权限、数据范围、拓扑展开都在端口里），
// 模型候选项取自 cmdb 域的模型用例。
func NewMonitorCMDB(port *CIPort, models *bizcmdb.ModelUsecase) bizmonitor.CMDB {
	return monitorCMDB{port: port, models: models}
}

// Card implements bizmonitor.CMDB.
func (m monitorCMDB) Card(ctx context.Context, userID, ciID string) (*bizmonitor.CICard, bool, error) {
	ci, exists, err := m.port.Card(ctx, userID, ciID)
	if err != nil || ci == nil {
		return nil, exists, err
	}
	return &bizmonitor.CICard{
		ID: ci.ID, Name: ci.Name, ModelCode: ci.ModelCode, ModelName: ci.ModelName, Env: ci.Env, Status: ci.Status,
		Owner: ci.Owner, OwnerName: ci.OwnerName, Tags: slices.Clone(ci.Tags),
	}, true, nil
}

// Impact implements bizmonitor.CMDB：不可查看的下游只给 ID、名称、层级。
func (m monitorCMDB) Impact(ctx context.Context, userID, ciID string, depth, limit int) ([]bizmonitor.CIImpact, bool, error) {
	hits, truncated, err := m.port.Downstream(ctx, userID, ciID, depth, limit)
	if err != nil {
		return nil, false, err
	}
	out := make([]bizmonitor.CIImpact, 0, len(hits))
	for _, h := range hits {
		item := bizmonitor.CIImpact{ID: h.ID, Name: h.Name, Depth: h.Depth}
		if h.CanView {
			item.ModelCode, item.ModelName, item.CanView = h.ModelCode, h.ModelName, true
		}
		out = append(out, item)
	}
	return out, truncated, nil
}

// Models implements bizmonitor.CMDB：启用的模型，按名称排序。
func (m monitorCMDB) Models(ctx context.Context) ([]bizmonitor.CIModel, error) {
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
