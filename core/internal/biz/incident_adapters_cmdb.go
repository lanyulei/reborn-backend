package biz

import (
	"context"
	"slices"
	"strings"
	"time"

	bizcmdb "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	bizincident "github.com/lanyulei/reborn/backend/core/internal/biz/incident"
	bizmonitor "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/core/internal/conf"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

// ---------------------------------------------------------------------------
// cmdb
// ---------------------------------------------------------------------------

type incidentCMDB struct {
	cis       *bizcmdb.CIUsecase
	relations *bizcmdb.RelationUsecase
	scopes    *bizcmdb.ScopeUsecase
	topology  []bizmonitor.TopologyRelation
}

// NewIncidentCMDB 构造资源目录适配器（拓扑方向沿用 monitor.topology_relations 配置）。
func NewIncidentCMDB(cis *bizcmdb.CIUsecase, relations *bizcmdb.RelationUsecase, scopes *bizcmdb.ScopeUsecase, c *conf.Monitor) (bizincident.CMDB, error) {
	topology, err := bizmonitor.TopologyRelations(c)
	if err != nil {
		return nil, err
	}
	return incidentCMDB{cis: cis, relations: relations, scopes: scopes, topology: topology}, nil
}

func cardOf(ci *bizcmdb.CI) *bizincident.CICard {
	card := &bizincident.CICard{ID: ci.ID, Name: ci.Name, ModelCode: ci.ModelCode, ModelName: ci.ModelName, Env: ci.Env, Status: ci.Status, OwnerName: ci.OwnerName, Attrs: ci.Attrs}
	if ci.OwnerName != "" {
		card.OwnerID = ci.Owner
	}
	return card
}

// Cards implements bizincident.CMDB：一条语句批量读取（CIUsecase.GetByIDs），一次至多
// bizincident.MaxCardsPerLookup 个。结果按入参顺序排列、不存在（含已删除）的不在结果中——与此前逐个
// GetByID 的结果相同，只是把至多 200 次往返并成了 1 次。
func (m incidentCMDB) Cards(ctx context.Context, ids []string) ([]*bizincident.CICard, error) {
	ids = ids[:min(len(ids), bizincident.MaxCardsPerLookup)]
	out := make([]*bizincident.CICard, 0, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	items, err := m.cis.GetByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	byID := make(map[string]*bizcmdb.CI, len(items))
	for _, ci := range items {
		byID[ci.ID] = ci
	}
	for _, id := range ids {
		ci := byID[id]
		if ci == nil {
			// 库里返回的是小写规范形式；入参带大写时逐个读取照样能读到，这里保持一致。
			ci = byID[strings.ToLower(id)]
		}
		if ci != nil {
			out = append(out, cardOf(ci))
		}
	}
	return out, nil
}

// edgesDown 把拓扑边按配置的方向整理成「上游 → 下游」。
func (m incidentCMDB) edgesDown(edges []*bizcmdb.TopologyEdge) (down, up map[string][]string) {
	down, up = map[string][]string{}, map[string][]string{}
	for _, e := range edges {
		i := slices.IndexFunc(m.topology, func(r bizmonitor.TopologyRelation) bool { return r.TypeCode == e.TypeCode })
		if i < 0 {
			continue
		}
		upper, lower := e.SrcID, e.DstID
		if !m.topology[i].UpstreamSrc {
			upper, lower = e.DstID, e.SrcID
		}
		down[upper] = append(down[upper], lower)
		up[lower] = append(up[lower], upper)
	}
	return down, up
}

// Downstream implements bizincident.CMDB.
func (m incidentCMDB) Downstream(ctx context.Context, ciID string, depth, limit int) ([]*bizincident.CINode, bool, error) {
	nodes, edges, truncated, err := m.relations.Neighbors(ctx, ciID, "", bizcmdb.TopologyMaxDepth, bizcmdb.TopologyMaxNodes)
	if kerrors.Is(err, bizcmdb.ErrCINotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	byID := make(map[string]*bizcmdb.TopologyNode, len(nodes))
	for _, n := range nodes {
		byID[n.ID] = n
	}
	down, _ := m.edgesDown(edges)
	seen := map[string]struct{}{ciID: {}}
	frontier := []string{ciID}
	out := make([]*bizincident.CINode, 0, 16)
	for level := 1; level <= depth && len(frontier) > 0; level++ {
		var next []string
		for _, cur := range frontier {
			for _, id := range down[cur] {
				n := byID[id]
				if _, dup := seen[id]; dup || n == nil {
					continue
				}
				seen[id] = struct{}{}
				out = append(out, &bizincident.CINode{ID: n.ID, Name: n.Name, ModelCode: n.ModelCode, ModelName: n.ModelName, Depth: int32(level), Via: ciID}) // #nosec G115 -- 层数至多 3
				next = append(next, id)
				if len(out) >= limit {
					return out, true, nil
				}
			}
		}
		frontier = next
	}
	return out, truncated, nil
}

// Upstream implements bizincident.CMDB.
func (m incidentCMDB) Upstream(ctx context.Context, ciID string) ([]string, error) {
	_, edges, _, err := m.relations.Neighbors(ctx, ciID, "", bizcmdb.TopologyMaxDepth, bizcmdb.TopologyMaxNodes)
	if kerrors.Is(err, bizcmdb.ErrCINotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	_, up := m.edgesDown(edges)
	seen := map[string]struct{}{ciID: {}}
	frontier := []string{ciID}
	var out []string
	for level := 0; level < bizcmdb.TopologyMaxDepth && len(frontier) > 0; level++ {
		var next []string
		for _, cur := range frontier {
			for _, id := range up[cur] {
				if _, dup := seen[id]; dup {
					continue
				}
				seen[id] = struct{}{}
				out = append(out, id)
				next = append(next, id)
			}
		}
		frontier = next
	}
	return out, nil
}

// FindByNames implements bizincident.CMDB：按名称精确匹配（关键字搜索后再筛）。
func (m incidentCMDB) FindByNames(ctx context.Context, names []string) ([]*bizincident.CICard, error) {
	var out []*bizincident.CICard
	for _, name := range names[:min(len(names), 50)] {
		items, _, err := m.cis.List(ctx, bizcmdb.CIFilter{Keyword: name}, 1, 20)
		if err != nil {
			return nil, err
		}
		for _, ci := range items {
			if strings.EqualFold(ci.Name, name) {
				out = append(out, cardOf(ci))
				break
			}
		}
	}
	return out, nil
}

// Viewer implements bizincident.CMDB：须持有「查询资源详情」接口权限，再按数据范围判断。
func (m incidentCMDB) Viewer(ctx context.Context, userID string) (func(modelCode, env string) bool, error) {
	ok, err := m.scopes.Allowed(ctx, userID, bizsystem.OperationCode("/cmdb.v1.CmdbCIService/GetCI"))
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

// History implements bizincident.CMDB.
func (m incidentCMDB) History(ctx context.Context, ciIDs []string, from, to time.Time, limit int) ([]*bizincident.ChangeItem, error) {
	items, _, err := m.cis.ListHistory(ctx, bizcmdb.HistoryFilter{CIIDs: ciIDs, From: &from, To: &to}, 1, int64(min(limit, 100)))
	if err != nil {
		return nil, err
	}
	out := make([]*bizincident.ChangeItem, 0, len(items))
	for _, h := range items {
		out = append(out, &bizincident.ChangeItem{
			Domain: "cmdb", Kind: h.Action, RefID: h.ID, Summary: h.CIName + " " + h.Action, Time: h.CreateTime, OperatorID: h.Operator, CIID: h.CIID,
			URL: "/cmdb/ci/" + h.CIID,
		})
	}
	return out, nil
}
