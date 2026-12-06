package biz

import (
	"context"
	"slices"
	"strings"
	"time"

	cmdbv1 "github.com/lanyulei/reborn/backend/core/api/cmdb/v1"
	bizcmdb "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	bizincident "github.com/lanyulei/reborn/backend/core/internal/biz/incident"
	bizmonitor "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/core/internal/conf"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

// CIPort cmdb 域对其它域的唯一端口：以调用方的身份读资源——接口权限与 CMDB 数据范围在这里解析一次，资源、
// 拓扑的上下游、按名称查找、变更历史都只返回他可见的。incident / monitor / ticket / job / k8s 的窄接口由它、
// 或它的一行转发满足（各消费域不再各自写一份「Resolve 数据范围 → 过滤资源」与拓扑展开）。
//
// 调用方标识为 bizincident.SystemActor 时不做权限与范围过滤（平台自己的后台处理，见该常量的说明）。
type CIPort struct {
	cis       *bizcmdb.CIUsecase
	relations *bizcmdb.RelationUsecase
	scopes    *bizcmdb.ScopeUsecase
	// topology 哪些关系类型算拓扑、上游在哪一侧（部署配置 monitor.topology_relations）。
	topology []bizmonitor.TopologyRelation
}

// NewCIPort 构造 cmdb 端口（拓扑方向沿用 monitor.topology_relations 配置）。
func NewCIPort(cis *bizcmdb.CIUsecase, relations *bizcmdb.RelationUsecase, scopes *bizcmdb.ScopeUsecase, c *conf.Monitor) (*CIPort, error) {
	topology, err := bizmonitor.TopologyRelations(c)
	if err != nil {
		return nil, err
	}
	return &CIPort{cis: cis, relations: relations, scopes: scopes, topology: topology}, nil
}

// 读资源详情 / 列表的接口权限的操作码（与资源管理页、授权中间件同一口径）；空串 = 不检查接口权限。
var (
	opGetCI   = bizsystem.OperationCode(cmdbv1.OperationCmdbCIServiceGetCI)
	opListCIs = bizsystem.OperationCode(cmdbv1.OperationCmdbCIServiceListCIs)
)

// unrestricted 完全不限的范围（系统身份）。
var unrestricted = bizcmdb.Scope{Unrestricted: true}

// scopeFor 解析 userID 的可见范围：operation 非空时先要求持有该接口权限（没有返回 ok = false，什么都不可见；
// 判定经 cmdb 域的 ScopeUsecase 转给 system 域，与授权中间件同一口径）。系统身份不限；空身份（调用方漏传
// viewer）什么都不可见且不读库——uuid 列拿空串查会报 22P02 变成 500。
func (p *CIPort) scopeFor(ctx context.Context, userID, operation string) (bizcmdb.Scope, bool, error) {
	if userID == bizincident.SystemActor {
		return unrestricted, true, nil
	}
	if userID == "" {
		return bizcmdb.Scope{}, false, nil
	}
	if operation != "" {
		ok, err := p.scopes.Allowed(ctx, userID, operation)
		if err != nil || !ok {
			return bizcmdb.Scope{}, false, err
		}
	}
	scope, err := p.scopes.Resolve(ctx, userID)
	return scope, err == nil, err
}

// Scope userID 的 CMDB 数据范围（不检查接口权限：作业目标主机、容器平台的主机查找由各自域的接口授权把关）。
func (p *CIPort) Scope(ctx context.Context, userID string) (bizcmdb.Scope, error) {
	scope, _, err := p.scopeFor(ctx, userID, "")
	return scope, err
}

// ListScope userID 在资源列表里的可见范围：须持有「查询资源列表」接口权限（没有则 ok = false），再按数据范围。
// 工单的关联资源、表单里的资源字段用它。
func (p *CIPort) ListScope(ctx context.Context, userID string) (bizcmdb.Scope, bool, error) {
	return p.scopeFor(ctx, userID, opListCIs)
}

// Viewer userID 在资源管理里的可见性判定：须持有「查询资源详情」接口权限，再按数据范围逐个判断；没有接口
// 权限时返回恒假的判定。
func (p *CIPort) Viewer(ctx context.Context, userID string) (func(modelCode, env string) bool, error) {
	scope, ok, err := p.scopeFor(ctx, userID, opGetCI)
	if err != nil || !ok {
		return func(string, string) bool { return false }, err
	}
	return scope.Allows, nil
}

// Visible 按 ids 的顺序取出范围内的资源（一条语句批量读取）；不存在、已删除、范围外的不在结果中，重复的 ID
// 各出一次。入参带大写时照样读到（库里返回的是小写规范形式）。
func (p *CIPort) Visible(ctx context.Context, scope bizcmdb.Scope, ids []string) ([]*bizcmdb.CI, error) {
	out := make([]*bizcmdb.CI, 0, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	items, err := p.cis.GetByIDs(ctx, ids)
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
			ci = byID[strings.ToLower(id)]
		}
		if ci != nil && scope.Allows(ci.ModelCode, ci.Env) {
			out = append(out, ci)
		}
	}
	return out, nil
}

// Cards 以 userID 的身份批量取资源（Viewer 的口径）：不存在或不可见的不在结果中。
func (p *CIPort) Cards(ctx context.Context, userID string, ids []string) ([]*bizcmdb.CI, error) {
	scope, ok, err := p.scopeFor(ctx, userID, opGetCI)
	if err != nil || !ok {
		return nil, err
	}
	return p.Visible(ctx, scope, ids)
}

// Card 以 userID 的身份读一个资源。exists 表示资源在 CMDB 里仍然存在；ci 为 nil 表示不存在或他不可见。
func (p *CIPort) Card(ctx context.Context, userID, ciID string) (ci *bizcmdb.CI, exists bool, err error) {
	ci, err = p.cis.GetByID(ctx, ciID)
	if kerrors.Is(err, bizcmdb.ErrCINotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	allows, err := p.Viewer(ctx, userID)
	if err != nil {
		return nil, false, err
	}
	if !allows(ci.ModelCode, ci.Env) {
		return nil, true, nil
	}
	return ci, true, nil
}

// CIHit 拓扑展开里的一个资源：所在层级（1 起）、经由哪个资源到达，以及调用方能否查看它。
type CIHit struct {
	*bizcmdb.TopologyNode
	Depth   int32
	Via     string
	CanView bool
}

// neighbors 读出资源周围的拓扑（不分方向、至多三层），按配置的方向整理成「上游 → 下游」与「下游 → 上游」。
// 资源不存在时 nodes 为 nil。
func (p *CIPort) neighbors(ctx context.Context, ciID string) (byID map[string]*bizcmdb.TopologyNode, down, up map[string][]string, truncated bool, err error) {
	nodes, edges, truncated, err := p.relations.Neighbors(ctx, ciID, "", bizcmdb.TopologyMaxDepth, bizcmdb.TopologyMaxNodes)
	if kerrors.Is(err, bizcmdb.ErrCINotFound) {
		return nil, nil, nil, false, nil
	}
	if err != nil {
		return nil, nil, nil, false, err
	}
	byID = make(map[string]*bizcmdb.TopologyNode, len(nodes))
	for _, n := range nodes {
		byID[n.ID] = n
	}
	down, up = map[string][]string{}, map[string][]string{}
	for _, e := range edges {
		i := slices.IndexFunc(p.topology, func(r bizmonitor.TopologyRelation) bool { return r.TypeCode == e.TypeCode })
		if i < 0 {
			continue
		}
		upper, lower := e.SrcID, e.DstID
		if !p.topology[i].UpstreamSrc {
			upper, lower = e.DstID, e.SrcID
		}
		down[upper] = append(down[upper], lower)
		up[lower] = append(up[lower], upper)
	}
	return byID, down, up, truncated, nil
}

// walk 从 ciID 出发沿 next 逐层展开至多 depth 层，每层按名称排序；每个节点只出现一次。
func walk(byID map[string]*bizcmdb.TopologyNode, next map[string][]string, ciID string, depth int, allows func(modelCode, env string) bool) []CIHit {
	seen := map[string]struct{}{ciID: {}}
	frontier := []string{ciID}
	out := make([]CIHit, 0, 16)
	for level := 1; level <= depth && len(frontier) > 0; level++ {
		var layer []CIHit
		for _, cur := range frontier {
			for _, id := range next[cur] {
				n := byID[id]
				if _, dup := seen[id]; dup || n == nil {
					continue
				}
				seen[id] = struct{}{}
				layer = append(layer, CIHit{TopologyNode: n, Depth: int32(level), Via: cur, CanView: allows(n.ModelCode, n.Env)}) // #nosec G115 -- 层数至多 3
			}
		}
		slices.SortStableFunc(layer, func(a, b CIHit) int { return strings.Compare(a.Name, b.Name) })
		frontier = frontier[:0]
		for _, h := range layer {
			frontier = append(frontier, h.ID)
		}
		out = append(out, layer...)
	}
	return out
}

// Downstream 资源的下游（上游影响下游）至多 depth 层、limit 个，按层级、名称排序；truncated 表示超出 limit
// 或 CMDB 的拓扑上限已截断。资源不存在返回空。每个节点带 userID 能否查看（不可查看的仍返回，由调用方决定
// 是隐去还是只给名称）。
func (p *CIPort) Downstream(ctx context.Context, userID, ciID string, depth, limit int) ([]CIHit, bool, error) {
	byID, down, _, truncated, err := p.neighbors(ctx, ciID)
	if err != nil || byID == nil {
		return nil, false, err
	}
	allows, err := p.Viewer(ctx, userID)
	if err != nil {
		return nil, false, err
	}
	out := walk(byID, down, ciID, depth, allows)
	if len(out) > limit {
		return out[:limit], true, nil
	}
	return out, truncated, nil
}

// Upstream 资源的上游 ID（深度 ≤ 3），只含 userID 可见的；资源不存在返回空。
func (p *CIPort) Upstream(ctx context.Context, userID, ciID string) ([]string, error) {
	byID, _, up, _, err := p.neighbors(ctx, ciID)
	if err != nil || byID == nil {
		return nil, err
	}
	allows, err := p.Viewer(ctx, userID)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, h := range walk(byID, up, ciID, bizcmdb.TopologyMaxDepth, allows) {
		if h.CanView {
			out = append(out, h.ID)
		}
	}
	return out, nil
}

// FindByNames 按名称精确匹配（不区分大小写）userID 可见的资源，每个名称至多一个；至多查 50 个名称。
func (p *CIPort) FindByNames(ctx context.Context, userID string, names []string) ([]*bizcmdb.CI, error) {
	allows, err := p.Viewer(ctx, userID)
	if err != nil {
		return nil, err
	}
	var out []*bizcmdb.CI
	for _, name := range names[:min(len(names), 50)] {
		items, _, err := p.cis.List(ctx, bizcmdb.CIFilter{Keyword: name}, 1, 20)
		if err != nil {
			return nil, err
		}
		for _, ci := range items {
			if strings.EqualFold(ci.Name, name) && allows(ci.ModelCode, ci.Env) {
				out = append(out, ci)
				break
			}
		}
	}
	return out, nil
}

// History ciIDs 在时间窗内的变更历史（至多 limit 条、上限 100），只含 userID 可见资源的（敏感属性的差异按他的
// 范围掩码）。
func (p *CIPort) History(ctx context.Context, userID string, ciIDs []string, from, to time.Time, limit int) ([]*bizcmdb.History, error) {
	scope, ok, err := p.scopeFor(ctx, userID, opGetCI)
	if err != nil || !ok {
		return nil, err
	}
	visible, err := p.Visible(ctx, scope, ciIDs)
	if err != nil || len(visible) == 0 {
		return nil, err
	}
	ids := make([]string, 0, len(visible))
	for _, ci := range visible {
		ids = append(ids, ci.ID)
	}
	items, _, err := p.cis.ListHistoryScoped(ctx, scope, bizcmdb.HistoryFilter{CIIDs: ids, From: &from, To: &to}, 1, int64(min(limit, 100)))
	return items, err
}

// scopeEnvs 范围受限于环境时返回可见的环境集合（restricted = true；集合为空即什么都看不到），不限时 restricted
// 为 false。资源列表 / 搜索接口没有「按范围」的过滤时，用它把范围换算成过滤条件。
func scopeEnvs(scope bizcmdb.Scope) (envs []string, restricted bool) {
	if scope.Unrestricted || scope.EnvUnrestricted {
		return nil, false
	}
	for env := range scope.Envs {
		envs = append(envs, env)
	}
	return envs, true
}

// scopeModels 同 scopeEnvs，针对资源类型。
func scopeModels(scope bizcmdb.Scope) (codes []string, restricted bool) {
	if scope.Unrestricted || scope.ModelUnrestricted {
		return nil, false
	}
	for code := range scope.Models {
		codes = append(codes, code)
	}
	return codes, true
}
