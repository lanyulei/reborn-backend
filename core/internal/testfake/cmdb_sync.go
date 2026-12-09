package testfake

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
)

// ---- 同步控制面：采集源 / 任务 / 运行记录 / 凭据加密 ----

var (
	_ biz.SyncSourceRepo   = cmdbSyncSourceView{}
	_ biz.SyncTaskRepo     = cmdbSyncTaskView{}
	_ biz.SyncRunRepo      = cmdbSyncRunView{}
	_ biz.CredentialSealer = (*FakeSealer)(nil)
)

// FakeSealer 凭据加密桩：Enabled=false 模拟主密钥未配置；密文 = "sealed:" + 明文。
type FakeSealer struct {
	Enabled bool
}

// Seal implements biz.CredentialSealer.
func (f *FakeSealer) Seal(plaintext string) ([]byte, error) {
	if !f.Enabled {
		return nil, biz.ErrSecretUnavailable
	}
	return []byte("sealed:" + plaintext), nil
}

type cmdbSyncSourceEntry struct {
	src        biz.SyncSource
	credential []byte
	webhook    []byte
	deleted    bool
}

// WebhookHash 返回采集源当前回调令牌哈希（测试断言只存哈希）。
func (s *SyncStore) WebhookHash(id string) []byte {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if e, ok := s.sources[id]; ok {
		return slices.Clone(e.webhook)
	}
	return nil
}

// FakeIndexer 表达式索引桩：记录调用。
type FakeIndexer struct {
	mu      sync.Mutex
	Ensured []string
	Dropped []string
}

// EnsureAttrIndex implements biz.AttrIndexer.
func (f *FakeIndexer) EnsureAttrIndex(_ context.Context, modelCode, fieldCode string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Ensured = append(f.Ensured, modelCode+"."+fieldCode)
	return nil
}

// DropAttrIndex implements biz.AttrIndexer.
func (f *FakeIndexer) DropAttrIndex(_ context.Context, modelCode, fieldCode string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Dropped = append(f.Dropped, modelCode+"."+fieldCode)
	return nil
}

// SyncStore 同步控制面三个仓储接口的内存实现（与 CmdbStore 分离：数据面不经 core）。
type SyncStore struct {
	mu      sync.RWMutex
	sources map[string]*cmdbSyncSourceEntry
	tasks   map[string]*biz.SyncTask
	runs    []*biz.SyncRun
}

// NewSyncStore new a SyncStore。
func NewSyncStore() *SyncStore {
	return &SyncStore{sources: map[string]*cmdbSyncSourceEntry{}, tasks: map[string]*biz.SyncTask{}}
}

// Sources 返回 biz.SyncSourceRepo 视图。
func (s *SyncStore) Sources() biz.SyncSourceRepo { return cmdbSyncSourceView{s} }

// Tasks 返回 biz.SyncTaskRepo 视图。
func (s *SyncStore) Tasks() biz.SyncTaskRepo { return cmdbSyncTaskView{s} }

// Runs 返回 biz.SyncRunRepo 视图。
func (s *SyncStore) Runs() biz.SyncRunRepo { return cmdbSyncRunView{s} }

// Credential 返回采集源当前密文（测试断言"只写不读"与轮换）。
func (s *SyncStore) Credential(id string) []byte {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if e, ok := s.sources[id]; ok {
		return slices.Clone(e.credential)
	}
	return nil
}

// FinishTask 模拟数据面完成任务并写一条运行记录（控制面只读运行记录）。
func (s *SyncStore) FinishTask(taskID string, run *biz.SyncRun) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if t, ok := s.tasks[taskID]; ok {
		t.Status = run.Status
	}
	cp := *run
	s.runs = append(s.runs, &cp)
}

func (s *SyncStore) activeTask(sourceID string) bool {
	for _, t := range s.tasks {
		if t.SourceID == sourceID && (t.Status == "pending" || t.Status == "running") {
			return true
		}
	}
	return false
}

type cmdbSyncSourceView struct{ s *SyncStore }

func (v cmdbSyncSourceView) Create(_ context.Context, src *biz.SyncSource, credential []byte) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	for _, e := range v.s.sources {
		if !e.deleted && e.src.Name == src.Name {
			return biz.ErrSourceNameExists
		}
	}
	cp := *src
	cp.Config = slices.Clone(src.Config)
	v.s.sources[src.ID] = &cmdbSyncSourceEntry{src: cp, credential: slices.Clone(credential)}
	return nil
}

func (v cmdbSyncSourceView) get(id string) (*biz.SyncSource, error) {
	e, ok := v.s.sources[id]
	if !ok || e.deleted {
		return nil, biz.ErrSourceNotFound
	}
	cp := e.src
	cp.Config = slices.Clone(e.src.Config)
	cp.HasCredential = len(e.credential) > 0
	cp.WebhookEnabled = len(e.webhook) > 0
	cp.ActiveTask = v.s.activeTask(id)
	return &cp, nil
}

func (v cmdbSyncSourceView) SetWebhookHash(_ context.Context, id string, hash []byte) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	e, ok := v.s.sources[id]
	if !ok || e.deleted {
		return biz.ErrSourceNotFound
	}
	e.webhook = slices.Clone(hash)
	return nil
}

func (v cmdbSyncSourceView) Get(_ context.Context, id string) (*biz.SyncSource, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	return v.get(id)
}

func (v cmdbSyncSourceView) List(_ context.Context, filter biz.SyncSourceFilter, page, pageSize int64) ([]*biz.SyncSource, int64, error) {
	v.s.mu.RLock()
	items := make([]*biz.SyncSource, 0, len(v.s.sources))
	for id, e := range v.s.sources {
		if e.deleted || (filter.Provider != "" && e.src.Provider != filter.Provider) ||
			(filter.Keyword != "" && !strings.Contains(strings.ToLower(e.src.Name), strings.ToLower(filter.Keyword))) {
			continue
		}
		src, _ := v.get(id)
		items = append(items, src)
	}
	v.s.mu.RUnlock()
	slices.SortFunc(items, func(a, b *biz.SyncSource) int { return b.CreateTime.Compare(a.CreateTime) })
	return pageSlice(items, page, pageSize)
}

func (v cmdbSyncSourceView) Update(_ context.Context, src *biz.SyncSource, expectedVersion int64, credential []byte) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	e, ok := v.s.sources[src.ID]
	if !ok || e.deleted || e.src.Version != expectedVersion {
		return biz.ErrSourceVersionConflict
	}
	for id, o := range v.s.sources {
		if id != src.ID && !o.deleted && o.src.Name == src.Name {
			return biz.ErrSourceNameExists
		}
	}
	cp := *src
	cp.Config = slices.Clone(src.Config)
	cp.Version = expectedVersion + 1
	e.src = cp
	if len(credential) > 0 {
		e.credential = slices.Clone(credential)
	}
	return nil
}

func (v cmdbSyncSourceView) SoftDelete(_ context.Context, id string, now time.Time) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	e, ok := v.s.sources[id]
	if !ok || e.deleted {
		return biz.ErrSourceNotFound
	}
	e.deleted, e.src.Enabled, e.src.UpdateTime = true, false, now
	return nil
}

type cmdbSyncTaskView struct{ s *SyncStore }

func (v cmdbSyncTaskView) Create(_ context.Context, task *biz.SyncTask) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if e, ok := v.s.sources[task.SourceID]; !ok || e.deleted {
		return biz.ErrSourceNotFound
	}
	if v.s.activeTask(task.SourceID) {
		return biz.ErrSyncBusy
	}
	cp := *task
	v.s.tasks[task.ID] = &cp
	return nil
}

type cmdbSyncRunView struct{ s *SyncStore }

func (v cmdbSyncRunView) ListBySource(_ context.Context, sourceID, status string, page, pageSize int64) ([]*biz.SyncRun, int64, error) {
	v.s.mu.RLock()
	items := make([]*biz.SyncRun, 0, 4)
	for _, r := range v.s.runs {
		if r.SourceID == sourceID && (status == "" || r.Status == status) {
			cp := *r
			items = append(items, &cp)
		}
	}
	v.s.mu.RUnlock()
	slices.Reverse(items)
	return pageSlice(items, page, pageSize)
}

// Search implements biz.CIRepo（名称/外部标识/标签/属性值子串匹配，名称命中优先）。
func (v cmdbCIView) Search(_ context.Context, filter biz.SearchFilter) ([]*biz.SearchHit, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	q := strings.ToLower(filter.Query)
	hits := make([]*biz.SearchHit, 0, 8)
	for _, e := range v.s.cis {
		ci := e.ci
		if e.deleted || (len(filter.ModelCodes) > 0 && !slices.Contains(filter.ModelCodes, ci.ModelCode)) ||
			(len(filter.Envs) > 0 && !slices.Contains(filter.Envs, ci.Env)) || !biz.GrantsAllow(filter.Grants, ci.ModelCode, ci.Env) {
			continue
		}
		var field, value string
		switch {
		case strings.Contains(strings.ToLower(ci.Name), q):
			field, value = "name", ci.Name
		case strings.Contains(strings.ToLower(ci.ExternalID), q):
			field, value = "externalId", ci.ExternalID
		default:
			for _, tag := range ci.Tags {
				if strings.Contains(strings.ToLower(tag), q) {
					field, value = "tags", tag
					break
				}
			}
			if field == "" {
				keys := make([]string, 0, len(ci.Attrs))
				for k := range ci.Attrs {
					keys = append(keys, k)
				}
				slices.Sort(keys)
				for _, k := range keys {
					if s := fmt.Sprint(ci.Attrs[k]); strings.Contains(strings.ToLower(s), q) {
						field, value = k, s
						break
					}
				}
			}
		}
		if field == "" {
			continue
		}
		hits = append(hits, &biz.SearchHit{CI: cloneCI(&ci), Field: field, Value: value})
	}
	slices.SortFunc(hits, func(a, b *biz.SearchHit) int {
		an, bn := a.Field == "name", b.Field == "name"
		if an != bn {
			if an {
				return -1
			}
			return 1
		}
		return b.CI.UpdateTime.Compare(a.CI.UpdateTime)
	})
	if len(hits) > int(filter.Limit) {
		hits = hits[:filter.Limit]
	}
	return hits, nil
}

// Neighbors implements biz.RelationRepo（BFS，语义对齐 data 层）。
func (v cmdbRelationView) Neighbors(_ context.Context, ciID, flow string, depth, maxNodes int32) ([]*biz.TopologyNode, []*biz.TopologyEdge, bool, error) {
	return v.neighbors(ciID, flow, depth, maxNodes, biz.ScopeFilter{})
}

// NeighborsIn implements biz.ScopedRelationRepo：范围外的对端不展开、不占节点预算（根节点不受限）。
func (v cmdbRelationView) NeighborsIn(_ context.Context, ciID, flow string, depth, maxNodes int32, peers biz.ScopeFilter) ([]*biz.TopologyNode, []*biz.TopologyEdge, bool, error) {
	return v.neighbors(ciID, flow, depth, maxNodes, peers)
}

func (v cmdbRelationView) neighbors(ciID, flow string, depth, maxNodes int32, peers biz.ScopeFilter) ([]*biz.TopologyNode, []*biz.TopologyEdge, bool, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	node := func(id string, d int32) *biz.TopologyNode {
		e, ok := v.s.cis[id]
		if !ok || e.deleted {
			return nil
		}
		name := ""
		if m, ok := v.s.models[e.ci.ModelCode]; ok {
			name = m.model.Name
		}
		return &biz.TopologyNode{ID: id, Name: e.ci.Name, ModelCode: e.ci.ModelCode, ModelName: name, Status: e.ci.Status, Env: e.ci.Env, Depth: d}
	}
	root := node(ciID, 0)
	if root == nil {
		return nil, nil, false, biz.ErrCINotFound
	}
	nodes := []*biz.TopologyNode{root}
	seen := map[string]struct{}{ciID: {}}
	seenEdge := map[string]struct{}{}
	edges := []*biz.TopologyEdge{}
	frontier := []string{ciID}
	truncated := false
	relIDs := make([]string, 0, len(v.s.relations))
	for id := range v.s.relations {
		relIDs = append(relIDs, id)
	}
	slices.Sort(relIDs)
	for level := int32(1); level <= depth && len(frontier) > 0 && !truncated; level++ {
		var next []string
		for _, id := range relIDs {
			r := v.s.relations[id]
			var other string
			switch {
			case flow != biz.FlowUpstream && slices.Contains(frontier, r.SrcID):
				other = r.DstID
			case flow != biz.FlowDownstream && slices.Contains(frontier, r.DstID):
				other = r.SrcID
			default:
				continue
			}
			// 范围外（或已删除）的对端：这一行在生产 SQL 里就被过滤掉，不产生边、不占预算。
			if !peers.IsZero() && !v.peerInScope(other, peers) {
				continue
			}
			if _, ok := seenEdge[id]; !ok {
				seenEdge[id] = struct{}{}
				name := ""
				if t, ok := v.s.relTypes[r.TypeCode]; ok {
					name = t.t.ForwardName
				}
				edges = append(edges, &biz.TopologyEdge{ID: id, TypeCode: r.TypeCode, Name: name, SrcID: r.SrcID, DstID: r.DstID})
			}
			if _, ok := seen[other]; ok {
				continue
			}
			if len(nodes) >= int(maxNodes) {
				truncated = true
				continue
			}
			n := node(other, level)
			if n == nil {
				continue
			}
			seen[other] = struct{}{}
			nodes = append(nodes, n)
			next = append(next, other)
		}
		frontier = next
	}
	kept := make([]*biz.TopologyEdge, 0, len(edges))
	for _, e := range edges {
		if _, ok := seen[e.SrcID]; !ok {
			continue
		}
		if _, ok := seen[e.DstID]; !ok {
			continue
		}
		kept = append(kept, e)
	}
	return nodes, kept, truncated, nil
}

// List implements biz.HistoryRepo（全局审计）。
func (v cmdbHistoryView) List(_ context.Context, filter biz.HistoryFilter, page, pageSize int64) ([]*biz.History, int64, error) {
	v.s.mu.RLock()
	items := make([]*biz.History, 0, 16)
	for _, h := range v.s.histories {
		if h == nil {
			continue
		}
		e, ok := v.s.cis[h.CIID]
		if !ok {
			// 资源已被彻底删除：只有 purge 留痕可见，且按资源列的条件恒不成立（口径同 data 的 LEFT JOIN）。
			if h.Action != biz.ActionPurge || len(filter.ModelCodes) > 0 || len(filter.Envs) > 0 || len(filter.Grants) > 0 ||
				filter.ModelCode != "" || filter.Keyword != "" ||
				(filter.Action != "" && h.Action != filter.Action) ||
				(filter.RequestID != "" && h.RequestID != filter.RequestID) ||
				(filter.Operator != "" && h.Operator != filter.Operator) ||
				(filter.From != nil && h.CreateTime.Before(*filter.From)) ||
				(filter.To != nil && h.CreateTime.After(*filter.To)) {
				continue
			}
			cp := *h
			cp.Diff = cloneDiff(h.Diff)
			cp.ModelCode, _ = cp.Diff["modelCode"].(string)
			if before, ok := cp.Diff["before"].(map[string]any); ok {
				cp.CIName, _ = before["name"].(string)
			}
			items = append(items, &cp)
			continue
		}
		ci := e.ci
		if (len(filter.ModelCodes) > 0 && !slices.Contains(filter.ModelCodes, ci.ModelCode)) ||
			(len(filter.Envs) > 0 && !slices.Contains(filter.Envs, ci.Env)) || !biz.GrantsAllow(filter.Grants, ci.ModelCode, ci.Env) ||
			(filter.ModelCode != "" && ci.ModelCode != filter.ModelCode) ||
			(filter.Action != "" && h.Action != filter.Action) ||
			(filter.RequestID != "" && h.RequestID != filter.RequestID) ||
			(filter.Operator != "" && h.Operator != filter.Operator) ||
			(filter.Keyword != "" && !strings.Contains(strings.ToLower(ci.Name), strings.ToLower(filter.Keyword))) ||
			(filter.From != nil && h.CreateTime.Before(*filter.From)) ||
			(filter.To != nil && h.CreateTime.After(*filter.To)) {
			continue
		}
		cp := *h
		cp.CIName, cp.ModelCode = ci.Name, ci.ModelCode
		cp.Diff = cloneDiff(h.Diff)
		items = append(items, &cp)
	}
	v.s.mu.RUnlock()
	slices.Reverse(items)
	return pageSlice(items, page, pageSize)
}

// cloneDiff 深拷贝 diff 的两层（脱敏时会原地修改）。
func cloneDiff(diff map[string]any) map[string]any {
	out := make(map[string]any, len(diff))
	for k, v := range diff {
		if m, ok := v.(map[string]any); ok {
			cm := make(map[string]any, len(m))
			for k2, v2 := range m {
				if attrs, ok := v2.(map[string]any); ok {
					ca := make(map[string]any, len(attrs))
					for k3, v3 := range attrs {
						ca[k3] = v3
					}
					cm[k2] = ca
				} else {
					cm[k2] = v2
				}
			}
			out[k] = cm
		} else {
			out[k] = v
		}
	}
	return out
}

// CIAttr 读取资源的原始属性值（测试断言脱敏不污染存储）。
func (s *CmdbStore) CIAttr(id, code string) any {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if e, ok := s.cis[id]; ok {
		return e.ci.Attrs[code]
	}
	return nil
}

// ListConflicts implements biz.SyncRunRepo（内存桩不产生冲突：由数据面写入）。
func (v cmdbSyncRunView) ListConflicts(context.Context, string, int64, int64) ([]*biz.SyncConflict, int64, error) {
	return nil, 0, nil
}

// ListForExport implements biz.RelationRepo。
func (v cmdbRelationView) ListForExport(_ context.Context, ciIDs []string) ([]*biz.ExportRelation, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	out := make([]*biz.ExportRelation, 0, 8)
	add := func(ciID, peerID, typeCode, direction string) {
		p, ok := v.s.cis[peerID]
		if !ok || p.deleted || !slices.Contains(ciIDs, ciID) {
			return
		}
		out = append(out, &biz.ExportRelation{CIID: ciID, TypeCode: typeCode, Direction: direction, PeerModel: p.ci.ModelCode, PeerName: p.ci.Name, PeerEnv: p.ci.Env})
	}
	for _, r := range v.s.relations {
		add(r.SrcID, r.DstID, r.TypeCode, biz.DirectionOutgoing)
		add(r.DstID, r.SrcID, r.TypeCode, biz.DirectionIncoming)
	}
	slices.SortFunc(out, func(a, b *biz.ExportRelation) int {
		return strings.Compare(a.CIID+a.TypeCode+a.Direction+a.PeerName, b.CIID+b.TypeCode+b.Direction+b.PeerName)
	})
	return out, nil
}

// ClaimConflict implements biz.SyncRunRepo（内存桩无冲突数据）。
func (v cmdbSyncRunView) ClaimConflict(context.Context, *biz.ConflictClaim) error {
	return biz.ErrConflictNotFound
}

// ListAfter implements biz.HistoryRepo。
func (v cmdbHistoryView) ListAfter(_ context.Context, ciID string, after time.Time, limit int) ([]*biz.History, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	items := make([]*biz.History, 0, 8)
	for i := len(v.s.histories) - 1; i >= 0 && len(items) < limit; i-- {
		if h := v.s.histories[i]; h != nil && h.CIID == ciID && h.CreateTime.After(after) {
			cp := *h
			items = append(items, &cp)
		}
	}
	return items, nil
}

// ConflictsCapped implements biz.SyncRunRepo。
func (v cmdbSyncRunView) ConflictsCapped(context.Context, string) (bool, error) { return false, nil }
