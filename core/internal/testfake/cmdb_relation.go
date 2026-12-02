package testfake

import (
	"context"
	"slices"
	"strings"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
)

// ---- RelationRepo ----

type cmdbRelationView struct{ s *CmdbStore }

func (s *CmdbStore) findRelation(typeCode, srcID, dstID string) (string, bool) {
	for id, r := range s.relations {
		if r.TypeCode == typeCode && r.SrcID == srcID && r.DstID == dstID {
			return id, true
		}
	}
	return "", false
}

func (s *CmdbStore) insertRelation(rel *biz.Relation) error {
	for _, id := range []string{rel.SrcID, rel.DstID} {
		if e, ok := s.cis[id]; !ok || e.deleted {
			return biz.ErrCINotFound
		}
	}
	if _, ok := s.findRelation(rel.TypeCode, rel.SrcID, rel.DstID); ok {
		return biz.ErrRelationExists
	}
	cp := *rel
	s.relations[rel.ID] = &cp
	return nil
}

func (s *CmdbStore) deleteRelation(typeCode, srcID, dstID string) error {
	id, ok := s.findRelation(typeCode, srcID, dstID)
	if !ok {
		return biz.ErrRelationNotFound
	}
	delete(s.relations, id)
	return nil
}

func (v cmdbRelationView) Create(_ context.Context, rel *biz.Relation, histories []*biz.History) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if err := v.s.insertRelation(rel); err != nil {
		return err
	}
	v.s.histories = append(v.s.histories, histories...)
	return nil
}

func (v cmdbRelationView) CreateBatch(_ context.Context, rels []*biz.Relation, histories []*biz.History) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	inserted := make([]string, 0, len(rels))
	for _, rel := range rels {
		if err := v.s.insertRelation(rel); err != nil {
			for _, id := range inserted { // 回滚本批已插入的
				delete(v.s.relations, id)
			}
			return err
		}
		inserted = append(inserted, rel.ID)
	}
	v.s.histories = append(v.s.histories, histories...)
	return nil
}

func (v cmdbRelationView) Exists(_ context.Context, typeCode, srcID, dstID string) (bool, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	_, ok := v.s.findRelation(typeCode, srcID, dstID)
	return ok, nil
}

func (v cmdbRelationView) Delete(_ context.Context, typeCode, srcID, dstID string, histories []*biz.History) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if err := v.s.deleteRelation(typeCode, srcID, dstID); err != nil {
		return err
	}
	v.s.histories = append(v.s.histories, histories...)
	return nil
}

func (v cmdbRelationView) Move(_ context.Context, typeCode string, old, next *biz.Relation, histories []*biz.History) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if err := v.s.deleteRelation(typeCode, old.SrcID, old.DstID); err != nil {
		return err
	}
	if err := v.s.insertRelation(next); err != nil {
		return err
	}
	v.s.histories = append(v.s.histories, histories...)
	return nil
}

func (v cmdbRelationView) ListRelated(_ context.Context, ciID, typeCode, direction, keyword string, page, pageSize int64) ([]*biz.RelatedCI, int64, error) {
	return v.listRelated(ciID, typeCode, direction, keyword, biz.ScopeFilter{}, page, pageSize)
}

// ListRelatedIn implements biz.RelationRepo.
func (v cmdbRelationView) ListRelatedIn(_ context.Context, ciID, typeCode, direction, keyword string, peers biz.ScopeFilter, page, pageSize int64) ([]*biz.RelatedCI, int64, error) {
	return v.listRelated(ciID, typeCode, direction, keyword, peers, page, pageSize)
}

func (v cmdbRelationView) listRelated(ciID, typeCode, direction, keyword string, peers biz.ScopeFilter, page, pageSize int64) ([]*biz.RelatedCI, int64, error) {
	v.s.mu.RLock()
	items := make([]*biz.RelatedCI, 0, 8)
	for id, r := range v.s.relations {
		if r.TypeCode != typeCode {
			continue
		}
		var other string
		switch {
		case direction == biz.DirectionOutgoing && r.SrcID == ciID:
			other = r.DstID
		case direction == biz.DirectionIncoming && r.DstID == ciID:
			other = r.SrcID
		default:
			continue
		}
		e, ok := v.s.cis[other]
		if !ok || e.deleted || (keyword != "" && !strings.Contains(e.ci.Name, keyword)) {
			continue
		}
		if !peers.Matches(e.ci.ModelCode, e.ci.Env) {
			continue
		}
		items = append(items, &biz.RelatedCI{RelationID: id, CI: cloneCI(&e.ci)})
	}
	v.s.mu.RUnlock()
	slices.SortFunc(items, func(a, b *biz.RelatedCI) int { return strings.Compare(a.CI.Name, b.CI.Name) })
	return pageSlice(items, page, pageSize)
}

// RetireEdges implements biz.RetireGraphRepo（语义对齐 data 层的 stmtRetireEdges）：可展开的资源 = 根 +
// 沿「未删除、cascade_retire、以资源类型为源端适用」的出边可达且未删除未退役的对端；返回这些资源的
// 全部出边（类型未删除且以资源类型为源端适用、对端未删除）。行序：资源 ID、关系类型、对端名称、对端 ID；
// 关系类型的顺序与 cmdbRelationTypeView.List 一致（按编码）。
func (v cmdbRelationView) RetireEdges(_ context.Context, rootID string) ([]*biz.RetireEdge, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	// live 未删除的资源；srcType 关系类型未删除且以 modelCode 为源端适用。
	live := func(id string) (*cmdbCIEntry, bool) {
		e, ok := v.s.cis[id]
		return e, ok && !e.deleted
	}
	srcType := func(typeCode, modelCode string) (*cmdbRelationTypeEntry, bool) {
		e, ok := v.s.relTypes[typeCode]
		if !ok || e.deleted || (e.t.SrcModel != biz.ModelAny && e.t.SrcModel != modelCode) {
			return nil, false
		}
		return e, true
	}
	expanded := map[string]bool{rootID: true}
	for queue := []string{rootID}; len(queue) > 0; queue = queue[1:] {
		src, ok := live(queue[0])
		if !ok {
			continue
		}
		for _, r := range v.s.relations {
			if r.SrcID != queue[0] {
				continue
			}
			if t, ok := srcType(r.TypeCode, src.ci.ModelCode); !ok || t.t.OnDelete != biz.OnDeleteCascadeRetire {
				continue
			}
			if dst, ok := live(r.DstID); ok && dst.ci.Status != biz.CIStatusRetired && !expanded[r.DstID] {
				expanded[r.DstID] = true
				queue = append(queue, r.DstID)
			}
		}
	}
	var out []*biz.RetireEdge
	for id := range expanded {
		src, ok := live(id)
		if !ok {
			continue
		}
		for _, r := range v.s.relations {
			if r.SrcID != id {
				continue
			}
			t, ok := srcType(r.TypeCode, src.ci.ModelCode)
			if !ok {
				continue
			}
			dst, ok := live(r.DstID)
			if !ok {
				continue
			}
			out = append(out, &biz.RetireEdge{SrcID: id, TypeCode: r.TypeCode, OnDelete: t.t.OnDelete, CI: cloneCI(&dst.ci)})
		}
	}
	slices.SortFunc(out, func(a, b *biz.RetireEdge) int {
		if c := strings.Compare(a.SrcID, b.SrcID); c != 0 {
			return c
		}
		if c := strings.Compare(a.TypeCode, b.TypeCode); c != 0 {
			return c
		}
		if c := strings.Compare(a.CI.Name, b.CI.Name); c != 0 {
			return c
		}
		return strings.Compare(a.CI.ID, b.CI.ID)
	})
	return out, nil
}

func (v cmdbRelationView) CountByCI(_ context.Context, ciID string) (map[biz.RelationKey]int64, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	out := map[biz.RelationKey]int64{}
	for _, r := range v.s.relations {
		if r.SrcID == ciID {
			out[biz.RelationKey{TypeCode: r.TypeCode, Direction: biz.DirectionOutgoing}]++
		}
		if r.DstID == ciID {
			out[biz.RelationKey{TypeCode: r.TypeCode, Direction: biz.DirectionIncoming}]++
		}
	}
	return out, nil
}

// CountByCIIn implements biz.ScopedRelationRepo：只计对端未删除且在范围内的关系（nil = 该维度不限）。
func (v cmdbRelationView) CountByCIIn(_ context.Context, ciID string, peers biz.ScopeFilter) (map[biz.RelationKey]int64, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	out := map[biz.RelationKey]int64{}
	for _, r := range v.s.relations {
		if r.SrcID == ciID && v.peerInScope(r.DstID, peers) {
			out[biz.RelationKey{TypeCode: r.TypeCode, Direction: biz.DirectionOutgoing}]++
		}
		if r.DstID == ciID && v.peerInScope(r.SrcID, peers) {
			out[biz.RelationKey{TypeCode: r.TypeCode, Direction: biz.DirectionIncoming}]++
		}
	}
	return out, nil
}

// peerInScope 对端未删除且类型 / 环境在范围内（nil = 该维度不限）。调用方须持有读锁。
func (v cmdbRelationView) peerInScope(id string, peers biz.ScopeFilter) bool {
	e, ok := v.s.cis[id]
	if !ok || e.deleted {
		return false
	}
	return peers.Matches(e.ci.ModelCode, e.ci.Env)
}

// ExistingPeers implements biz.RelationPrecheckRepo（口径同 Exists）。
func (v cmdbRelationView) ExistingPeers(_ context.Context, typeCode, direction, ciID string, peerIDs []string) (map[string]struct{}, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	out := make(map[string]struct{}, len(peerIDs))
	for _, peer := range peerIDs {
		src, dst := ciID, peer
		if direction == biz.DirectionIncoming {
			src, dst = peer, ciID
		}
		if _, ok := v.s.findRelation(typeCode, src, dst); ok {
			out[peer] = struct{}{}
		}
	}
	return out, nil
}

// CountSides implements biz.RelationPrecheckRepo（口径同 CountSide；没有关系的 id 不出现）。
func (v cmdbRelationView) CountSides(ctx context.Context, typeCode, direction string, ids []string) (map[string]int64, error) {
	out := make(map[string]int64, len(ids))
	for _, id := range ids {
		n, err := v.CountSide(ctx, typeCode, direction, id)
		if err != nil {
			return nil, err
		}
		if n > 0 {
			out[id] = n
		}
	}
	return out, nil
}

func (v cmdbRelationView) CountSide(_ context.Context, typeCode, direction, id string) (int64, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	var n int64
	for _, r := range v.s.relations {
		if r.TypeCode != typeCode {
			continue
		}
		if (direction == biz.DirectionOutgoing && r.SrcID == id) || (direction == biz.DirectionIncoming && r.DstID == id) {
			n++
		}
	}
	return n, nil
}
