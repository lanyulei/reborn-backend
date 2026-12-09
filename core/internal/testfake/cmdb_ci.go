package testfake

import (
	"context"
	"reflect"
	"slices"
	"strings"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
)

// ---- CIRepo ----

type cmdbCIView struct{ s *CmdbStore }

// duplicate 同类型内名称重复或违反任一唯一规则（排除自身）；无冲突返回 nil。
func (s *CmdbStore) duplicate(ci *biz.CI) error {
	for id, e := range s.cis {
		if e.deleted || id == ci.ID || e.ci.ModelCode != ci.ModelCode {
			continue
		}
		if e.ci.Name == ci.Name {
			return biz.DuplicateName()
		}
		for _, r := range s.uniqueRules {
			if r.ModelCode != ci.ModelCode {
				continue
			}
			if key := uniqueKey(ci.Attrs, r.FieldCodes); key != "" && key == uniqueKey(e.ci.Attrs, r.FieldCodes) {
				return biz.DuplicateByRule(r.Name, r.FieldCodes)
			}
		}
	}
	return nil
}

func (v cmdbCIView) Create(_ context.Context, ci *biz.CI, h *biz.History) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	e, ok := v.s.models[ci.ModelCode]
	if !ok || e.deleted {
		return biz.ErrModelNotFound
	}
	if err := v.s.duplicate(ci); err != nil {
		return err
	}
	cp := cloneCI(ci)
	cp.ModelName = e.model.Name
	v.s.cis[ci.ID] = &cmdbCIEntry{ci: *cp}
	v.s.histories = append(v.s.histories, h)
	return nil
}

func (v cmdbCIView) Get(_ context.Context, id string) (*biz.CI, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	e, ok := v.s.cis[id]
	if !ok || e.deleted {
		return nil, biz.ErrCINotFound
	}
	return cloneCI(&e.ci), nil
}

// GetByIDs implements biz.CIRepo：不存在 / 已删除的 ID 略过。
func (v cmdbCIView) GetByIDs(_ context.Context, ids []string) ([]*biz.CI, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	out := make([]*biz.CI, 0, len(ids))
	for _, id := range ids {
		if e, ok := v.s.cis[id]; ok && !e.deleted {
			out = append(out, cloneCI(&e.ci))
		}
	}
	return out, nil
}

func (v cmdbCIView) GetByName(_ context.Context, modelCode, name string) (*biz.CI, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	for _, e := range v.s.cis {
		if !e.deleted && e.ci.ModelCode == modelCode && e.ci.Name == name {
			return cloneCI(&e.ci), nil
		}
	}
	return nil, biz.ErrCINotFound
}

// GetByNames implements biz.CIBatchLookup：GetByName 的批量版本（口径一致；不存在的名称不在结果里，顺序不保证）。
func (v cmdbCIView) GetByNames(_ context.Context, modelCode string, names []string) ([]*biz.CI, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	out := make([]*biz.CI, 0, len(names))
	for _, e := range v.s.cis {
		if !e.deleted && e.ci.ModelCode == modelCode && slices.Contains(names, e.ci.Name) {
			out = append(out, cloneCI(&e.ci))
		}
	}
	return out, nil
}

func (v cmdbCIView) List(_ context.Context, filter biz.CIFilter, page, pageSize int64) ([]*biz.CI, int64, error) {
	v.s.mu.RLock()
	items := make([]*biz.CI, 0, len(v.s.cis))
	for _, e := range v.s.cis {
		ci := e.ci
		if e.deleted != filter.Deleted || (filter.Owner != "" && ci.Owner != filter.Owner) ||
			(filter.ModelCode != "" && ci.ModelCode != filter.ModelCode) ||
			(len(filter.ModelCodes) > 0 && !slices.Contains(filter.ModelCodes, ci.ModelCode)) ||
			(len(filter.Envs) > 0 && !slices.Contains(filter.Envs, ci.Env)) || !biz.GrantsAllow(filter.Grants, ci.ModelCode, ci.Env) ||
			(filter.Status != "" && ci.Status != filter.Status) || (filter.Env != "" && ci.Env != filter.Env) ||
			(filter.Tag != "" && !slices.Contains(ci.Tags, filter.Tag)) {
			continue
		}
		if filter.Keyword != "" && !strings.Contains(ci.Name, filter.Keyword) && !strings.Contains(ci.ExternalID, filter.Keyword) {
			continue
		}
		if filter.RelType != "" && !v.s.matchRelationFilter(ci.ID, filter) {
			continue
		}
		if filter.Issue != "" && (ci.Status == biz.CIStatusRetired ||
			!v.s.issueMatch(&ci, filter.Issue, time.Now().AddDate(0, 0, -biz.QualityOutdatedDays))) {
			continue
		}
		match := true
		for k, want := range filter.Attrs {
			if got, ok := ci.Attrs[k]; !ok || !reflect.DeepEqual(normalizeNumber(got), normalizeNumber(want)) {
				match = false
				break
			}
		}
		if !match {
			continue
		}
		items = append(items, cloneCI(&ci))
	}
	v.s.mu.RUnlock()
	slices.SortFunc(items, func(a, b *biz.CI) int {
		if !a.UpdateTime.Equal(b.UpdateTime) {
			return b.UpdateTime.Compare(a.UpdateTime)
		}
		return strings.Compare(b.ID, a.ID)
	})
	if filter.Cursor != "" {
		at, id, err := biz.DecodeCursor(filter.Cursor)
		if err != nil {
			return nil, 0, err
		}
		total := int64(len(items))
		rest := make([]*biz.CI, 0, len(items))
		for _, ci := range items {
			if ci.UpdateTime.Before(at) || (ci.UpdateTime.Equal(at) && ci.ID < id) {
				rest = append(rest, ci)
			}
		}
		if int64(len(rest)) > pageSize {
			rest = rest[:pageSize]
		}
		return rest, total, nil
	}
	return pageSlice(items, page, pageSize)
}

// matchRelationFilter 关联条件（语义对齐 data 层）。
func (s *CmdbStore) matchRelationFilter(ciID string, filter biz.CIFilter) bool {
	has := false
	for _, r := range s.relations {
		if r.TypeCode != filter.RelType {
			continue
		}
		var self, other string
		if filter.RelDirection == biz.DirectionIncoming {
			self, other = r.DstID, r.SrcID
		} else {
			self, other = r.SrcID, r.DstID
		}
		if self != ciID {
			continue
		}
		if filter.RelTargetID != "" {
			if other == filter.RelTargetID {
				return true
			}
			continue
		}
		has = true
	}
	if filter.RelTargetID != "" {
		return false
	}
	if filter.RelNone {
		return !has
	}
	return has
}

func normalizeNumber(v any) any {
	switch n := v.(type) {
	case int64:
		return float64(n)
	case int:
		return float64(n)
	case int32:
		return float64(n)
	default:
		return v
	}
}

func (v cmdbCIView) Update(_ context.Context, ci *biz.CI, expectedVersion int64, h *biz.History) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	e, ok := v.s.cis[ci.ID]
	if !ok || e.deleted {
		return biz.ErrCINotFound
	}
	if e.ci.Version != expectedVersion {
		return biz.ErrCIVersionConflict
	}
	if err := v.s.duplicate(ci); err != nil {
		return err
	}
	cp := cloneCI(ci)
	cp.ModelName = e.ci.ModelName
	e.ci = *cp
	v.s.histories = append(v.s.histories, h)
	return nil
}

func (v cmdbCIView) SoftDelete(_ context.Context, id string, _ time.Time, h *biz.History) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	e, ok := v.s.cis[id]
	if !ok || e.deleted {
		return biz.ErrCINotFound
	}
	// 对齐 data 层：仍有关系时拒绝（同一把锁内判定）。
	var relations int64
	for _, r := range v.s.relations {
		if r.SrcID == id || r.DstID == id {
			relations++
		}
	}
	if relations > 0 {
		return biz.CIInUse(relations)
	}
	e.deleted = true
	e.ci.UpdateTime = time.Now()
	v.s.histories = append(v.s.histories, h)
	return nil
}

func (v cmdbCIView) Unclaim(_ context.Context, ci *biz.CI, _ biz.Actor, at time.Time, _ string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	e, ok := v.s.cis[ci.ID]
	if !ok || e.deleted {
		return biz.ErrCINotFound
	}
	if !strings.HasPrefix(e.ci.Source, "sync:") {
		return biz.ErrNotSyncManaged
	}
	e.ci.Source, e.ci.ExternalID, e.ci.Stale = biz.SourceManual, "", false
	e.ci.Version++
	e.ci.UpdateTime = at
	return nil
}

func (v cmdbCIView) GetDeleted(_ context.Context, id string) (*biz.CI, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	e, ok := v.s.cis[id]
	if !ok || !e.deleted {
		return nil, biz.ErrCINotFound
	}
	return cloneCI(&e.ci), nil
}

func (v cmdbCIView) Restore(_ context.Context, ci *biz.CI, at time.Time, h *biz.History) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	e, ok := v.s.cis[ci.ID]
	if !ok || !e.deleted {
		return biz.ErrCINotFound
	}
	if err := v.s.duplicate(&e.ci); err != nil {
		return err
	}
	e.deleted = false
	e.ci.Version++
	e.ci.UpdateTime, e.ci.UpdateUser = at, ci.UpdateUser
	v.s.histories = append(v.s.histories, h)
	return nil
}

func (v cmdbCIView) Purge(_ context.Context, id string, h *biz.History) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	e, ok := v.s.cis[id]
	if !ok || !e.deleted {
		return biz.ErrCINotFound
	}
	delete(v.s.cis, id)
	v.s.histories = append(v.s.histories, h)
	return nil
}

// Owners 返回负责人目录（内存桩：固定两名用户）。
func (s *CmdbStore) Owners() biz.OwnerDirectory { return cmdbOwnerView{} }

type cmdbOwnerView struct{}

func (cmdbOwnerView) ListOwnerCandidates(_ context.Context, keyword string, limit int) ([]biz.OwnerCandidate, error) {
	all := []biz.OwnerCandidate{{ID: "01a1b987-129c-7186-9a25-92bd159a765f", Name: "超级管理员"}, {ID: "01a1b987-129c-7186-9a25-92bd159a7660", Name: "alice"}}
	out := make([]biz.OwnerCandidate, 0, len(all))
	for _, c := range all {
		if keyword == "" || strings.Contains(c.Name, keyword) {
			out = append(out, c)
		}
	}
	return out[:min(len(out), limit)], nil
}

func (v cmdbCIView) ExistsInModel(_ context.Context, modelCode, id string) (bool, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	e, ok := v.s.cis[id]
	return ok && !e.deleted && e.ci.ModelCode == modelCode, nil
}
