package testfake

import (
	"context"
	"slices"
	"strings"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
)

// ---- ViewRepo / ScopeRepo ----

type cmdbViewView struct{ s *CmdbStore }

// Views 返回 biz.ViewRepo 视图。
func (s *CmdbStore) Views() biz.ViewRepo { return cmdbViewView{s} }

func (v cmdbViewView) Get(_ context.Context, modelCode string) (*biz.ModelView, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	mv, ok := v.s.views[modelCode]
	if !ok {
		return nil, nil
	}
	cp := *mv
	cp.Sections = slices.Clone(mv.Sections)
	return &cp, nil
}

func (v cmdbViewView) Upsert(_ context.Context, view *biz.ModelView) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if e, ok := v.s.models[view.ModelCode]; !ok || e.deleted {
		return biz.ErrModelNotFound
	}
	cp := *view
	cp.Sections = slices.Clone(view.Sections)
	v.s.views[view.ModelCode] = &cp
	return nil
}

type cmdbScopeView struct{ s *CmdbStore }

// Scopes 返回 biz.ScopeRepo 视图。
func (s *CmdbStore) Scopes() biz.ScopeRepo { return cmdbScopeView{s} }

func (v cmdbScopeView) ListByRoles(_ context.Context, roleIDs []string) ([]*biz.RoleScope, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	out := make([]*biz.RoleScope, 0, len(roleIDs))
	for _, id := range roleIDs {
		if rs, ok := v.s.scopes[id]; ok {
			cp := *rs
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (v cmdbScopeView) ListAll(_ context.Context) ([]*biz.RoleScope, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	out := make([]*biz.RoleScope, 0, len(v.s.scopes))
	for _, rs := range v.s.scopes {
		cp := *rs
		out = append(out, &cp)
	}
	return out, nil
}

func (v cmdbScopeView) Upsert(_ context.Context, rs *biz.RoleScope) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	cp := *rs
	cp.ModelCodes, cp.Envs = slices.Clone(rs.ModelCodes), slices.Clone(rs.Envs)
	v.s.scopes[rs.RoleID] = &cp
	return nil
}

func (v cmdbScopeView) Delete(_ context.Context, roleID string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	delete(v.s.scopes, roleID)
	return nil
}

// ---- HistoryRepo ----

type cmdbHistoryView struct{ s *CmdbStore }

func (v cmdbHistoryView) ListByCI(_ context.Context, ciID string, page, pageSize int64) ([]*biz.History, int64, error) {
	v.s.mu.RLock()
	items := make([]*biz.History, 0, 8)
	for _, h := range v.s.histories {
		if h != nil && h.CIID == ciID {
			cp := *h
			items = append(items, &cp)
		}
	}
	v.s.mu.RUnlock()
	slices.Reverse(items)
	return pageSlice(items, page, pageSize)
}

// pageSlice 内存分页。
func pageSlice[T any](items []T, page, pageSize int64) ([]T, int64, error) {
	total := int64(len(items))
	start := (page - 1) * pageSize
	if start >= total {
		return nil, total, nil
	}
	return items[start:min(start+pageSize, total)], total, nil
}

// ---- CIViewRepo ----

type cmdbCIViewView struct{ s *CmdbStore }

// CIViews 返回保存的视图仓储视图。
func (s *CmdbStore) CIViews() biz.CIViewRepo { return cmdbCIViewView{s} }

func (v cmdbCIViewView) List(_ context.Context, userID, modelCode string) ([]*biz.CIView, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	out := make([]*biz.CIView, 0, 4)
	for _, view := range v.s.ciViews[userID+"/"+modelCode] {
		cp := *view
		out = append(out, &cp)
	}
	slices.SortFunc(out, func(a, b *biz.CIView) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

func (v cmdbCIViewView) Save(_ context.Context, userID, modelCode string, view *biz.CIView, limit int) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if v.s.ciViews == nil {
		v.s.ciViews = map[string][]*biz.CIView{}
	}
	key := userID + "/" + modelCode
	for _, cur := range v.s.ciViews[key] {
		if cur.Name == view.Name {
			cur.Filters = view.Filters
			return nil
		}
	}
	if len(v.s.ciViews[key]) >= limit {
		return biz.CIViewLimitError(limit)
	}
	cp := *view
	v.s.ciViews[key] = append(v.s.ciViews[key], &cp)
	return nil
}

func (v cmdbCIViewView) Delete(_ context.Context, userID, modelCode, name string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	key := userID + "/" + modelCode
	v.s.ciViews[key] = slices.DeleteFunc(v.s.ciViews[key], func(c *biz.CIView) bool { return c.Name == name })
	return nil
}
