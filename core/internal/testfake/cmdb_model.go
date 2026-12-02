package testfake

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
)

// ---- ModelRepo ----

type cmdbModelView struct{ s *CmdbStore }

func (v cmdbModelView) Create(_ context.Context, m *biz.Model) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if _, ok := v.s.models[m.Code]; ok {
		return biz.ErrModelCodeExists
	}
	v.s.models[m.Code] = &cmdbModelEntry{model: *m}
	return nil
}

func (v cmdbModelView) Get(_ context.Context, code string) (*biz.Model, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	e, ok := v.s.models[code]
	if !ok || e.deleted {
		return nil, biz.ErrModelNotFound
	}
	m := e.model
	m.CICount = v.s.ciCount(code)
	return &m, nil
}

func (v cmdbModelView) List(_ context.Context, filter biz.ModelFilter, page, pageSize int64) ([]*biz.Model, int64, error) {
	v.s.mu.RLock()
	items := make([]*biz.Model, 0, len(v.s.models))
	for code, e := range v.s.models {
		if e.deleted {
			continue
		}
		m := e.model
		if filter.Keyword != "" && !strings.Contains(m.Code, filter.Keyword) && !strings.Contains(m.Name, filter.Keyword) {
			continue
		}
		if filter.Category != "" && m.Category != filter.Category {
			continue
		}
		if filter.Status != nil && m.Status != *filter.Status {
			continue
		}
		m.CICount = v.s.ciCount(code)
		items = append(items, &m)
	}
	v.s.mu.RUnlock()
	slices.SortFunc(items, func(a, b *biz.Model) int { return strings.Compare(a.Code, b.Code) })
	return pageSlice(items, page, pageSize)
}

func (v cmdbModelView) Update(_ context.Context, code string, upd biz.ModelUpdate) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	e, ok := v.s.models[code]
	if !ok || e.deleted {
		return biz.ErrModelNotFound
	}
	if upd.Name != nil {
		e.model.Name = *upd.Name
	}
	if upd.Category != nil {
		e.model.Category = *upd.Category
	}
	if upd.Icon != nil {
		e.model.Icon = *upd.Icon
	}
	if upd.Description != nil {
		e.model.Description = *upd.Description
	}
	if upd.Status != nil {
		e.model.Status = *upd.Status
	}
	e.model.UpdateTime = time.Now()
	return nil
}

func (v cmdbModelView) SoftDelete(_ context.Context, code string, _ time.Time) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	e, ok := v.s.models[code]
	if !ok || e.deleted {
		return biz.ErrModelNotFound
	}
	e.deleted = true
	return nil
}

// ---- FieldRepo ----

type cmdbFieldView struct{ s *CmdbStore }

func (v cmdbFieldView) Create(_ context.Context, f *biz.Field) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if e, ok := v.s.models[f.ModelCode]; !ok || e.deleted {
		return biz.ErrModelNotFound
	}
	for _, existing := range v.s.fields {
		if existing.ModelCode == f.ModelCode && existing.Code == f.Code {
			return biz.ErrFieldCodeExists
		}
	}
	cp := *f
	v.s.fields[f.ID] = &cp
	return nil
}

func (v cmdbFieldView) Get(_ context.Context, modelCode, id string) (*biz.Field, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	f, ok := v.s.fields[id]
	if !ok || f.ModelCode != modelCode {
		return nil, biz.ErrFieldNotFound
	}
	cp := *f
	return &cp, nil
}

func (v cmdbFieldView) ListByModel(_ context.Context, modelCode string) ([]*biz.Field, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	items := make([]*biz.Field, 0, 8)
	for _, f := range v.s.fields {
		if f.ModelCode == modelCode {
			cp := *f
			items = append(items, &cp)
		}
	}
	slices.SortFunc(items, func(a, b *biz.Field) int {
		if a.Sort != b.Sort {
			return int(a.Sort - b.Sort)
		}
		return strings.Compare(a.Code, b.Code)
	})
	return items, nil
}

func (v cmdbFieldView) Update(_ context.Context, modelCode, id string, upd biz.FieldUpdate) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	f, ok := v.s.fields[id]
	if !ok || f.ModelCode != modelCode {
		return biz.ErrFieldNotFound
	}
	if upd.Name != nil {
		f.Name = *upd.Name
	}
	if upd.Required != nil {
		f.Required = *upd.Required
	}
	if upd.EnumValues != nil {
		f.EnumValues = slices.Clone(*upd.EnumValues)
	}
	if upd.Rule != nil {
		f.Rule = *upd.Rule
	}
	if upd.Owner != nil {
		f.Owner = *upd.Owner
	}
	if upd.ListVisible != nil {
		f.ListVisible = *upd.ListVisible
	}
	if upd.Sort != nil {
		f.Sort = *upd.Sort
	}
	if upd.Indexed != nil {
		f.Indexed = *upd.Indexed
	}
	if upd.Sensitive != nil {
		f.Sensitive = *upd.Sensitive
	}
	if upd.Description != nil {
		f.Description = *upd.Description
	}
	return nil
}

func (v cmdbFieldView) Deprecate(_ context.Context, modelCode, id string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	f, ok := v.s.fields[id]
	if !ok || f.ModelCode != modelCode {
		return biz.ErrFieldNotFound
	}
	for _, r := range v.s.uniqueRules {
		if r.ModelCode == modelCode && slices.Contains(r.FieldCodes, f.Code) {
			return biz.ErrFieldInUse
		}
	}
	f.Deprecated = true
	return nil
}

// ---- UniqueRuleRepo ----

type cmdbUniqueRuleView struct{ s *CmdbStore }

// UniqueRules 返回唯一规则仓储视图。
func (s *CmdbStore) UniqueRules() biz.UniqueRuleRepo { return cmdbUniqueRuleView{s} }

// uniqueKey 资源在字段组上的键；任一字段为空（缺失 / nil / 空串 / 非标量）返回 ""（不受约束）。
func uniqueKey(attrs map[string]any, codes []string) string {
	var b strings.Builder
	for _, code := range codes {
		var text string
		switch v := attrs[code].(type) {
		case string:
			text = v
		case bool, int, int32, int64, float32, float64, json.Number:
			text = fmt.Sprint(normalizeNumber(v))
		}
		if text == "" {
			return ""
		}
		fmt.Fprintf(&b, "%d:%s%d:%s", len(code), code, len(text), text)
	}
	return b.String()
}

// conflictGroups 类型内在字段组上取值重复的资源名分组（调用方已持锁）。
func (s *CmdbStore) conflictGroups(modelCode string, codes []string) []biz.UniqueConflict {
	byKey := map[string][]string{}
	for _, e := range s.cis {
		if e.deleted || e.ci.ModelCode != modelCode {
			continue
		}
		if key := uniqueKey(e.ci.Attrs, codes); key != "" {
			byKey[key] = append(byKey[key], e.ci.Name)
		}
	}
	out := make([]biz.UniqueConflict, 0, 2)
	for _, names := range byKey {
		if len(names) < 2 {
			continue
		}
		slices.Sort(names)
		out = append(out, biz.UniqueConflict{Count: int64(len(names)), Names: names[:min(len(names), biz.UniqueConflictSampleMax)]})
	}
	slices.SortFunc(out, func(a, b biz.UniqueConflict) int { return strings.Compare(a.Names[0], b.Names[0]) })
	return out
}

// syncUniqueFlags 字段的 Unique 派生标记 = 被任一规则引用（调用方已持锁）。
func (s *CmdbStore) syncUniqueFlags(modelCode string) {
	for _, f := range s.fields {
		if f.ModelCode != modelCode {
			continue
		}
		f.Unique = false
		for _, r := range s.uniqueRules {
			if r.ModelCode == modelCode && slices.Contains(r.FieldCodes, f.Code) {
				f.Unique = true
				break
			}
		}
	}
}

func (s *CmdbStore) ruleExists(modelCode, exceptID, name string, codes []string) bool {
	for id, r := range s.uniqueRules {
		if id != exceptID && r.ModelCode == modelCode && (strings.EqualFold(r.Name, name) || slices.Equal(r.FieldCodes, codes)) {
			return true
		}
	}
	return false
}

func cloneUniqueRule(r *biz.UniqueRule) *biz.UniqueRule {
	cp := *r
	cp.FieldCodes = slices.Clone(r.FieldCodes)
	return &cp
}

func (v cmdbUniqueRuleView) list(match func(*biz.UniqueRule) bool) []*biz.UniqueRule {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	items := make([]*biz.UniqueRule, 0, 4)
	for _, r := range v.s.uniqueRules {
		if match(r) {
			items = append(items, cloneUniqueRule(r))
		}
	}
	slices.SortFunc(items, func(a, b *biz.UniqueRule) int { return strings.Compare(a.Name, b.Name) })
	return items
}

func (v cmdbUniqueRuleView) ListByModel(_ context.Context, modelCode string) ([]*biz.UniqueRule, error) {
	return v.list(func(r *biz.UniqueRule) bool { return r.ModelCode == modelCode }), nil
}

func (v cmdbUniqueRuleView) ListByField(_ context.Context, modelCode, fieldCode string) ([]*biz.UniqueRule, error) {
	return v.list(func(r *biz.UniqueRule) bool {
		return r.ModelCode == modelCode && slices.Contains(r.FieldCodes, fieldCode)
	}), nil
}

func (v cmdbUniqueRuleView) Get(_ context.Context, modelCode, id string) (*biz.UniqueRule, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	r, ok := v.s.uniqueRules[id]
	if !ok || r.ModelCode != modelCode {
		return nil, biz.ErrUniqueRuleNotFound
	}
	return cloneUniqueRule(r), nil
}

func (v cmdbUniqueRuleView) Create(_ context.Context, r *biz.UniqueRule, maxPerModel int) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	count := 0
	for _, e := range v.s.uniqueRules {
		if e.ModelCode == r.ModelCode {
			count++
		}
	}
	if count >= maxPerModel {
		return biz.UniqueRuleLimitError(maxPerModel)
	}
	if v.s.ruleExists(r.ModelCode, "", r.Name, r.FieldCodes) {
		return biz.ErrUniqueRuleExists
	}
	if groups := v.s.conflictGroups(r.ModelCode, r.FieldCodes); len(groups) > 0 {
		return biz.UniqueRuleConflictError(int64(len(groups)))
	}
	v.s.uniqueRules[r.ID] = cloneUniqueRule(r)
	v.s.syncUniqueFlags(r.ModelCode)
	return nil
}

func (v cmdbUniqueRuleView) Update(_ context.Context, in *biz.UniqueRule, rename, rekey bool) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	cur, ok := v.s.uniqueRules[in.ID]
	if !ok || cur.ModelCode != in.ModelCode {
		return biz.ErrUniqueRuleNotFound
	}
	// 只写被要求的部分。
	r := cloneUniqueRule(cur)
	r.UpdateTime = in.UpdateTime
	if rename {
		r.Name = in.Name
	}
	if rekey {
		r.FieldCodes = slices.Clone(in.FieldCodes)
	}
	if v.s.ruleExists(r.ModelCode, r.ID, r.Name, r.FieldCodes) {
		return biz.ErrUniqueRuleExists
	}
	if rekey {
		if groups := v.s.conflictGroups(r.ModelCode, r.FieldCodes); len(groups) > 0 {
			return biz.UniqueRuleConflictError(int64(len(groups)))
		}
	}
	v.s.uniqueRules[r.ID] = cloneUniqueRule(r)
	v.s.syncUniqueFlags(r.ModelCode)
	return nil
}

func (v cmdbUniqueRuleView) Delete(_ context.Context, modelCode, id string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	r, ok := v.s.uniqueRules[id]
	if !ok || r.ModelCode != modelCode {
		return biz.ErrUniqueRuleNotFound
	}
	delete(v.s.uniqueRules, id)
	v.s.syncUniqueFlags(modelCode)
	return nil
}

func (v cmdbUniqueRuleView) Conflicts(_ context.Context, modelCode string, fieldCodes []string, limit int) (int64, []biz.UniqueConflict, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	groups := v.s.conflictGroups(modelCode, fieldCodes)
	return int64(len(groups)), groups[:min(len(groups), limit)], nil
}

// ---- RelationTypeRepo ----

type cmdbRelationTypeView struct{ s *CmdbStore }

func (v cmdbRelationTypeView) Create(_ context.Context, t *biz.RelationType) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if _, ok := v.s.relTypes[t.Code]; ok {
		return biz.ErrRelationTypeCodeExists
	}
	v.s.relTypes[t.Code] = &cmdbRelationTypeEntry{t: *t}
	return nil
}

func (v cmdbRelationTypeView) Get(_ context.Context, code string) (*biz.RelationType, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	e, ok := v.s.relTypes[code]
	if !ok || e.deleted {
		return nil, biz.ErrRelationTypeNotFound
	}
	t := e.t
	t.RelationCount = v.s.relationCount(code)
	return &t, nil
}

func (v cmdbRelationTypeView) List(_ context.Context, modelCode string) ([]*biz.RelationType, error) {
	v.s.mu.RLock()
	defer v.s.mu.RUnlock()
	items := make([]*biz.RelationType, 0, len(v.s.relTypes))
	for code, e := range v.s.relTypes {
		if e.deleted || (modelCode != "" && !e.t.AppliesTo(modelCode)) {
			continue
		}
		t := e.t
		t.RelationCount = v.s.relationCount(code)
		items = append(items, &t)
	}
	slices.SortFunc(items, func(a, b *biz.RelationType) int { return strings.Compare(a.Code, b.Code) })
	return items, nil
}

func (v cmdbRelationTypeView) Update(_ context.Context, code string, upd biz.RelationTypeUpdate) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	e, ok := v.s.relTypes[code]
	if !ok || e.deleted {
		return biz.ErrRelationTypeNotFound
	}
	if upd.Name != nil {
		e.t.Name = *upd.Name
	}
	if upd.ForwardName != nil {
		e.t.ForwardName = *upd.ForwardName
	}
	if upd.BackwardName != nil {
		e.t.BackwardName = *upd.BackwardName
	}
	if upd.OnDelete != nil {
		e.t.OnDelete = *upd.OnDelete
	}
	if upd.Description != nil {
		e.t.Description = *upd.Description
	}
	return nil
}

func (v cmdbRelationTypeView) SoftDelete(_ context.Context, code string, _ time.Time) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	e, ok := v.s.relTypes[code]
	if !ok || e.deleted {
		return biz.ErrRelationTypeNotFound
	}
	e.deleted = true
	return nil
}
