package biz

import (
	"context"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
)

func (uc *CIUsecase) checkRefs(ctx context.Context, scope Scope, fields []*Field, attrs map[string]any) error {
	// 受限路径的被引用资源：首个需要回查的字段触发、一次取齐（见 refTargets），键为小写 ID。
	var targets map[string]*CI
	for _, f := range fields {
		id, ok, err := refValue(f, attrs)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		if scope.Unrestricted {
			exists, err := uc.cis.ExistsInModel(ctx, f.RefModel, id)
			if err != nil {
				return err
			}
			if !exists {
				return missingRef(f)
			}
			continue
		}
		if targets == nil {
			if targets, err = uc.refTargets(ctx, fields, attrs); err != nil {
				return err
			}
		}
		// GetByIDs 只返回未删除的资源：不存在、已删除、类型不符、范围外，一律按「不存在」报错。
		target, found := targets[strings.ToLower(id)]
		if !found || target.ModelCode != f.RefModel || !scope.Allows(target.ModelCode, target.Env) {
			return missingRef(f)
		}
	}
	return nil
}

// refValue 取 ref 字段本次写入的资源 ID：不是 ref 字段 / 已废弃 / 未给值返回 ok=false；值不是合法 ID 报错。
func refValue(f *Field, attrs map[string]any) (id string, ok bool, err error) {
	if f.Type != FieldTypeRef || f.Deprecated {
		return "", false, nil
	}
	v, present := attrs[f.Code]
	if !present || v == nil {
		return "", false, nil
	}
	id, _ = v.(string)
	if !idgen.IsUUIDFold(id) {
		return "", false, detail(ErrCIInvalid, "field %q must be a resource id", f.Code)
	}
	return id, true, nil
}

// refTargets 把本次写入的全部 ref 字段指向的资源一次取齐（此前每个 ref 字段各查一次）。
// 格式不合法的值跳过——它所在的字段轮到时由 checkRefs 报错，报错顺序与逐个查询时一致。
// 键统一为小写：库里返回的 ID 是小写，而入参允许大写。
func (uc *CIUsecase) refTargets(ctx context.Context, fields []*Field, attrs map[string]any) (map[string]*CI, error) {
	ids := make([]string, 0, 2)
	for _, f := range fields {
		if id, ok, err := refValue(f, attrs); err == nil && ok && !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
	}
	cis, err := uc.cis.GetByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	out := make(map[string]*CI, len(cis))
	for _, ci := range cis {
		out[strings.ToLower(ci.ID)] = ci
	}
	return out, nil
}

func missingRef(f *Field) error {
	return detail(ErrCIInvalid, "field %q references a missing %s resource", f.Code, f.RefModel)
}

// syncMaintained 资源是否仍由采集源维护：来源是同步来源，且该采集源尚未删除。采集源删除后
// 不会再有同步写这些字段，owner=sync 的字段应放回人工维护——否则其下资源的同步字段永久不可
// 编辑，只能逐台解除托管。
func syncMaintained(ci *CI) bool {
	return cmdbcontract.IsSyncSource(ci.Source) && !ci.SourceDeleted
}

// rejectSyncOwned 人工更新不得改动 owner=sync 的字段（值不变允许回传）。
func rejectSyncOwned(fields []*Field, cur, patch map[string]any) error {
	for _, f := range fields {
		if f.Owner != FieldOwnerSync || f.Deprecated {
			continue
		}
		v, ok := patch[f.Code]
		if !ok {
			continue
		}
		if !reflect.DeepEqual(normalizeNumber(v), normalizeNumber(cur[f.Code])) {
			return detail(ErrCIInvalid, "field %q is maintained by sync and cannot be edited", f.Code)
		}
	}
	return nil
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

// newHistory 构造历史记录（ID 由此生成）。
func newHistory(actor Actor, ciID, action string, diff map[string]any) (*History, error) {
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	return &History{
		ID: id, CIID: ciID, Action: action, Diff: diff,
		Operator: actor.UserID, Source: actor.source(), RequestID: actor.RequestID, CreateTime: time.Now(),
	}, nil
}

// snapshot 资源的可审计快照（固定列 + attrs）。
func snapshot(ci *CI) map[string]any {
	return map[string]any{
		"name": ci.Name, "status": ci.Status, "env": ci.Env, "owner": ci.Owner,
		"tags": slices.Clone(ci.Tags), "externalId": ci.ExternalID, "attrs": cloneAttrs(ci.Attrs),
	}
}

// diffCI 计算固定列与属性的差异（仅变化的键）。
func diffCI(cur, next *CI) (before, after map[string]any) {
	before, after = map[string]any{}, map[string]any{}
	mark := func(key string, a, b any) {
		if !reflect.DeepEqual(a, b) {
			before[key], after[key] = a, b
		}
	}
	mark("name", cur.Name, next.Name)
	mark("env", cur.Env, next.Env)
	mark("owner", cur.Owner, next.Owner)
	mark("externalId", cur.ExternalID, next.ExternalID)
	if !slices.Equal(cur.Tags, next.Tags) {
		before["tags"], after["tags"] = slices.Clone(cur.Tags), slices.Clone(next.Tags)
	}
	ab, aa := map[string]any{}, map[string]any{}
	for key, v := range cur.Attrs {
		// 数值归一后比较：存量经 JSON 读回为 float64，新值归一为 int64，值相等不算变化。
		if nv, ok := next.Attrs[key]; !ok || !reflect.DeepEqual(normalizeNumber(v), normalizeNumber(nv)) {
			ab[key] = v
			if ok {
				aa[key] = nv
			} else {
				aa[key] = nil
			}
		}
	}
	for key, nv := range next.Attrs {
		if _, ok := cur.Attrs[key]; !ok {
			ab[key] = nil
			aa[key] = nv
		}
	}
	if len(aa) > 0 {
		before["attrs"], after["attrs"] = ab, aa
	}
	return before, after
}

func cloneAttrs(attrs map[string]any) map[string]any {
	out := make(map[string]any, len(attrs))
	for k, v := range attrs {
		out[k] = v
	}
	return out
}
