package biz

import (
	"context"
	"slices"
	"time"

	"github.com/lanyulei/reborn/backend/kit/paging"
)

const StateAtMaxChanges = 2000

// StateAtMaxAge 可回溯的最远时间：与变更历史的保留期（数据面维护任务，365 天）一致。
const StateAtMaxAge = 365 * 24 * time.Hour

// StateAt 时间点回溯：从当前状态出发，按时间倒序撤销 at 之后的每条变更，得到资源在 at 时刻的
// 基本信息与属性（不含关联）。at 早于创建时间返回 ErrCINotFound；返回的 deleted 表示该时刻
// 资源处于已删除状态。结果按当前字段定义脱敏。
func (uc *CIUsecase) StateAt(ctx context.Context, id string, at time.Time) (*CI, bool, error) {
	cur, err := uc.cis.Get(ctx, id)
	if err != nil {
		return nil, false, err
	}
	// 早于创建时间：不存在。早于历史保留期：更早的变更记录已清理，倒推结果不可信，拒绝。
	if at.Before(cur.CreateTime) {
		return nil, false, detail(ErrCINotFound, "resource did not exist at that time")
	}
	if at.Before(time.Now().Add(-StateAtMaxAge)) {
		return nil, false, detail(ErrCIInvalid, "change history is only kept for %d days; pick a more recent time", int(StateAtMaxAge.Hours()/24))
	}
	changes, err := uc.history.ListAfter(ctx, id, at, StateAtMaxChanges+1)
	if err != nil {
		return nil, false, err
	}
	if len(changes) > StateAtMaxChanges {
		return nil, false, detail(ErrCIInvalid, "more than %d changes since that time; pick a more recent time", StateAtMaxChanges)
	}
	state := *cur
	state.Attrs, state.Tags = cloneAttrs(cur.Attrs), slices.Clone(cur.Tags)
	deleted := false
	for _, h := range changes {
		before, _ := h.Diff["before"].(map[string]any)
		switch h.Action {
		case ActionCreate:
			return nil, false, detail(ErrCINotFound, "resource did not exist at that time")
		case ActionRestore:
			deleted = true // 恢复之前处于已删除状态
		case ActionDelete:
			deleted = false // 删除之前在册；before 为删除时的完整快照
			revertFields(&state, before, true)
		case ActionUpdate, ActionTransition:
			revertFields(&state, before, false)
		}
	}
	// 审计字段在历史时刻无定义。
	state.Version, state.UpdateUser, state.Stale, state.LastSyncedAt = 0, "", false, nil
	state.UpdateTime, state.OwnerName = at, ""
	// 来源可能已回退（如认领之前为人工）：采集源名称不再对应。
	if state.Source != cur.Source {
		state.SourceName, state.SourceDeleted = "", false
	}
	if err := uc.mask(ctx, &state); err != nil {
		return nil, false, err
	}
	return &state, deleted, nil
}

// revertFields 把一条变更的 before 值写回状态。full = before 为完整快照（属性整体替换），
// 否则只含变化的键（属性按键回退，nil 表示当时不存在该键）。
func revertFields(state *CI, before map[string]any, full bool) {
	if before == nil {
		return
	}
	str := func(key string, dst *string) {
		if v, ok := before[key].(string); ok {
			*dst = v
		}
	}
	str("name", &state.Name)
	str("status", &state.Status)
	str("env", &state.Env)
	str("owner", &state.Owner)
	str("externalId", &state.ExternalID)
	str("source", &state.Source)
	if raw, ok := before["tags"]; ok {
		tags := []string{}
		switch list := raw.(type) {
		case []any:
			for _, v := range list {
				if s, ok := v.(string); ok {
					tags = append(tags, s)
				}
			}
		case []string:
			tags = slices.Clone(list)
		}
		state.Tags = tags
	}
	attrs, ok := before["attrs"].(map[string]any)
	if !ok {
		return
	}
	if full {
		state.Attrs = cloneAttrs(attrs)
		return
	}
	for key, v := range attrs {
		if v == nil {
			delete(state.Attrs, key)
		} else {
			state.Attrs[key] = v
		}
	}
}

// History 分页查询资源变更历史（diff 脱敏；受限调用者的关联历史抹去范围外对端，见 maskHistories）。
func (uc *CIUsecase) History(ctx context.Context, scope Scope, id string, page, pageSize int64) ([]*History, int64, error) {
	ci, err := uc.cis.Get(ctx, id)
	if err != nil {
		return nil, 0, err
	}
	page, pageSize = paging.Normalize(page, pageSize)
	items, total, err := uc.history.ListByCI(ctx, id, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	for _, h := range items {
		if h.ModelCode == "" {
			h.ModelCode, h.CIName = ci.ModelCode, ci.Name
		}
	}
	if err := uc.maskHistories(ctx, scope, items); err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

// checkRefs ref 字段的值必须是对应类型下存在的资源 ID。受限调用者（scope）还要求被引用的资源
// 在其数据范围内：范围外的引用与不存在返回同一文案——否则成功与否就成了对范围外资源的存在性探测。
