package biz

import (
	"context"

	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
)

func (uc *CIUsecase) mask(ctx context.Context, ci *CI) error {
	return uc.maskAll(ctx, []*CI{ci})
}

// maskAll 批量脱敏（每类型只取一次字段定义）。
func (uc *CIUsecase) maskAll(ctx context.Context, items []*CI) error {
	byModel := map[string][]string{}
	for _, ci := range items {
		if ci == nil {
			continue
		}
		codes, ok := byModel[ci.ModelCode]
		if !ok {
			fields, err := uc.fields.ListByModel(ctx, ci.ModelCode)
			if err != nil {
				return err
			}
			codes = sensitiveCodes(fields)
			byModel[ci.ModelCode] = codes
		}
		MaskAttrs(ci.Attrs, codes)
	}
	return nil
}

// maskHistories 历史 diff 的脱敏：before/after.attrs 中的敏感键替换为占位值；受限调用者（scope）
// 的 link / unlink 记录里抹去范围外对端的 target（见 maskHistoryTargets）。
func (uc *CIUsecase) maskHistories(ctx context.Context, scope Scope, items []*History) error {
	byModel := map[string][]string{}
	for _, h := range items {
		// purge 留痕不含属性值，且它所属的类型可能已被删除：不取字段定义。
		if h == nil || h.ModelCode == "" || h.Action == ActionPurge {
			continue
		}
		codes, ok := byModel[h.ModelCode]
		if !ok {
			fields, err := uc.fields.ListByModel(ctx, h.ModelCode)
			if err != nil {
				return err
			}
			codes = sensitiveCodes(fields)
			byModel[h.ModelCode] = codes
		}
		if len(codes) == 0 {
			continue
		}
		for _, side := range []string{"before", "after"} {
			if m, ok := h.Diff[side].(map[string]any); ok {
				if attrs, ok := m["attrs"].(map[string]any); ok {
					MaskAttrs(attrs, codes)
				}
			}
		}
	}
	return uc.maskHistoryTargets(ctx, scope, items)
}

// maskHistoryTargets 受限调用者的关联历史：target 带着对端的 id / name / modelCode，范围内资源
// 的历史会带出范围外对端的名称与 ID。对端类型不在范围内的直接抹去；环境受限时对端环境要回查
// （一页一次批量取），已删除或环境不在范围内的同样抹去——不存在与越权同形，也不泄露数量。
// 记录本身保留：动作、关系类型与方向是当前资源自己的历史。
func (uc *CIUsecase) maskHistoryTargets(ctx context.Context, scope Scope, items []*History) error {
	if scope.Unrestricted {
		return nil
	}
	// 环境不限、且并集已经精确时只看类型即可；否则要回查对端的环境，按「类型 × 环境」整体判定。
	needEnv := !scope.EnvUnrestricted || scope.GrantFilter() != nil
	ids := make([]string, 0, len(items))
	for _, h := range items {
		if h == nil || (h.Action != ActionLink && h.Action != ActionUnlink) {
			continue
		}
		target, ok := h.Diff["target"].(map[string]any)
		if !ok {
			continue
		}
		id, _ := target["id"].(string)
		model, _ := target["modelCode"].(string)
		if !scope.AllowsModel(model) || !idgen.IsUUIDFold(id) {
			delete(h.Diff, "target")
			continue
		}
		if needEnv {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	peers, err := uc.cis.GetByIDs(ctx, ids)
	if err != nil {
		return err
	}
	visible := make(map[string]bool, len(peers))
	for _, p := range peers {
		visible[p.ID] = scope.Allows(p.ModelCode, p.Env)
	}
	for _, h := range items {
		if h == nil || (h.Action != ActionLink && h.Action != ActionUnlink) {
			continue
		}
		target, ok := h.Diff["target"].(map[string]any)
		if !ok {
			continue
		}
		if id, _ := target["id"].(string); !visible[id] {
			delete(h.Diff, "target")
		}
	}
	return nil
}

func sensitiveCodes(fields []*Field) []string {
	var codes []string
	for _, f := range fields {
		if f.Sensitive {
			codes = append(codes, f.Code)
		}
	}
	return codes
}

// MaskAttrs 把 attrs 中存在且非空的敏感键替换为 MaskedValue。
func MaskAttrs(attrs map[string]any, codes []string) {
	for _, code := range codes {
		if v, ok := attrs[code]; ok && v != nil {
			attrs[code] = MaskedValue
		}
	}
}

// dropMaskedValues 写入前移除值等于占位符的敏感键（表单回显的脱敏值不得覆盖真实值）。
func dropMaskedValues(fields []*Field, patch map[string]any) map[string]any {
	if len(patch) == 0 {
		return patch
	}
	for _, f := range fields {
		if f.Sensitive {
			if v, ok := patch[f.Code]; ok && v == MaskedValue {
				delete(patch, f.Code)
			}
		}
	}
	return patch
}

// rejectExternalIDChange 同步托管资源的外部标识是采集对账的锚点（对账按它匹配已存在的资源）：
// 人工改掉它之后，下一次同步会匹配不上——该资源被判「消失」、宽限期后退役，采集行则作为新资源重建
// （历史断裂）。要改先解除同步托管（Unclaim）；同步来源自己写入时不受限。
func rejectExternalIDChange(actor Actor, cur *CI, upd CIUpdate) error {
	if upd.ExternalID == nil || *upd.ExternalID == cur.ExternalID {
		return nil
	}
	if actor.source() != SourceManual || !cmdbcontract.IsSyncSource(cur.Source) {
		return nil
	}
	return detail(ErrCIInvalid, "external id of a sync-managed resource is the reconciliation anchor; unclaim it before changing it")
}

// Update 更新资源：乐观锁；属性按键合并后全量重校验；只记录真实变化。校验与合并见 applyUpdate
// （导入试运行的预演走同一实现）；scope 为调用者数据范围，用于 ref 字段引用的范围校验。
// 返回值：有变化时重新读取并脱敏，无变化时返回当前资源（脱敏）。
