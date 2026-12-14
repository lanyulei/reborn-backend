package biz

import (
	"errors"

	"github.com/lanyulei/reborn/backend/core/internal/pkg/formschema"
)

// compilePattern 字段正则编译（带缓存）；字段定义校验与取值校验共用同一实现。
var compilePattern = formschema.CompilePattern

// schemaFields 把 CMDB 字段定义转换为通用字段校验定义（只取参与取值校验的属性；
// Owner / Indexed / Sensitive 等域专有属性不参与）。单次分配，逐字段零额外分配。
func schemaFields(fields []*Field) []formschema.Field {
	out := make([]formschema.Field, len(fields))
	for i, f := range fields {
		out[i] = formschema.Field{
			Code:       f.Code,
			Type:       f.Type,
			Required:   f.Required,
			EnumValues: f.EnumValues,
			Rule:       formschema.Rule{Pattern: f.Rule.Pattern, Min: f.Rule.Min, Max: f.Rule.Max, MinLen: f.Rule.MinLen, MaxLen: f.Rule.MaxLen},
			Deprecated: f.Deprecated,
		}
		// 多选枚举 = formschema 的 enum + Multiple：取值为枚举值列表（去重、空列表视为未填）。
		if f.Type == FieldTypeMultiEnum {
			out[i].Type, out[i].Multiple = formschema.TypeEnum, true
		}
	}
	return out
}

// applyDefaults 创建链路的缺省值：未提供（键不存在或为 nil）且字段未废弃、配置了缺省值的属性填入缺省值。
// 只在创建时调用（手工新建、导入新建），更新不补缺省；返回新 map，不改入参。缺省值随后与其它属性一起
// 过 ValidateAttrs（字段定义保存时已校验过，这里只是再归一一遍）。
func applyDefaults(fields []*Field, attrs map[string]any) map[string]any {
	out := make(map[string]any, len(attrs)+len(fields))
	for k, v := range attrs {
		out[k] = v
	}
	for _, f := range fields {
		if f.Deprecated || f.Rule.Default == nil {
			continue
		}
		if v, ok := out[f.Code]; !ok || v == nil {
			out[f.Code] = cloneValue(f.Rule.Default)
		}
	}
	return out
}

// cloneValue 复制 JSON 形状的值（列表 / 对象逐层复制），避免多条资源共享同一个缺省值切片。
func cloneValue(v any) any {
	switch t := v.(type) {
	case []any:
		out := make([]any, len(t))
		for i := range t {
			out[i] = cloneValue(t[i])
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, item := range t {
			out[k] = cloneValue(item)
		}
		return out
	default:
		return v
	}
}

// normalizeAttrFilter 把多选枚举字段的过滤值归一为「任一匹配」的列表：请求里给单个值（列表筛选、
// 保存的视图）时包成单元素列表，仓储据此走 jsonb 数组的包含判断（见 ciRepo.List）。其它字段不动。
func normalizeAttrFilter(fields []*Field, attrs map[string]any) {
	for _, f := range fields {
		if f.Type != FieldTypeMultiEnum {
			continue
		}
		if v, ok := attrs[f.Code]; ok {
			if s, isStr := v.(string); isStr {
				attrs[f.Code] = []any{s}
			}
		}
	}
}

// attrError 把通用校验错误映射为 CMDB 业务错误（ErrCIInvalid，文案原样透出）。
func attrError(err error) error {
	var fe *formschema.Error
	if errors.As(err, &fe) {
		return detail(ErrCIInvalid, "%s", fe.Error())
	}
	return err
}

// ValidateAttrs 按字段定义校验并归一化属性：
//   - 未定义或已废弃的键拒绝（防脏数据）；
//   - partial=false 时必填字段必须出现且非空；
//   - 各类型归一：int → int64、float → float64、datetime → RFC3339 字符串、ip → 规范化文本；
//   - value 为 nil 表示清空该键（返回值中不包含）。
//
// 校验实现收敛在 internal/pkg/formschema（与工单表单等共用），此处只做字段
// 定义转换与错误码映射。
func ValidateAttrs(fields []*Field, attrs map[string]any, partial bool) (map[string]any, error) {
	out, err := formschema.Validate(schemaFields(fields), attrs, partial)
	if err != nil {
		return nil, attrError(err)
	}
	return out, nil
}

// checkRequired 合并后的属性须包含全部启用的必填字段。只看键是否存在且非 nil：存量值不重校验
// （字段规则 / 枚举值收紧后不阻塞无关更新），已废弃字段的遗留键忽略。存量的空串在这里不拦——
// 本次写入的空串由 validateAttrs（formschema.Validate）拒绝，存量的由质量看板的缺必填提示
// （data 层 qualityMissingRequired 把空串计入）。
func checkRequired(fields []*Field, attrs map[string]any) error {
	if err := formschema.CheckRequired(schemaFields(fields), attrs); err != nil {
		return attrError(err)
	}
	return nil
}
