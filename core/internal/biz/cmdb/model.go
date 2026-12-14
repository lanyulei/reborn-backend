package biz

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/core/internal/pkg/formschema"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"

	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"
)

// 资源类型状态。
const (
	ModelStatusEnabled  int32 = 1
	ModelStatusDisabled int32 = 2
)

// 字段数据类型（字面量即 DDL / proto 契约；取值校验实现见 internal/pkg/formschema，
// 常量在此引用同一组定义，两处不会漂移）。
const (
	FieldTypeString = formschema.TypeString
	FieldTypeInt    = formschema.TypeInt
	FieldTypeFloat  = formschema.TypeFloat
	FieldTypeBool   = formschema.TypeBool
	FieldTypeEnum   = formschema.TypeEnum
	// FieldTypeMultiEnum 多选枚举：取值为枚举值（字符串）的列表，每项须属于 enum_values；空列表 = 未填。
	// 取值校验复用 formschema 的 enum + Multiple（见 schemaFields），CMDB 以独立的类型字面量持久化。
	FieldTypeMultiEnum = "multi_enum"
	FieldTypeDatetime  = formschema.TypeDatetime
	FieldTypeJSON      = formschema.TypeJSON
	FieldTypeIP        = formschema.TypeIP
	FieldTypeRef       = formschema.TypeRef
)

// 字段归属。
const (
	FieldOwnerManual = cmdbcontract.FieldOwnerManual
	FieldOwnerSync   = cmdbcontract.FieldOwnerSync
	FieldOwnerBoth   = cmdbcontract.FieldOwnerBoth
)

// 关系基数与删除策略。
const (
	CardinalityOneToOne   = "one_to_one"
	CardinalityOneToMany  = "one_to_many"
	CardinalityManyToMany = "many_to_many"
	OnDeleteRestrict      = cmdbcontract.OnDeleteRestrict
	OnDeleteCascadeRetire = cmdbcontract.OnDeleteCascadeRetire
	// ModelAny 关系端通配。
	ModelAny = cmdbcontract.ModelAny
)

// Model 资源类型（元数据）。
type Model struct {
	Code        string
	Name        string
	Category    string
	Icon        string
	Description string
	Status      int32
	Builtin     bool
	CICount     int64
	CreateTime  time.Time
	UpdateTime  time.Time
}

// ModelFilter 类型列表过滤；零值不过滤。
type ModelFilter struct {
	Keyword  string
	Category string
	Status   *int32
}

// ModelUpdate 类型部分更新；nil 不更新。
type ModelUpdate struct {
	Name        *string
	Category    *string
	Icon        *string
	Description *string
	Status      *int32
}

// FieldRule 字段校验规则（jsonb 持久化，json 标签即契约）。
type FieldRule struct {
	Pattern *string  `json:"pattern,omitempty"`
	Min     *float64 `json:"min,omitempty"`
	Max     *float64 `json:"max,omitempty"`
	MinLen  *int32   `json:"minLen,omitempty"`
	MaxLen  *int32   `json:"maxLen,omitempty"`
	// Default 新建资源时未提供该属性则填入的缺省值（nil = 不设）。只在创建链路生效（手工新建、导入），
	// 不回填存量资源，也不参与更新。取值经 JSON 往返：数字为 float64、列表为 []any。
	Default any `json:"default,omitempty"`
}

// IsZero 报告规则是否为空（Default 可能持有切片，不能用 == 比较整个结构）。
func (r FieldRule) IsZero() bool {
	return r.Pattern == nil && r.Min == nil && r.Max == nil && r.MinLen == nil && r.MaxLen == nil && r.Default == nil
}

// isEnumType 报告类型是否带枚举值（单选 / 多选枚举）。
func isEnumType(typ string) bool {
	return typ == FieldTypeEnum || typ == FieldTypeMultiEnum
}

// Field 类型字段定义。
type Field struct {
	ID        string
	ModelCode string
	Code      string
	Name      string
	Type      string
	Required  bool
	// Unique 只读派生值：被任一唯一规则引用（唯一约束经唯一规则维护，见 UniqueRule）。
	Unique     bool
	EnumValues []string
	// EnumLabels 枚举展示值（实际值 → 展示值）；仅显示层使用，可为空。
	EnumLabels  map[string]string
	RefModel    string
	Rule        FieldRule
	Owner       string
	ListVisible bool
	Sort        int32
	Description string
	Deprecated  bool
	// Indexed 为 attrs->>code 建表达式索引（data 层维护 DDL）。
	Indexed bool
	// Sensitive 敏感属性：读取、历史、导出一律脱敏。
	Sensitive  bool
	CreateTime time.Time
	UpdateTime time.Time
}

// FieldUpdate 字段部分更新；nil 不更新（EnumValues/Rule 非 nil 整组替换）。
type FieldUpdate struct {
	Name     *string
	Required *bool
	// Unique 已停用（唯一约束经唯一规则维护）：与当前派生值不同时拒绝，不落库。
	Unique     *bool
	EnumValues *[]string
	// EnumLabels 随 EnumValues 整组替换（proto3 map 无 presence，由服务层联动置位）。
	EnumLabels  *map[string]string
	Rule        *FieldRule
	Owner       *string
	ListVisible *bool
	Sort        *int32
	Description *string
	Indexed     *bool
	Sensitive   *bool
}

// AttrIndexer 属性表达式索引维护（data 层以 DDL 实现；幂等）。
type AttrIndexer interface {
	EnsureAttrIndex(ctx context.Context, modelCode, fieldCode string) error
	DropAttrIndex(ctx context.Context, modelCode, fieldCode string) error
}

// RelationType 关系类型（有向 src → dst）。
type RelationType struct {
	Code          string
	Name          string
	ForwardName   string
	BackwardName  string
	SrcModel      string
	DstModel      string
	Cardinality   string
	OnDelete      string
	Description   string
	RelationCount int64
	CreateTime    time.Time
	UpdateTime    time.Time
}

// RelationTypeUpdate 关系类型部分更新。
type RelationTypeUpdate struct {
	Name         *string
	ForwardName  *string
	BackwardName *string
	OnDelete     *string
	Description  *string
}

// AppliesTo 报告关系类型是否适用于某资源类型（任一端匹配或通配）。
func (t *RelationType) AppliesTo(modelCode string) bool {
	return t.SrcModel == ModelAny || t.SrcModel == modelCode || t.DstModel == ModelAny || t.DstModel == modelCode
}

// ModelRepo 资源类型仓储接口（data 层实现）。
type ModelRepo interface {
	Create(ctx context.Context, m *Model) error
	Get(ctx context.Context, code string) (*Model, error)
	List(ctx context.Context, filter ModelFilter, page, pageSize int64) ([]*Model, int64, error)
	Update(ctx context.Context, code string, upd ModelUpdate) error
	SoftDelete(ctx context.Context, code string, at time.Time) error
}

// ModelDeleteGuard 类型仓储的可选能力：删除类型前的两项引用检查。只读、不改变删除本身——
// 检查通过后仍走 ModelRepo.SoftDelete。生产仓储必须实现（编译期断言）；未实现时（内存桩）
// 跳过这两项检查，行为与补检查之前一致。
type ModelDeleteGuard interface {
	// DeletedCICount 回收站里（已软删）该类型的资源数。类型删除后这些资源无法恢复（恢复要先过
	// 类型检查），也没有彻底删除接口。
	DeletedCICount(ctx context.Context, modelCode string) (int64, error)
	// RefFields 其它未删除类型下指向该类型、未废弃的 ref 字段，形如 "model.field"。类型编码是主键、
	// 软删后不可重建，被引用时删掉会让那些字段的任何更新都因 ref_model 不存在而失败。
	RefFields(ctx context.Context, modelCode string) ([]string, error)
}

// FieldRepo 类型字段仓储接口。
type FieldRepo interface {
	Create(ctx context.Context, f *Field) error
	Get(ctx context.Context, modelCode, id string) (*Field, error)
	ListByModel(ctx context.Context, modelCode string) ([]*Field, error)
	Update(ctx context.Context, modelCode, id string, upd FieldUpdate) error
	// Deprecate 废弃字段；字段仍被唯一规则引用时返回 ErrFieldInUse（与规则变更同一把锁，无竞争窗口）。
	Deprecate(ctx context.Context, modelCode, id string) error
}

// RelationTypeRepo 关系类型仓储接口。
type RelationTypeRepo interface {
	Create(ctx context.Context, t *RelationType) error
	Get(ctx context.Context, code string) (*RelationType, error)
	// List 全部关系类型；modelCode 非空时只返回适用于该类型的。
	List(ctx context.Context, modelCode string) ([]*RelationType, error)
	Update(ctx context.Context, code string, upd RelationTypeUpdate) error
	SoftDelete(ctx context.Context, code string, at time.Time) error
}

// ModelUsecase 资源模型用例：类型、字段、关系类型的维护与校验。
type ModelUsecase struct {
	models      ModelRepo
	fields      FieldRepo
	relTypes    RelationTypeRepo
	relations   RelationRepo
	views       ViewRepo
	indexer     AttrIndexer
	groups      GroupRepo
	audits      SchemaAuditRepo
	uniqueRules UniqueRuleRepo
}

// ModelDeps 资源类型用例的依赖。
type ModelDeps struct {
	Models      ModelRepo
	Fields      FieldRepo
	RelTypes    RelationTypeRepo
	Relations   RelationRepo
	Views       ViewRepo
	Indexer     AttrIndexer
	Groups      GroupRepo
	Audits      SchemaAuditRepo
	UniqueRules UniqueRuleRepo
}

// NewModelUsecase new a ModelUsecase.
func NewModelUsecase(d ModelDeps) *ModelUsecase {
	return &ModelUsecase{models: d.Models, fields: d.Fields, relTypes: d.RelTypes, relations: d.Relations, views: d.Views, indexer: d.Indexer, groups: d.Groups, audits: d.Audits, uniqueRules: d.UniqueRules}
}

// CreateModel 创建资源类型（缺省启用）；所属分组须存在。
func (uc *ModelUsecase) CreateModel(ctx context.Context, m *Model) (*Model, error) {
	if _, err := uc.groups.Get(ctx, m.Category); err != nil {
		return nil, err
	}
	now := time.Now()
	m.Status = ModelStatusEnabled
	m.Builtin = false
	m.CreateTime, m.UpdateTime = now, now
	if err := uc.models.Create(ctx, m); err != nil {
		return nil, err
	}
	created, err := uc.models.Get(ctx, m.Code)
	if err != nil {
		return nil, err
	}
	recordSchemaAudit(ctx, uc.audits, AuditTargetModel, created.Code, created.Name, created.Code, AuditActionCreate, nil, modelAuditMap(created))
	return created, nil
}

// GetModel 查询类型详情：类型 + 字段（按 sort/code 排序）+ 适用关系类型。
func (uc *ModelUsecase) GetModel(ctx context.Context, code string) (*Model, []*Field, []*RelationType, error) {
	m, err := uc.models.Get(ctx, code)
	if err != nil {
		return nil, nil, nil, err
	}
	fields, err := uc.fields.ListByModel(ctx, code)
	if err != nil {
		return nil, nil, nil, err
	}
	sortFields(fields)
	types, err := uc.relTypes.List(ctx, code)
	if err != nil {
		return nil, nil, nil, err
	}
	return m, fields, types, nil
}

// ListModels 分页查询类型。
func (uc *ModelUsecase) ListModels(ctx context.Context, filter ModelFilter, page, pageSize int64) ([]*Model, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	return uc.models.List(ctx, filter, page, pageSize)
}

// UpdateModel 更新类型并返回最新值；变更分组时目标分组须存在。
func (uc *ModelUsecase) UpdateModel(ctx context.Context, code string, upd ModelUpdate) (*Model, error) {
	before, err := uc.models.Get(ctx, code)
	if err != nil {
		return nil, err
	}
	if upd.Category != nil && *upd.Category != before.Category {
		if _, err := uc.groups.Get(ctx, *upd.Category); err != nil {
			return nil, err
		}
	}
	if err := uc.models.Update(ctx, code, upd); err != nil {
		return nil, err
	}
	after, err := uc.models.Get(ctx, code)
	if err != nil {
		return nil, err
	}
	if b, a := diffAuditMaps(modelAuditMap(before), modelAuditMap(after)); len(a) > 0 {
		recordSchemaAudit(ctx, uc.audits, AuditTargetModel, code, after.Name, code, AuditActionUpdate, b, a)
	}
	return after, nil
}

// DeleteModel 软删类型：内置不可删；仍有资源（含回收站里的）、被关系类型显式引用、或被其它类型的
// ref 字段引用时拒绝（ErrModelInUse）。无引用时的删除行为不变。
func (uc *ModelUsecase) DeleteModel(ctx context.Context, code string) error {
	m, err := uc.models.Get(ctx, code)
	if err != nil {
		return err
	}
	if m.Builtin {
		return detail(ErrModelInUse, "builtin model")
	}
	if m.CICount > 0 {
		return detail(ErrModelInUse, "%d resources", m.CICount)
	}
	types, err := uc.relTypes.List(ctx, "")
	if err != nil {
		return err
	}
	for _, t := range types {
		if t.SrcModel == code || t.DstModel == code {
			return detail(ErrModelInUse, "referenced by relation type %s", t.Code)
		}
	}
	if guard, ok := uc.models.(ModelDeleteGuard); ok {
		deleted, err := guard.DeletedCICount(ctx, code)
		if err != nil {
			return err
		}
		if deleted > 0 {
			return detail(ErrModelInUse, "%d deleted resources are still in the recycle bin", deleted)
		}
		refs, err := guard.RefFields(ctx, code)
		if err != nil {
			return err
		}
		if len(refs) > 0 {
			return detail(ErrModelInUse, "referenced by ref field(s) %s", strings.Join(refs, ", "))
		}
	}
	if err := uc.models.SoftDelete(ctx, code, time.Now()); err != nil {
		return err
	}
	recordSchemaAudit(ctx, uc.audits, AuditTargetModel, code, m.Name, code, AuditActionDelete, modelAuditMap(m), nil)
	return nil
}

// CreateField 新增字段：类型存在、定义自洽（enum 有值、ref 指向存在的类型、规则与类型匹配）。
func (uc *ModelUsecase) CreateField(ctx context.Context, f *Field) (*Field, error) {
	if _, err := uc.models.Get(ctx, f.ModelCode); err != nil {
		return nil, err
	}
	// 唯一约束经唯一规则维护；字段上的开关已停用（明确拒绝，不静默忽略）。
	if f.Unique {
		return nil, detail(ErrFieldInvalid, "unique is managed by unique rules; create a unique rule instead")
	}
	if f.Owner == "" {
		f.Owner = FieldOwnerManual
	}
	// 非枚举字段不保存枚举值 / 展示值（与 UpdateField 一致：忽略而非落库）
	if !isEnumType(f.Type) {
		f.EnumValues, f.EnumLabels = nil, nil
	}
	f.EnumLabels = dropEmptyLabels(f.EnumLabels)
	if err := uc.validateFieldDefinition(ctx, f.Type, f.EnumValues, f.EnumLabels, f.RefModel, f.Rule); err != nil {
		return nil, err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	now := time.Now()
	f.ID, f.CreateTime, f.UpdateTime = id, now, now
	if err := uc.fields.Create(ctx, f); err != nil {
		return nil, err
	}
	if f.Indexed {
		if err := uc.indexer.EnsureAttrIndex(ctx, f.ModelCode, f.Code); err != nil {
			// 建索引失败：回滚 indexed 标记（字段已创建，保持标记与实际索引一致）。
			off := false
			_ = uc.fields.Update(ctx, f.ModelCode, f.ID, FieldUpdate{Indexed: &off})
			return nil, err
		}
	}
	created, err := uc.fields.Get(ctx, f.ModelCode, f.ID)
	if err != nil {
		return nil, err
	}
	recordSchemaAudit(ctx, uc.audits, AuditTargetField, created.Code, created.Name, created.ModelCode, AuditActionCreate, nil, fieldAuditMap(created))
	return created, nil
}

// UpdateField 更新字段（编码与数据类型不可改）。
func (uc *ModelUsecase) UpdateField(ctx context.Context, modelCode, id string, upd FieldUpdate) (*Field, error) {
	cur, err := uc.fields.Get(ctx, modelCode, id)
	if err != nil {
		return nil, err
	}
	// 非枚举字段忽略枚举值 / 展示值；展示值只随枚举组整组替换（单独提供时忽略）。
	if !isEnumType(cur.Type) || upd.EnumValues == nil {
		upd.EnumValues, upd.EnumLabels = nil, nil
	}
	// 唯一约束经唯一规则维护：unique 与当前派生值一致时忽略（兼容旧客户端回传），不同则拒绝。
	if upd.Unique != nil && *upd.Unique != cur.Unique {
		return nil, detail(ErrFieldInvalid, "unique is managed by unique rules; edit the unique rules instead")
	}
	upd.Unique = nil
	// 被唯一规则引用的字段不可设为敏感（唯一性会成为取值探测手段）。
	if upd.Sensitive != nil && *upd.Sensitive && !cur.Sensitive {
		rules, err := uc.uniqueRules.ListByField(ctx, modelCode, cur.Code)
		if err != nil {
			return nil, err
		}
		if len(rules) > 0 {
			return nil, detail(ErrFieldInUse, "field %q is used by unique rule %q; remove it from the rule first", cur.Code, rules[0].Name)
		}
	}
	enumValues, rule := cur.EnumValues, cur.Rule
	enumLabels := cur.EnumLabels
	if upd.EnumValues != nil {
		enumValues = *upd.EnumValues
		// 枚举组替换时展示值一并替换（未随请求提供即清空；空串展示值丢弃）
		if upd.EnumLabels != nil {
			enumLabels = dropEmptyLabels(*upd.EnumLabels)
		} else {
			enumLabels = nil
		}
	}
	if upd.Rule != nil {
		rule = *upd.Rule
	}
	if err := uc.validateFieldDefinition(ctx, cur.Type, enumValues, enumLabels, cur.RefModel, rule); err != nil {
		return nil, err
	}
	// 枚举组替换时展示值同步替换，保证落库状态与校验状态一致
	if upd.EnumValues != nil {
		upd.EnumLabels = &enumLabels
	}
	if err := uc.fields.Update(ctx, modelCode, id, upd); err != nil {
		return nil, err
	}
	if upd.Indexed != nil && *upd.Indexed != cur.Indexed {
		var err error
		if *upd.Indexed {
			err = uc.indexer.EnsureAttrIndex(ctx, modelCode, cur.Code)
		} else {
			err = uc.indexer.DropAttrIndex(ctx, modelCode, cur.Code)
		}
		if err != nil {
			// DDL 失败：回滚 indexed 标记，保持标记与实际索引一致。
			_ = uc.fields.Update(ctx, modelCode, id, FieldUpdate{Indexed: &cur.Indexed})
			return nil, err
		}
	}
	after, err := uc.fields.Get(ctx, modelCode, id)
	if err != nil {
		return nil, err
	}
	if b, a := diffAuditMaps(fieldAuditMap(cur), fieldAuditMap(after)); len(a) > 0 {
		recordSchemaAudit(ctx, uc.audits, AuditTargetField, after.Code, after.Name, modelCode, AuditActionUpdate, b, a)
	}
	return after, nil
}

// DeprecateField 废弃字段（数据保留，不再展示与校验）；仍被唯一规则引用时拒绝。
func (uc *ModelUsecase) DeprecateField(ctx context.Context, modelCode, id string) error {
	cur, err := uc.fields.Get(ctx, modelCode, id)
	if err != nil {
		return err
	}
	// 先给出指明规则的错误；仓储在锁内再判一次（并发建规则时兜底）。
	rules, err := uc.uniqueRules.ListByField(ctx, modelCode, cur.Code)
	if err != nil {
		return err
	}
	if len(rules) > 0 {
		return detail(ErrFieldInUse, "field %q is used by unique rule %q; remove it from the rule first", cur.Code, rules[0].Name)
	}
	if err := uc.fields.Deprecate(ctx, modelCode, id); err != nil {
		return err
	}
	recordSchemaAudit(ctx, uc.audits, AuditTargetField, cur.Code, cur.Name, modelCode, AuditActionDelete, fieldAuditMap(cur), nil)
	return nil
}

// dropEmptyLabels 去掉展示值为空串的项（空串 = 不设展示值，不落库）。
func dropEmptyLabels(labels map[string]string) map[string]string {
	if len(labels) == 0 {
		return labels
	}
	out := make(map[string]string, len(labels))
	for k, v := range labels {
		if v != "" {
			out[k] = v
		}
	}
	return out
}

// validateFieldDefinition 字段定义自洽性校验。
func (uc *ModelUsecase) validateFieldDefinition(ctx context.Context, typ string, enumValues []string, enumLabels map[string]string, refModel string, rule FieldRule) error {
	switch typ {
	case FieldTypeEnum, FieldTypeMultiEnum:
		if len(enumValues) == 0 {
			return detail(ErrFieldInvalid, "%s field requires enum_values", typ)
		}
		if len(slices.Compact(slices.Sorted(slices.Values(enumValues)))) != len(enumValues) {
			return detail(ErrFieldInvalid, "duplicate enum values")
		}
		// 展示值的键必须属于枚举值；值 1-64 位（空串即删除该展示值）
		for k, v := range enumLabels {
			if !slices.Contains(enumValues, k) {
				return detail(ErrFieldInvalid, "enum label key %q not in enum_values", k)
			}
			if l := len([]rune(v)); l > 64 {
				return detail(ErrFieldInvalid, "enum label of %q exceeds 64 chars", k)
			}
		}
	case FieldTypeRef:
		if refModel == "" {
			return detail(ErrFieldInvalid, "ref field requires ref_model")
		}
		if _, err := uc.models.Get(ctx, refModel); err != nil {
			return detail(ErrFieldInvalid, "ref_model %s not found", refModel)
		}
	case FieldTypeString, FieldTypeInt, FieldTypeFloat, FieldTypeBool, FieldTypeDatetime, FieldTypeJSON, FieldTypeIP:
	default:
		return detail(ErrFieldInvalid, "unsupported type %s", typ)
	}
	if !isEnumType(typ) && len(enumLabels) > 0 {
		return detail(ErrFieldInvalid, "enum_labels only applies to enum fields")
	}
	if rule.Pattern != nil && *rule.Pattern != "" {
		if typ != FieldTypeString {
			return detail(ErrFieldInvalid, "pattern only applies to string fields")
		}
		if _, err := compilePattern(*rule.Pattern); err != nil {
			return detail(ErrFieldInvalid, "invalid pattern: %v", err)
		}
	}
	if (rule.Min != nil || rule.Max != nil) && typ != FieldTypeInt && typ != FieldTypeFloat {
		return detail(ErrFieldInvalid, "min/max only apply to numeric fields")
	}
	if rule.Min != nil && rule.Max != nil && *rule.Min > *rule.Max {
		return detail(ErrFieldInvalid, "min greater than max")
	}
	if (rule.MinLen != nil || rule.MaxLen != nil) && typ != FieldTypeString {
		return detail(ErrFieldInvalid, "min_len/max_len only apply to string fields")
	}
	if rule.MinLen != nil && rule.MaxLen != nil && *rule.MinLen > *rule.MaxLen {
		return detail(ErrFieldInvalid, "min_len greater than max_len")
	}
	return validateFieldDefault(typ, enumValues, rule)
}

// validateFieldDefault 缺省值须符合字段自身的类型、枚举值与规则（复用取值校验），且不能是空值
// （空串 / 空列表没有「缺省」的意义，直接不设）。json / ref 不支持缺省值：前者没有可校验的形状，
// 后者的对端是否存在、是否在调用者范围内要到写入时才能判定。
func validateFieldDefault(typ string, enumValues []string, rule FieldRule) error {
	if rule.Default == nil {
		return nil
	}
	if typ == FieldTypeJSON || typ == FieldTypeRef {
		return detail(ErrFieldInvalid, "default is not supported for %s fields", typ)
	}
	const code = "default"
	probe := &Field{Code: code, Type: typ, EnumValues: enumValues, Rule: FieldRule{Pattern: rule.Pattern, Min: rule.Min, Max: rule.Max, MinLen: rule.MinLen, MaxLen: rule.MaxLen}}
	out, err := formschema.Validate(schemaFields([]*Field{probe}), map[string]any{code: rule.Default}, true)
	if err != nil {
		return detail(ErrFieldInvalid, "invalid default: %s", strings.TrimPrefix(err.Error(), "field \"default\" "))
	}
	if v, ok := out[code]; !ok || v == "" {
		return detail(ErrFieldInvalid, "default must not be empty")
	}
	return nil
}

// ListRelationTypes 查询关系类型；modelCode 非空时过滤适用项。
func (uc *ModelUsecase) ListRelationTypes(ctx context.Context, modelCode string) ([]*RelationType, error) {
	return uc.relTypes.List(ctx, modelCode)
}

// CreateRelationType 创建关系类型：两端类型须存在（或通配），两端不得同为通配。
func (uc *ModelUsecase) CreateRelationType(ctx context.Context, t *RelationType) (*RelationType, error) {
	if t.SrcModel == ModelAny && t.DstModel == ModelAny {
		return nil, detail(ErrFieldInvalid, "src_model and dst_model cannot both be *")
	}
	for _, code := range []string{t.SrcModel, t.DstModel} {
		if code == ModelAny {
			continue
		}
		if _, err := uc.models.Get(ctx, code); err != nil {
			return nil, err
		}
	}
	if t.OnDelete == "" {
		t.OnDelete = OnDeleteRestrict
	}
	now := time.Now()
	t.CreateTime, t.UpdateTime = now, now
	if err := uc.relTypes.Create(ctx, t); err != nil {
		return nil, err
	}
	created, err := uc.relTypes.Get(ctx, t.Code)
	if err != nil {
		return nil, err
	}
	recordSchemaAudit(ctx, uc.audits, AuditTargetRelationType, created.Code, created.Name, created.SrcModel, AuditActionCreate, nil, relationTypeAuditMap(created))
	return created, nil
}

// UpdateRelationType 更新关系类型（编码与两端类型不可改）。
func (uc *ModelUsecase) UpdateRelationType(ctx context.Context, code string, upd RelationTypeUpdate) (*RelationType, error) {
	before, err := uc.relTypes.Get(ctx, code)
	if err != nil {
		return nil, err
	}
	if err := uc.relTypes.Update(ctx, code, upd); err != nil {
		return nil, err
	}
	after, err := uc.relTypes.Get(ctx, code)
	if err != nil {
		return nil, err
	}
	if b, a := diffAuditMaps(relationTypeAuditMap(before), relationTypeAuditMap(after)); len(a) > 0 {
		recordSchemaAudit(ctx, uc.audits, AuditTargetRelationType, code, after.Name, after.SrcModel, AuditActionUpdate, b, a)
	}
	return after, nil
}

// DeleteRelationType 软删关系类型；仍有关系实例时拒绝。
func (uc *ModelUsecase) DeleteRelationType(ctx context.Context, code string) error {
	t, err := uc.relTypes.Get(ctx, code)
	if err != nil {
		return err
	}
	if t.RelationCount > 0 {
		return detail(ErrRelationTypeInUse, "%d relations", t.RelationCount)
	}
	if err := uc.relTypes.SoftDelete(ctx, code, time.Now()); err != nil {
		return err
	}
	recordSchemaAudit(ctx, uc.audits, AuditTargetRelationType, code, t.Name, t.SrcModel, AuditActionDelete, relationTypeAuditMap(t), nil)
	return nil
}

// sortFields 按 sort 升序、code 字典序稳定排序。
func sortFields(fields []*Field) {
	slices.SortStableFunc(fields, func(a, b *Field) int {
		if a.Sort != b.Sort {
			return int(a.Sort - b.Sort)
		}
		return compareString(a.Code, b.Code)
	})
}

func compareString(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}
