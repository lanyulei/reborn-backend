package biz

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/paging"
)

// 模型定义导出 / 导入：把分组、模型（字段、唯一规则、详情布局）与关系类型打成一份 JSON 包，在环境之间搬运或留作备份。
// 导入只做新增与更新，从不删除、废弃任何东西；全部写入都经由既有用例方法（CreateModel / UpdateField / ...），
// 校验、变更记录与索引维护与手工操作完全一致。

// SchemaBundleVersion 当前的包格式版本；导入只接受这一个版本。
const SchemaBundleVersion = 1

// SchemaBundle 模型定义包（JSON 契约：json 标签即字段名；不含 id、时间、计数、内置标记与已废弃字段）。
type SchemaBundle struct {
	Version    int    `json:"version"`
	ExportedAt string `json:"exported_at,omitempty"`
	// Groups 被导出模型引用到的分组。
	Groups []SchemaBundleGroup `json:"groups"`
	Models []SchemaBundleModel `json:"models"`
	// RelationTypes 两端都落在导出范围内（或为通配）的关系类型。
	RelationTypes []SchemaBundleRelationType `json:"relation_types"`
}

// SchemaBundleGroup 分组定义。
type SchemaBundleGroup struct {
	Code string `json:"code"`
	Name string `json:"name"`
	Sort int32  `json:"sort"`
}

// SchemaBundleModel 模型定义（字段、唯一规则、详情布局随模型走）。
type SchemaBundleModel struct {
	Code        string `json:"code"`
	Name        string `json:"name"`
	Category    string `json:"category"`
	Icon        string `json:"icon,omitempty"`
	Description string `json:"description,omitempty"`
	// Status 1 启用 / 2 停用；省略（0）按启用处理。
	Status      int32                    `json:"status"`
	Fields      []SchemaBundleField      `json:"fields"`
	UniqueRules []SchemaBundleUniqueRule `json:"unique_rules"`
	// View 人工配置过的详情布局；未配置时省略，导入时也不动目标环境的布局。
	View []ViewSection `json:"view,omitempty"`
}

// SchemaBundleField 字段定义（只含未废弃字段）。
type SchemaBundleField struct {
	Code        string            `json:"code"`
	Name        string            `json:"name"`
	Type        string            `json:"type"`
	Required    bool              `json:"required"`
	EnumValues  []string          `json:"enum_values,omitempty"`
	EnumLabels  map[string]string `json:"enum_labels,omitempty"`
	RefModel    string            `json:"ref_model,omitempty"`
	Rule        *FieldRule        `json:"rule,omitempty"`
	Owner       string            `json:"owner"`
	ListVisible bool              `json:"list_visible"`
	Sort        int32             `json:"sort"`
	Description string            `json:"description,omitempty"`
	Indexed     bool              `json:"indexed"`
	Sensitive   bool              `json:"sensitive"`
}

// SchemaBundleUniqueRule 唯一规则（按字段组识别，名称可改）。
type SchemaBundleUniqueRule struct {
	Name       string   `json:"name"`
	FieldCodes []string `json:"field_codes"`
}

// SchemaBundleRelationType 关系类型定义。
type SchemaBundleRelationType struct {
	Code         string `json:"code"`
	Name         string `json:"name"`
	ForwardName  string `json:"forward_name"`
	BackwardName string `json:"backward_name"`
	SrcModel     string `json:"src_model"`
	DstModel     string `json:"dst_model"`
	Cardinality  string `json:"cardinality"`
	OnDelete     string `json:"on_delete"`
	Description  string `json:"description,omitempty"`
}

// 导入变更的对象类型与变更种类。
const (
	SchemaTargetGroup        = AuditTargetGroup
	SchemaTargetModel        = AuditTargetModel
	SchemaTargetField        = AuditTargetField
	SchemaTargetUniqueRule   = AuditTargetUniqueRule
	SchemaTargetRelationType = AuditTargetRelationType
	SchemaTargetView         = "view"

	SchemaChangeCreate    = "create"
	SchemaChangeUpdate    = "update"
	SchemaChangeUnchanged = "unchanged"
	// SchemaChangeConflict 目标环境里已有同编码的对象，但不可改的属性（字段类型、引用模型、关系两端、基数）不同：跳过不写。
	SchemaChangeConflict = "conflict"
	// SchemaChangeSkipped 目标环境里的对象处于不能更新的状态（如字段已废弃）：跳过不写。
	SchemaChangeSkipped = "skipped"
)

// SchemaChange 导入计划里的一项变更。
type SchemaChange struct {
	TargetType string
	// ModelCode 所属模型（分组、关系类型为空）。
	ModelCode string
	// Code 对象编码；唯一规则为字段组（"a+b"）。
	Code string
	Kind string
	// Changed 更新时变化的属性名（包格式里的字段名）。
	Changed []string
	// Reason 冲突 / 跳过的原因；执行失败时为错误信息。
	Reason string
	// Applied 执行阶段已写入（试运行恒为 false；unchanged / conflict / skipped 没有写入动作，也为 false）。
	Applied bool

	apply func(ctx context.Context) error
}

// SchemaImportResult 导入结果：计划（或已执行）的变更清单与分项计数。
type SchemaImportResult struct {
	// Applied 全部需要写入的变更都已执行（试运行为 false）。
	Applied bool
	Changes []SchemaChange
	// 各种类的条数（与 proto 响应同宽）。
	Created, Updated, Unchanged, Conflicts, Skipped int32
	// Error 执行阶段的第一处错误；为空表示没有错误。各用例调用之间没有事务，出错前已写入的变更保留。
	Error string
}

var (
	schemaCodePattern      = regexp.MustCompile(`^[a-z][a-z0-9_]{1,63}$`)
	schemaFieldCodePattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)
	schemaFieldTypes       = []string{FieldTypeString, FieldTypeInt, FieldTypeFloat, FieldTypeBool, FieldTypeEnum, FieldTypeMultiEnum, FieldTypeDatetime, FieldTypeJSON, FieldTypeIP, FieldTypeRef}
	schemaFieldOwners      = []string{FieldOwnerManual, FieldOwnerSync, FieldOwnerBoth}
	schemaCardinalities    = []string{CardinalityOneToOne, CardinalityOneToMany, CardinalityManyToMany}
	schemaOnDeletes        = []string{OnDeleteRestrict, OnDeleteCascadeRetire}
)

// SchemaBundleMalformed 包的 JSON 形状不对（未知键、类型不匹配）；errors.Is 仍匹配 ErrSchemaBundleInvalid。
func SchemaBundleMalformed(err error) error {
	return detail(ErrSchemaBundleInvalid, "malformed bundle: %v", err)
}

// ExportSchema 导出模型定义：codes 为空导出全部未删除模型；指定的编码不存在返回 ErrModelNotFound。
// 分组取被导出模型引用到的；关系类型取两端都在导出范围内（或为通配）的。字段只导出未废弃的。
func (uc *ModelUsecase) ExportSchema(ctx context.Context, codes []string) (*SchemaBundle, error) {
	var models []*Model
	if len(codes) == 0 {
		all, err := uc.listAllModels(ctx)
		if err != nil {
			return nil, err
		}
		models = all
	} else {
		seen := map[string]bool{}
		for _, code := range codes {
			if seen[code] {
				continue
			}
			seen[code] = true
			m, err := uc.models.Get(ctx, code)
			if err != nil {
				return nil, err
			}
			models = append(models, m)
		}
	}
	slices.SortFunc(models, func(a, b *Model) int { return compareString(a.Code, b.Code) })

	bundle := &SchemaBundle{
		Version: SchemaBundleVersion, ExportedAt: time.Now().UTC().Format(time.RFC3339),
		Groups: []SchemaBundleGroup{}, Models: []SchemaBundleModel{}, RelationTypes: []SchemaBundleRelationType{},
	}
	inSet := map[string]bool{}
	groupSeen := map[string]bool{}
	for _, m := range models {
		inSet[m.Code] = true
		if !groupSeen[m.Category] {
			groupSeen[m.Category] = true
			g, err := uc.groups.Get(ctx, m.Category)
			if err != nil {
				return nil, err
			}
			bundle.Groups = append(bundle.Groups, SchemaBundleGroup{Code: g.Code, Name: g.Name, Sort: g.Sort})
		}
		item, err := uc.exportModel(ctx, m)
		if err != nil {
			return nil, err
		}
		bundle.Models = append(bundle.Models, *item)
	}
	slices.SortFunc(bundle.Groups, func(a, b SchemaBundleGroup) int {
		if a.Sort != b.Sort {
			return int(a.Sort - b.Sort)
		}
		return compareString(a.Code, b.Code)
	})
	types, err := uc.relTypes.List(ctx, "")
	if err != nil {
		return nil, err
	}
	for _, t := range types {
		if (t.SrcModel == ModelAny || inSet[t.SrcModel]) && (t.DstModel == ModelAny || inSet[t.DstModel]) {
			bundle.RelationTypes = append(bundle.RelationTypes, SchemaBundleRelationType{
				Code: t.Code, Name: t.Name, ForwardName: t.ForwardName, BackwardName: t.BackwardName,
				SrcModel: t.SrcModel, DstModel: t.DstModel, Cardinality: t.Cardinality, OnDelete: t.OnDelete, Description: t.Description,
			})
		}
	}
	slices.SortFunc(bundle.RelationTypes, func(a, b SchemaBundleRelationType) int { return compareString(a.Code, b.Code) })
	return bundle, nil
}

// listAllModels 翻页取全部未删除模型（含停用）。
func (uc *ModelUsecase) listAllModels(ctx context.Context) ([]*Model, error) {
	var out []*Model
	for page := int64(1); ; page++ {
		items, total, err := uc.models.List(ctx, ModelFilter{}, page, paging.MaxPageSize)
		if err != nil {
			return nil, err
		}
		out = append(out, items...)
		if len(items) == 0 || int64(len(out)) >= total {
			return out, nil
		}
	}
}

func (uc *ModelUsecase) exportModel(ctx context.Context, m *Model) (*SchemaBundleModel, error) {
	fields, err := uc.fields.ListByModel(ctx, m.Code)
	if err != nil {
		return nil, err
	}
	sortFields(fields)
	item := &SchemaBundleModel{
		Code: m.Code, Name: m.Name, Category: m.Category, Icon: m.Icon, Description: m.Description, Status: m.Status,
		Fields: []SchemaBundleField{}, UniqueRules: []SchemaBundleUniqueRule{},
	}
	for _, f := range fields {
		if f.Deprecated {
			continue
		}
		bf := SchemaBundleField{
			Code: f.Code, Name: f.Name, Type: f.Type, Required: f.Required, RefModel: f.RefModel,
			Owner: f.Owner, ListVisible: f.ListVisible, Sort: f.Sort, Description: f.Description, Indexed: f.Indexed, Sensitive: f.Sensitive,
		}
		if isEnumType(f.Type) {
			bf.EnumValues = slices.Clone(f.EnumValues)
			if len(f.EnumLabels) > 0 {
				bf.EnumLabels = cloneLabels(f.EnumLabels)
			}
		}
		if !f.Rule.IsZero() {
			rule := f.Rule
			rule.Default = cloneValue(f.Rule.Default)
			bf.Rule = &rule
		}
		item.Fields = append(item.Fields, bf)
	}
	rules, err := uc.uniqueRules.ListByModel(ctx, m.Code)
	if err != nil {
		return nil, err
	}
	for _, r := range rules {
		item.UniqueRules = append(item.UniqueRules, SchemaBundleUniqueRule{Name: r.Name, FieldCodes: slices.Sorted(slices.Values(r.FieldCodes))})
	}
	view, err := uc.views.Get(ctx, m.Code)
	if err != nil {
		return nil, err
	}
	if view != nil {
		item.View = view.Sections
	}
	return item, nil
}

func cloneLabels(labels map[string]string) map[string]string {
	out := make(map[string]string, len(labels))
	for k, v := range labels {
		out[k] = v
	}
	return out
}

// ImportSchema 导入模型定义。先整体校验（版本、编码格式、引用是否存在于目标环境或包内），再按
// 分组 → 模型 → 字段 → 唯一规则 → 关系类型 → 详情布局的顺序生成变更计划；dryRun 为真只返回计划。
// 执行阶段逐项调用既有用例方法，遇到第一处错误即停止：各用例调用之间没有事务，已写入的部分保留，
// 结果里按 Applied 标出哪些已经生效、Error 给出失败原因；修正后重新导入即可续上（已生效的项会判为不变）。
func (uc *ModelUsecase) ImportSchema(ctx context.Context, actor Actor, bundle *SchemaBundle, dryRun bool) (*SchemaImportResult, error) {
	if bundle == nil {
		return nil, detail(ErrSchemaBundleInvalid, "bundle is empty")
	}
	ctx = WithActor(ctx, actor)
	if err := uc.validateSchemaBundle(ctx, bundle); err != nil {
		return nil, err
	}
	changes, err := uc.planSchemaImport(ctx, actor, bundle)
	if err != nil {
		return nil, err
	}
	res := &SchemaImportResult{Changes: changes}
	for i := range changes {
		switch changes[i].Kind {
		case SchemaChangeCreate:
			res.Created++
		case SchemaChangeUpdate:
			res.Updated++
		case SchemaChangeUnchanged:
			res.Unchanged++
		case SchemaChangeConflict:
			res.Conflicts++
		case SchemaChangeSkipped:
			res.Skipped++
		}
	}
	if dryRun {
		return res, nil
	}
	for i := range res.Changes {
		c := &res.Changes[i]
		if c.apply == nil {
			continue
		}
		if err := c.apply(ctx); err != nil {
			c.Reason = err.Error()
			res.Error = fmt.Sprintf("%s %s: %s", c.TargetType, schemaChangeLabel(c), errorMessage(err))
			return res, nil
		}
		c.Applied = true
	}
	res.Applied = true
	return res, nil
}

func schemaChangeLabel(c *SchemaChange) string {
	if c.ModelCode != "" && c.TargetType != SchemaTargetModel && c.TargetType != SchemaTargetView {
		return c.ModelCode + "." + c.Code
	}
	return c.Code
}

// errorMessage 取业务错误的说明文字（kratos 错误只留 message，不带 code/reason 前缀）。
func errorMessage(err error) string {
	type messager interface{ GetMessage() string }
	var m messager
	if errors.As(err, &m) && m.GetMessage() != "" {
		return m.GetMessage()
	}
	return err.Error()
}

// validateSchemaBundle 整包校验：版本、编码格式与取值范围、重复、引用（分组 / 引用模型 / 关系两端 / 规则字段）
// 存在于目标环境或包内。字段定义自身的自洽性（枚举值、规则与类型匹配、缺省值）复用 validateFieldDefinition。
func (uc *ModelUsecase) validateSchemaBundle(ctx context.Context, b *SchemaBundle) error {
	bad := func(format string, args ...any) error { return detail(ErrSchemaBundleInvalid, format, args...) }
	if b.Version != SchemaBundleVersion {
		return bad("unsupported bundle version %d (want %d)", b.Version, SchemaBundleVersion)
	}
	groupCodes := map[string]bool{}
	for i, g := range b.Groups {
		if !schemaCodePattern.MatchString(g.Code) {
			return bad("groups[%d]: invalid code %q", i, g.Code)
		}
		if groupCodes[g.Code] {
			return bad("groups[%d]: duplicate code %q", i, g.Code)
		}
		if l := len([]rune(strings.TrimSpace(g.Name))); l == 0 || l > 64 {
			return bad("group %s: name must be 1-64 characters", g.Code)
		}
		groupCodes[g.Code] = true
	}
	modelCodes := map[string]bool{}
	for i, m := range b.Models {
		if !schemaCodePattern.MatchString(m.Code) {
			return bad("models[%d]: invalid code %q", i, m.Code)
		}
		if modelCodes[m.Code] {
			return bad("models[%d]: duplicate code %q", i, m.Code)
		}
		modelCodes[m.Code] = true
	}
	modelExists := func(code string) (bool, error) {
		if modelCodes[code] {
			return true, nil
		}
		return uc.modelExists(ctx, code)
	}
	for _, m := range b.Models {
		if l := len([]rune(strings.TrimSpace(m.Name))); l == 0 || l > 64 {
			return bad("model %s: name must be 1-64 characters", m.Code)
		}
		if m.Status != 0 && m.Status != ModelStatusEnabled && m.Status != ModelStatusDisabled {
			return bad("model %s: status must be 1 or 2", m.Code)
		}
		if len([]rune(m.Icon)) > 64 || len([]rune(m.Description)) > 512 {
			return bad("model %s: icon or description too long", m.Code)
		}
		if !schemaCodePattern.MatchString(m.Category) {
			return bad("model %s: invalid category %q", m.Code, m.Category)
		}
		if !groupCodes[m.Category] {
			if _, err := uc.groups.Get(ctx, m.Category); err != nil {
				if errors.Is(err, ErrGroupNotFound) {
					return bad("model %s: group %q is neither in the bundle nor in this environment", m.Code, m.Category)
				}
				return err
			}
		}
		fieldCodes := map[string]bool{}
		for _, f := range m.Fields {
			if !schemaFieldCodePattern.MatchString(f.Code) {
				return bad("model %s: invalid field code %q", m.Code, f.Code)
			}
			if fieldCodes[f.Code] {
				return bad("model %s: duplicate field %q", m.Code, f.Code)
			}
			fieldCodes[f.Code] = true
			if l := len([]rune(strings.TrimSpace(f.Name))); l == 0 || l > 64 {
				return bad("field %s.%s: name must be 1-64 characters", m.Code, f.Code)
			}
			if !slices.Contains(schemaFieldTypes, f.Type) {
				return bad("field %s.%s: unsupported type %q", m.Code, f.Code, f.Type)
			}
			if f.Owner != "" && !slices.Contains(schemaFieldOwners, f.Owner) {
				return bad("field %s.%s: invalid owner %q", m.Code, f.Code, f.Owner)
			}
			if len([]rune(f.Description)) > 256 {
				return bad("field %s.%s: description too long", m.Code, f.Code)
			}
			if len(f.EnumValues) > 100 {
				return bad("field %s.%s: at most 100 enum values", m.Code, f.Code)
			}
			if err := uc.validateBundleField(ctx, m.Code, f, modelExists); err != nil {
				return err
			}
		}
		// fieldKnown 规则字段须在包内，或已存在于目标环境的同名模型下（未废弃）。
		fieldKnown := func(code string) (bool, error) {
			if fieldCodes[code] {
				return true, nil
			}
			exists, err := uc.modelExists(ctx, m.Code)
			if err != nil || !exists {
				return false, err
			}
			fields, err := uc.fields.ListByModel(ctx, m.Code)
			if err != nil {
				return false, err
			}
			return slices.ContainsFunc(fields, func(f *Field) bool { return f.Code == code && !f.Deprecated }), nil
		}
		ruleKeys := map[string]bool{}
		for _, r := range m.UniqueRules {
			if l := len([]rune(strings.TrimSpace(r.Name))); l == 0 || l > 64 {
				return bad("model %s: unique rule name must be 1-64 characters", m.Code)
			}
			codes := slices.Sorted(slices.Values(r.FieldCodes))
			if len(codes) == 0 || len(codes) > MaxUniqueRuleFields || len(slices.Compact(slices.Clone(codes))) != len(codes) {
				return bad("model %s: unique rule %q takes 1-%d distinct fields", m.Code, r.Name, MaxUniqueRuleFields)
			}
			key := strings.Join(codes, "+")
			if ruleKeys[key] {
				return bad("model %s: duplicate unique rule on %s", m.Code, key)
			}
			ruleKeys[key] = true
			for _, code := range codes {
				ok, err := fieldKnown(code)
				if err != nil {
					return err
				}
				if !ok {
					return bad("model %s: unique rule %q references unknown field %q", m.Code, r.Name, code)
				}
			}
		}
		for i, s := range m.View {
			switch s.Type {
			case ViewSectionAttrs:
			case ViewSectionRelation:
				if s.Direction != DirectionOutgoing && s.Direction != DirectionIncoming {
					return bad("model %s: view section %d has invalid direction %q", m.Code, i+1, s.Direction)
				}
			default:
				return bad("model %s: view section %d has unknown type %q", m.Code, i+1, s.Type)
			}
		}
	}
	relCodes := map[string]bool{}
	for i, t := range b.RelationTypes {
		if !schemaCodePattern.MatchString(t.Code) {
			return bad("relation_types[%d]: invalid code %q", i, t.Code)
		}
		if relCodes[t.Code] {
			return bad("relation_types[%d]: duplicate code %q", i, t.Code)
		}
		relCodes[t.Code] = true
		for _, name := range []string{t.Name, t.ForwardName, t.BackwardName} {
			if l := len([]rune(strings.TrimSpace(name))); l == 0 || l > 64 {
				return bad("relation type %s: name / forward_name / backward_name must be 1-64 characters", t.Code)
			}
		}
		if !slices.Contains(schemaCardinalities, t.Cardinality) {
			return bad("relation type %s: invalid cardinality %q", t.Code, t.Cardinality)
		}
		if t.OnDelete != "" && !slices.Contains(schemaOnDeletes, t.OnDelete) {
			return bad("relation type %s: invalid on_delete %q", t.Code, t.OnDelete)
		}
		if len([]rune(t.Description)) > 256 {
			return bad("relation type %s: description too long", t.Code)
		}
		if t.SrcModel == ModelAny && t.DstModel == ModelAny {
			return bad("relation type %s: src_model and dst_model cannot both be *", t.Code)
		}
		for _, end := range []string{t.SrcModel, t.DstModel} {
			if end == ModelAny {
				continue
			}
			ok, err := modelExists(end)
			if err != nil {
				return err
			}
			if !ok {
				return bad("relation type %s: model %q is neither in the bundle nor in this environment", t.Code, end)
			}
		}
	}
	return nil
}

// validateBundleField 字段定义自洽性：ref 的引用模型可以是包内尚未创建的模型，其余交给 validateFieldDefinition。
func (uc *ModelUsecase) validateBundleField(ctx context.Context, modelCode string, f SchemaBundleField, modelExists func(string) (bool, error)) error {
	rule := FieldRule{}
	if f.Rule != nil {
		rule = *f.Rule
	}
	wrap := func(err error) error {
		return detail(ErrSchemaBundleInvalid, "field %s.%s: %s", modelCode, f.Code, errorMessage(err))
	}
	if f.Type == FieldTypeRef {
		if f.RefModel == "" {
			return wrap(detail(ErrFieldInvalid, "ref field requires ref_model"))
		}
		ok, err := modelExists(f.RefModel)
		if err != nil {
			return err
		}
		if !ok {
			return wrap(detail(ErrFieldInvalid, "ref_model %q is neither in the bundle nor in this environment", f.RefModel))
		}
		if len(f.EnumLabels) > 0 {
			return wrap(detail(ErrFieldInvalid, "enum_labels only applies to enum fields"))
		}
		if !rule.IsZero() {
			return wrap(detail(ErrFieldInvalid, "rule and default do not apply to ref fields"))
		}
		return nil
	}
	if err := uc.validateFieldDefinition(ctx, f.Type, f.EnumValues, dropEmptyLabels(f.EnumLabels), "", rule); err != nil {
		return wrap(err)
	}
	return nil
}

func (uc *ModelUsecase) modelExists(ctx context.Context, code string) (bool, error) {
	_, err := uc.models.Get(ctx, code)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, ErrModelNotFound) {
		return false, nil
	}
	return false, err
}

// planSchemaImport 对照目标环境生成变更计划（只读）。
func (uc *ModelUsecase) planSchemaImport(ctx context.Context, actor Actor, b *SchemaBundle) ([]SchemaChange, error) {
	var changes []SchemaChange
	for _, g := range b.Groups {
		c, err := uc.planGroup(ctx, g)
		if err != nil {
			return nil, err
		}
		changes = append(changes, c)
	}
	var fieldChanges, ruleChanges, viewChanges []SchemaChange
	for _, m := range b.Models {
		cur, err := uc.models.Get(ctx, m.Code)
		if err != nil && !errors.Is(err, ErrModelNotFound) {
			return nil, err
		}
		changes = append(changes, uc.planModel(m, cur))
		fc, err := uc.planFields(ctx, m, cur != nil)
		if err != nil {
			return nil, err
		}
		fieldChanges = append(fieldChanges, fc...)
		rc, err := uc.planUniqueRules(ctx, m, cur != nil)
		if err != nil {
			return nil, err
		}
		ruleChanges = append(ruleChanges, rc...)
		vc, err := uc.planView(ctx, actor, m, cur != nil)
		if err != nil {
			return nil, err
		}
		if vc != nil {
			viewChanges = append(viewChanges, *vc)
		}
	}
	changes = append(changes, fieldChanges...)
	changes = append(changes, ruleChanges...)
	for _, t := range b.RelationTypes {
		c, err := uc.planRelationType(ctx, t)
		if err != nil {
			return nil, err
		}
		changes = append(changes, c)
	}
	changes = append(changes, viewChanges...)
	return changes, nil
}

func (uc *ModelUsecase) planGroup(ctx context.Context, g SchemaBundleGroup) (SchemaChange, error) {
	c := SchemaChange{TargetType: SchemaTargetGroup, Code: g.Code}
	_, err := uc.groups.Get(ctx, g.Code)
	switch {
	case err == nil:
		c.Kind = SchemaChangeUnchanged
	case errors.Is(err, ErrGroupNotFound):
		c.Kind = SchemaChangeCreate
		c.apply = func(ctx context.Context) error {
			_, err := createModelGroup(ctx, uc.groups, uc.audits, &ModelGroup{Code: g.Code, Name: strings.TrimSpace(g.Name), Sort: g.Sort})
			return err
		}
	default:
		return c, err
	}
	return c, nil
}

func (uc *ModelUsecase) planModel(m SchemaBundleModel, cur *Model) SchemaChange {
	c := SchemaChange{TargetType: SchemaTargetModel, ModelCode: m.Code, Code: m.Code}
	name := strings.TrimSpace(m.Name)
	if cur == nil {
		c.Kind = SchemaChangeCreate
		c.apply = func(ctx context.Context) error {
			if _, err := uc.CreateModel(ctx, &Model{Code: m.Code, Name: name, Category: m.Category, Icon: m.Icon, Description: m.Description}); err != nil {
				return err
			}
			if m.Status == ModelStatusDisabled {
				status := ModelStatusDisabled
				_, err := uc.UpdateModel(ctx, m.Code, ModelUpdate{Status: &status})
				return err
			}
			return nil
		}
		return c
	}
	upd := ModelUpdate{}
	if name != cur.Name {
		upd.Name = &name
		c.Changed = append(c.Changed, "name")
	}
	if m.Category != cur.Category {
		category := m.Category
		upd.Category = &category
		c.Changed = append(c.Changed, "category")
	}
	if m.Icon != cur.Icon {
		icon := m.Icon
		upd.Icon = &icon
		c.Changed = append(c.Changed, "icon")
	}
	if m.Description != cur.Description {
		description := m.Description
		upd.Description = &description
		c.Changed = append(c.Changed, "description")
	}
	if m.Status != 0 && m.Status != cur.Status {
		status := m.Status
		upd.Status = &status
		c.Changed = append(c.Changed, "status")
	}
	if len(c.Changed) == 0 {
		c.Kind = SchemaChangeUnchanged
		return c
	}
	c.Kind = SchemaChangeUpdate
	c.apply = func(ctx context.Context) error {
		_, err := uc.UpdateModel(ctx, m.Code, upd)
		return err
	}
	return c
}

func (uc *ModelUsecase) planFields(ctx context.Context, m SchemaBundleModel, modelExists bool) ([]SchemaChange, error) {
	byCode := map[string]*Field{}
	if modelExists {
		fields, err := uc.fields.ListByModel(ctx, m.Code)
		if err != nil {
			return nil, err
		}
		for _, f := range fields {
			byCode[f.Code] = f
		}
	}
	out := make([]SchemaChange, 0, len(m.Fields))
	for _, bf := range m.Fields {
		c := SchemaChange{TargetType: SchemaTargetField, ModelCode: m.Code, Code: bf.Code}
		cur, ok := byCode[bf.Code]
		switch {
		case !ok:
			c.Kind = SchemaChangeCreate
			c.apply = func(ctx context.Context) error {
				_, err := uc.CreateField(ctx, bundleFieldToField(m.Code, bf))
				return err
			}
		case cur.Deprecated:
			c.Kind = SchemaChangeSkipped
			c.Reason = "field is deprecated in this environment"
		case cur.Type != bf.Type:
			c.Kind = SchemaChangeConflict
			c.Reason = fmt.Sprintf("type differs: %s here, %s in bundle", cur.Type, bf.Type)
		case bf.Type == FieldTypeRef && cur.RefModel != bf.RefModel:
			c.Kind = SchemaChangeConflict
			c.Reason = fmt.Sprintf("ref_model differs: %s here, %s in bundle", cur.RefModel, bf.RefModel)
		default:
			upd, changed := diffField(cur, bf)
			if len(changed) == 0 {
				c.Kind = SchemaChangeUnchanged
				break
			}
			c.Kind, c.Changed = SchemaChangeUpdate, changed
			id := cur.ID
			c.apply = func(ctx context.Context) error {
				_, err := uc.UpdateField(ctx, m.Code, id, upd)
				return err
			}
		}
		out = append(out, c)
	}
	return out, nil
}

func bundleFieldToField(modelCode string, bf SchemaBundleField) *Field {
	f := &Field{
		ModelCode: modelCode, Code: bf.Code, Name: strings.TrimSpace(bf.Name), Type: bf.Type, Required: bf.Required,
		EnumValues: slices.Clone(bf.EnumValues), EnumLabels: cloneLabels(bf.EnumLabels), RefModel: bf.RefModel,
		Owner: bf.Owner, ListVisible: bf.ListVisible, Sort: bf.Sort, Description: bf.Description, Indexed: bf.Indexed, Sensitive: bf.Sensitive,
	}
	if bf.Rule != nil {
		f.Rule = *bf.Rule
		f.Rule.Default = cloneValue(bf.Rule.Default)
	}
	return f
}

// diffField 现有字段与包内定义的可变属性差异；返回只含变化项的更新与变化的属性名。
func diffField(cur *Field, bf SchemaBundleField) (FieldUpdate, []string) {
	var upd FieldUpdate
	var changed []string
	if name := strings.TrimSpace(bf.Name); name != cur.Name {
		upd.Name = &name
		changed = append(changed, "name")
	}
	if bf.Required != cur.Required {
		required := bf.Required
		upd.Required = &required
		changed = append(changed, "required")
	}
	if isEnumType(cur.Type) {
		values := slices.Clone(bf.EnumValues)
		labels := dropEmptyLabels(cloneLabels(bf.EnumLabels))
		valuesChanged := !slices.Equal(values, cur.EnumValues)
		labelsChanged := !sameJSON(labels, dropEmptyLabels(cur.EnumLabels))
		if valuesChanged || labelsChanged {
			upd.EnumValues, upd.EnumLabels = &values, &labels
			if valuesChanged {
				changed = append(changed, "enum_values")
			}
			if labelsChanged {
				changed = append(changed, "enum_labels")
			}
		}
	}
	rule := FieldRule{}
	if bf.Rule != nil {
		rule = *bf.Rule
	}
	if !sameJSON(rule, cur.Rule) {
		upd.Rule = &rule
		changed = append(changed, "rule")
	}
	owner := bf.Owner
	if owner == "" {
		owner = FieldOwnerManual
	}
	if owner != cur.Owner {
		upd.Owner = &owner
		changed = append(changed, "owner")
	}
	if bf.ListVisible != cur.ListVisible {
		v := bf.ListVisible
		upd.ListVisible = &v
		changed = append(changed, "list_visible")
	}
	if bf.Sort != cur.Sort {
		v := bf.Sort
		upd.Sort = &v
		changed = append(changed, "sort")
	}
	if bf.Description != cur.Description {
		v := bf.Description
		upd.Description = &v
		changed = append(changed, "description")
	}
	if bf.Indexed != cur.Indexed {
		v := bf.Indexed
		upd.Indexed = &v
		changed = append(changed, "indexed")
	}
	if bf.Sensitive != cur.Sensitive {
		v := bf.Sensitive
		upd.Sensitive = &v
		changed = append(changed, "sensitive")
	}
	return upd, changed
}

// sameJSON 按 JSON 形状比较（map 键有序、空与 nil 同义；缺省值等任意形状的值经同一路径归一）。
func sameJSON(a, b any) bool {
	x, errA := json.Marshal(a)
	y, errB := json.Marshal(b)
	return errA == nil && errB == nil && string(x) == string(y)
}

func (uc *ModelUsecase) planUniqueRules(ctx context.Context, m SchemaBundleModel, modelExists bool) ([]SchemaChange, error) {
	byKey := map[string]*UniqueRule{}
	byName := map[string]*UniqueRule{}
	if modelExists {
		rules, err := uc.uniqueRules.ListByModel(ctx, m.Code)
		if err != nil {
			return nil, err
		}
		for _, r := range rules {
			byKey[strings.Join(slices.Sorted(slices.Values(r.FieldCodes)), "+")] = r
			byName[r.Name] = r
		}
	}
	out := make([]SchemaChange, 0, len(m.UniqueRules))
	for _, br := range m.UniqueRules {
		codes := slices.Sorted(slices.Values(br.FieldCodes))
		key := strings.Join(codes, "+")
		name := strings.TrimSpace(br.Name)
		c := SchemaChange{TargetType: SchemaTargetUniqueRule, ModelCode: m.Code, Code: key}
		cur, ok := byKey[key]
		switch {
		case ok && cur.Name == name:
			c.Kind = SchemaChangeUnchanged
		case ok:
			if other, taken := byName[name]; taken && other.ID != cur.ID {
				c.Kind = SchemaChangeConflict
				c.Reason = fmt.Sprintf("name %q is used by another rule on %s", name, strings.Join(other.FieldCodes, "+"))
				break
			}
			c.Kind, c.Changed = SchemaChangeUpdate, []string{"name"}
			id := cur.ID
			c.apply = func(ctx context.Context) error {
				_, err := uc.UpdateUniqueRule(ctx, m.Code, id, UniqueRuleUpdate{Name: &name})
				return err
			}
		default:
			if other, taken := byName[name]; taken {
				c.Kind = SchemaChangeConflict
				c.Reason = fmt.Sprintf("name %q is used by another rule on %s", name, strings.Join(other.FieldCodes, "+"))
				break
			}
			c.Kind = SchemaChangeCreate
			c.apply = func(ctx context.Context) error {
				_, err := uc.CreateUniqueRule(ctx, &UniqueRule{ModelCode: m.Code, Name: name, FieldCodes: codes})
				return err
			}
		}
		out = append(out, c)
	}
	return out, nil
}

func (uc *ModelUsecase) planRelationType(ctx context.Context, t SchemaBundleRelationType) (SchemaChange, error) {
	c := SchemaChange{TargetType: SchemaTargetRelationType, Code: t.Code}
	cur, err := uc.relTypes.Get(ctx, t.Code)
	if err != nil && !errors.Is(err, ErrRelationTypeNotFound) {
		return c, err
	}
	onDelete := t.OnDelete
	if onDelete == "" {
		onDelete = OnDeleteRestrict
	}
	if cur == nil {
		c.Kind = SchemaChangeCreate
		c.apply = func(ctx context.Context) error {
			_, err := uc.CreateRelationType(ctx, &RelationType{
				Code: t.Code, Name: strings.TrimSpace(t.Name), ForwardName: strings.TrimSpace(t.ForwardName), BackwardName: strings.TrimSpace(t.BackwardName),
				SrcModel: t.SrcModel, DstModel: t.DstModel, Cardinality: t.Cardinality, OnDelete: onDelete, Description: t.Description,
			})
			return err
		}
		return c, nil
	}
	if cur.SrcModel != t.SrcModel || cur.DstModel != t.DstModel {
		c.Kind = SchemaChangeConflict
		c.Reason = fmt.Sprintf("endpoints differ: %s → %s here, %s → %s in bundle", cur.SrcModel, cur.DstModel, t.SrcModel, t.DstModel)
		return c, nil
	}
	if cur.Cardinality != t.Cardinality {
		c.Kind = SchemaChangeConflict
		c.Reason = fmt.Sprintf("cardinality differs: %s here, %s in bundle", cur.Cardinality, t.Cardinality)
		return c, nil
	}
	var upd RelationTypeUpdate
	set := func(key string, cur, next string, dst **string) {
		if cur != next {
			v := next
			*dst = &v
			c.Changed = append(c.Changed, key)
		}
	}
	set("name", cur.Name, strings.TrimSpace(t.Name), &upd.Name)
	set("forward_name", cur.ForwardName, strings.TrimSpace(t.ForwardName), &upd.ForwardName)
	set("backward_name", cur.BackwardName, strings.TrimSpace(t.BackwardName), &upd.BackwardName)
	set("on_delete", cur.OnDelete, onDelete, &upd.OnDelete)
	set("description", cur.Description, t.Description, &upd.Description)
	if len(c.Changed) == 0 {
		c.Kind = SchemaChangeUnchanged
		return c, nil
	}
	c.Kind = SchemaChangeUpdate
	c.apply = func(ctx context.Context) error {
		_, err := uc.UpdateRelationType(ctx, t.Code, upd)
		return err
	}
	return c, nil
}

// planView 包里带布局的模型：目标环境没有配置或内容不同时整体替换；包里没有布局的模型不动。
func (uc *ModelUsecase) planView(ctx context.Context, actor Actor, m SchemaBundleModel, modelExists bool) (*SchemaChange, error) {
	if len(m.View) == 0 {
		return nil, nil
	}
	c := &SchemaChange{TargetType: SchemaTargetView, ModelCode: m.Code, Code: m.Code, Kind: SchemaChangeCreate}
	if modelExists {
		cur, err := uc.views.Get(ctx, m.Code)
		if err != nil {
			return nil, err
		}
		if cur != nil {
			if sameJSON(cur.Sections, m.View) {
				c.Kind = SchemaChangeUnchanged
				return c, nil
			}
			c.Kind, c.Changed = SchemaChangeUpdate, []string{"sections"}
		}
	}
	sections := slices.Clone(m.View)
	c.apply = func(ctx context.Context) error {
		_, err := uc.UpdateView(ctx, actor, m.Code, sections)
		return err
	}
	return c, nil
}
