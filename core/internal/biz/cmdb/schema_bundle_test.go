package biz

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

// 模型定义导出 / 导入的内存仓储：实现计划与执行用到的方法，语义对齐生产仓储（编码冲突 / 不存在的错误码）。

type bundleModelRepo struct {
	ModelRepo
	models map[string]*Model
}

func (r *bundleModelRepo) Create(_ context.Context, m *Model) error {
	if _, ok := r.models[m.Code]; ok {
		return ErrModelCodeExists
	}
	cp := *m
	r.models[m.Code] = &cp
	return nil
}

func (r *bundleModelRepo) Get(_ context.Context, code string) (*Model, error) {
	if m, ok := r.models[code]; ok {
		cp := *m
		return &cp, nil
	}
	return nil, ErrModelNotFound
}

func (r *bundleModelRepo) List(_ context.Context, _ ModelFilter, page, pageSize int64) ([]*Model, int64, error) {
	codes := slices.Sorted(func(yield func(string) bool) {
		for code := range r.models {
			if !yield(code) {
				return
			}
		}
	})
	start := min(int((page-1)*pageSize), len(codes))
	end := min(start+int(pageSize), len(codes))
	out := make([]*Model, 0, end-start)
	for _, code := range codes[start:end] {
		cp := *r.models[code]
		out = append(out, &cp)
	}
	return out, int64(len(codes)), nil
}

func (r *bundleModelRepo) Update(_ context.Context, code string, upd ModelUpdate) error {
	m, ok := r.models[code]
	if !ok {
		return ErrModelNotFound
	}
	if upd.Name != nil {
		m.Name = *upd.Name
	}
	if upd.Category != nil {
		m.Category = *upd.Category
	}
	if upd.Icon != nil {
		m.Icon = *upd.Icon
	}
	if upd.Description != nil {
		m.Description = *upd.Description
	}
	if upd.Status != nil {
		m.Status = *upd.Status
	}
	return nil
}

type bundleFieldRepo struct {
	FieldRepo
	items map[string]*Field // id → field
	// failCode 创建这个编码的字段时报错（模拟执行阶段失败）。
	failCode string
	creates  int
}

func (r *bundleFieldRepo) Create(_ context.Context, f *Field) error {
	if f.Code == r.failCode {
		return errors.New("boom")
	}
	for _, cur := range r.items {
		if cur.ModelCode == f.ModelCode && cur.Code == f.Code {
			return ErrFieldCodeExists
		}
	}
	cp := *f
	r.items[f.ID] = &cp
	r.creates++
	return nil
}

func (r *bundleFieldRepo) Get(_ context.Context, modelCode, id string) (*Field, error) {
	f, ok := r.items[id]
	if !ok || f.ModelCode != modelCode {
		return nil, ErrFieldNotFound
	}
	cp := *f
	return &cp, nil
}

func (r *bundleFieldRepo) ListByModel(_ context.Context, modelCode string) ([]*Field, error) {
	var out []*Field
	for _, f := range r.items {
		if f.ModelCode == modelCode {
			cp := *f
			out = append(out, &cp)
		}
	}
	sortFields(out)
	return out, nil
}

func (r *bundleFieldRepo) Update(_ context.Context, modelCode, id string, upd FieldUpdate) error {
	f, ok := r.items[id]
	if !ok || f.ModelCode != modelCode {
		return ErrFieldNotFound
	}
	if upd.Name != nil {
		f.Name = *upd.Name
	}
	if upd.Required != nil {
		f.Required = *upd.Required
	}
	if upd.EnumValues != nil {
		f.EnumValues = *upd.EnumValues
	}
	if upd.EnumLabels != nil {
		f.EnumLabels = *upd.EnumLabels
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
	if upd.Description != nil {
		f.Description = *upd.Description
	}
	if upd.Indexed != nil {
		f.Indexed = *upd.Indexed
	}
	if upd.Sensitive != nil {
		f.Sensitive = *upd.Sensitive
	}
	return nil
}

func (r *bundleFieldRepo) byCode(modelCode, code string) *Field {
	for _, f := range r.items {
		if f.ModelCode == modelCode && f.Code == code {
			return f
		}
	}
	return nil
}

type bundleRelTypeRepo struct {
	RelationTypeRepo
	types map[string]*RelationType
}

func (r *bundleRelTypeRepo) Create(_ context.Context, t *RelationType) error {
	if _, ok := r.types[t.Code]; ok {
		return ErrRelationTypeCodeExists
	}
	cp := *t
	r.types[t.Code] = &cp
	return nil
}

func (r *bundleRelTypeRepo) Get(_ context.Context, code string) (*RelationType, error) {
	if t, ok := r.types[code]; ok {
		cp := *t
		return &cp, nil
	}
	return nil, ErrRelationTypeNotFound
}

func (r *bundleRelTypeRepo) List(_ context.Context, modelCode string) ([]*RelationType, error) {
	var out []*RelationType
	for _, t := range r.types {
		if modelCode == "" || t.AppliesTo(modelCode) {
			cp := *t
			out = append(out, &cp)
		}
	}
	slices.SortFunc(out, func(a, b *RelationType) int { return compareString(a.Code, b.Code) })
	return out, nil
}

func (r *bundleRelTypeRepo) Update(_ context.Context, code string, upd RelationTypeUpdate) error {
	t, ok := r.types[code]
	if !ok {
		return ErrRelationTypeNotFound
	}
	if upd.Name != nil {
		t.Name = *upd.Name
	}
	if upd.ForwardName != nil {
		t.ForwardName = *upd.ForwardName
	}
	if upd.BackwardName != nil {
		t.BackwardName = *upd.BackwardName
	}
	if upd.OnDelete != nil {
		t.OnDelete = *upd.OnDelete
	}
	if upd.Description != nil {
		t.Description = *upd.Description
	}
	return nil
}

type bundleGroupRepo struct {
	GroupRepo
	groups map[string]*ModelGroup
}

func (r *bundleGroupRepo) Get(_ context.Context, code string) (*ModelGroup, error) {
	if g, ok := r.groups[code]; ok {
		cp := *g
		return &cp, nil
	}
	return nil, ErrGroupNotFound
}

func (r *bundleGroupRepo) Create(_ context.Context, g *ModelGroup) error {
	if _, ok := r.groups[g.Code]; ok {
		return ErrGroupCodeExists
	}
	cp := *g
	r.groups[g.Code] = &cp
	return nil
}

type bundleUniqueRuleRepo struct {
	UniqueRuleRepo
	rules map[string]*UniqueRule
}

func (r *bundleUniqueRuleRepo) ListByModel(_ context.Context, modelCode string) ([]*UniqueRule, error) {
	var out []*UniqueRule
	for _, rule := range r.rules {
		if rule.ModelCode == modelCode {
			cp := *rule
			out = append(out, &cp)
		}
	}
	slices.SortFunc(out, func(a, b *UniqueRule) int { return compareString(a.Name, b.Name) })
	return out, nil
}

func (r *bundleUniqueRuleRepo) Get(_ context.Context, modelCode, id string) (*UniqueRule, error) {
	rule, ok := r.rules[id]
	if !ok || rule.ModelCode != modelCode {
		return nil, ErrUniqueRuleNotFound
	}
	cp := *rule
	return &cp, nil
}

func (r *bundleUniqueRuleRepo) Create(_ context.Context, rule *UniqueRule, _ int) error {
	for _, cur := range r.rules {
		if cur.ModelCode == rule.ModelCode && (cur.Name == rule.Name || slices.Equal(cur.FieldCodes, rule.FieldCodes)) {
			return ErrUniqueRuleExists
		}
	}
	cp := *rule
	r.rules[rule.ID] = &cp
	return nil
}

func (r *bundleUniqueRuleRepo) Update(_ context.Context, rule *UniqueRule, rename, rekey bool) error {
	cur, ok := r.rules[rule.ID]
	if !ok {
		return ErrUniqueRuleNotFound
	}
	if rename {
		cur.Name = rule.Name
	}
	if rekey {
		cur.FieldCodes = rule.FieldCodes
	}
	return nil
}

func (r *bundleUniqueRuleRepo) ListByField(_ context.Context, modelCode, fieldCode string) ([]*UniqueRule, error) {
	var out []*UniqueRule
	for _, rule := range r.rules {
		if rule.ModelCode == modelCode && slices.Contains(rule.FieldCodes, fieldCode) {
			out = append(out, rule)
		}
	}
	return out, nil
}

type bundleViewRepo struct {
	ViewRepo
	views map[string]*ModelView
}

func (r *bundleViewRepo) Get(_ context.Context, modelCode string) (*ModelView, error) {
	if v, ok := r.views[modelCode]; ok {
		cp := *v
		return &cp, nil
	}
	return nil, nil
}

func (r *bundleViewRepo) Upsert(_ context.Context, view *ModelView) error {
	cp := *view
	r.views[view.ModelCode] = &cp
	return nil
}

type noopIndexer struct{}

func (noopIndexer) EnsureAttrIndex(context.Context, string, string) error { return nil }
func (noopIndexer) DropAttrIndex(context.Context, string, string) error   { return nil }

// bundleFixture 一套空的内存仓储 + 用例。
type bundleFixture struct {
	models *bundleModelRepo
	fields *bundleFieldRepo
	types  *bundleRelTypeRepo
	groups *bundleGroupRepo
	rules  *bundleUniqueRuleRepo
	views  *bundleViewRepo
	uc     *ModelUsecase
}

func newBundleFixture() *bundleFixture {
	f := &bundleFixture{
		models: &bundleModelRepo{models: map[string]*Model{}},
		fields: &bundleFieldRepo{items: map[string]*Field{}},
		types:  &bundleRelTypeRepo{types: map[string]*RelationType{}},
		groups: &bundleGroupRepo{groups: map[string]*ModelGroup{}},
		rules:  &bundleUniqueRuleRepo{rules: map[string]*UniqueRule{}},
		views:  &bundleViewRepo{views: map[string]*ModelView{}},
	}
	f.uc = NewModelUsecase(ModelDeps{
		Models: f.models, Fields: f.fields, RelTypes: f.types, Views: f.views, Indexer: noopIndexer{}, Groups: f.groups, UniqueRules: f.rules,
	})
	return f
}

// seed 预置：分组 compute；模型 host（ip 必填 + 索引、roles 多选枚举带展示值与缺省值、app 引用 app、old 已废弃）、
// app（name）；唯一规则 host.ip；关系类型 host_runs_app；host 配置过布局。
func (f *bundleFixture) seed() {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	f.groups.groups["compute"] = &ModelGroup{Code: "compute", Name: "计算", Sort: 100, Builtin: true}
	f.models.models["host"] = &Model{Code: "host", Name: "主机", Category: "compute", Icon: "server", Description: "物理机", Status: ModelStatusEnabled, Builtin: true}
	f.models.models["app"] = &Model{Code: "app", Name: "应用", Category: "compute", Status: ModelStatusDisabled}
	f.fields.items["f-ip"] = &Field{ID: "f-ip", ModelCode: "host", Code: "ip", Name: "IP", Type: FieldTypeIP, Required: true, Owner: FieldOwnerBoth, ListVisible: true, Sort: 1, Indexed: true, Unique: true}
	f.fields.items["f-roles"] = &Field{ID: "f-roles", ModelCode: "host", Code: "roles", Name: "角色", Type: FieldTypeMultiEnum, EnumValues: []string{"web", "db"}, EnumLabels: map[string]string{"web": "Web"}, Rule: FieldRule{Default: []any{"web"}}, Owner: FieldOwnerManual, Sort: 2}
	f.fields.items["f-app"] = &Field{ID: "f-app", ModelCode: "host", Code: "app", Name: "应用", Type: FieldTypeRef, RefModel: "app", Owner: FieldOwnerManual, Sort: 3}
	f.fields.items["f-old"] = &Field{ID: "f-old", ModelCode: "host", Code: "old", Name: "旧", Type: FieldTypeString, Owner: FieldOwnerManual, Deprecated: true, Sort: 9}
	f.fields.items["f-name"] = &Field{ID: "f-name", ModelCode: "app", Code: "name", Name: "名称", Type: FieldTypeString, Required: true, Owner: FieldOwnerManual, Rule: FieldRule{MaxLen: ptr(int32(32))}}
	f.rules.rules["r-ip"] = &UniqueRule{ID: "r-ip", ModelCode: "host", Name: "IP 唯一", FieldCodes: []string{"ip"}}
	f.types.types["host_runs_app"] = &RelationType{Code: "host_runs_app", Name: "运行", ForwardName: "运行", BackwardName: "运行于", SrcModel: "host", DstModel: "app", Cardinality: CardinalityOneToMany, OnDelete: OnDeleteRestrict}
	f.views.views["host"] = &ModelView{ModelCode: "host", Sections: []ViewSection{
		{Type: ViewSectionAttrs, Title: "基本", Fields: []string{"ip", "roles"}},
		{Type: ViewSectionRelation, RelationType: "host_runs_app", Direction: DirectionOutgoing, Collapsed: true},
	}, UpdateUser: "u", UpdateTime: now}
}

// 导出：内容完整、确定有序、不含已废弃字段；JSON 往返后导入到空环境再导出，两份一致。
func TestExportSchema_RoundTrip(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	src := newBundleFixture()
	src.seed()
	bundle, err := src.uc.ExportSchema(ctx, nil)
	if err != nil {
		t.Fatalf("ExportSchema() error = %v", err)
	}
	if bundle.Version != SchemaBundleVersion || bundle.ExportedAt == "" {
		t.Fatalf("header: %+v", bundle)
	}
	if len(bundle.Groups) != 1 || bundle.Groups[0].Code != "compute" || bundle.Groups[0].Sort != 100 {
		t.Fatalf("groups = %+v", bundle.Groups)
	}
	if len(bundle.Models) != 2 || bundle.Models[0].Code != "app" || bundle.Models[1].Code != "host" {
		t.Fatalf("models must be sorted by code: %+v", bundle.Models)
	}
	host := bundle.Models[1]
	if host.Status != ModelStatusEnabled || host.Icon != "server" || len(host.Fields) != 3 {
		t.Fatalf("host = %+v", host)
	}
	for _, f := range host.Fields {
		if f.Code == "old" {
			t.Fatal("deprecated fields must not be exported")
		}
	}
	roles := host.Fields[1]
	if roles.Type != FieldTypeMultiEnum || !slices.Equal(roles.EnumValues, []string{"web", "db"}) || roles.EnumLabels["web"] != "Web" || roles.Rule == nil || roles.Rule.Default == nil {
		t.Fatalf("multi_enum field must keep options, labels and default: %+v", roles)
	}
	if host.Fields[0].Rule != nil {
		t.Fatal("empty rule must be omitted")
	}
	if len(host.UniqueRules) != 1 || host.UniqueRules[0].Name != "IP 唯一" || !slices.Equal(host.UniqueRules[0].FieldCodes, []string{"ip"}) {
		t.Fatalf("unique rules = %+v", host.UniqueRules)
	}
	if len(host.View) != 2 || len(bundle.Models[0].View) != 0 {
		t.Fatalf("view: host=%d app=%d", len(host.View), len(bundle.Models[0].View))
	}
	if len(bundle.RelationTypes) != 1 || bundle.RelationTypes[0].Code != "host_runs_app" {
		t.Fatalf("relation types = %+v", bundle.RelationTypes)
	}

	// 指定编码：只导出 app，关系类型因 host 不在范围内而不导出；不存在的编码报错。
	only, err := src.uc.ExportSchema(ctx, []string{"app"})
	if err != nil || len(only.Models) != 1 || len(only.RelationTypes) != 0 {
		t.Fatalf("ExportSchema(app) = %+v, %v", only, err)
	}
	if _, err := src.uc.ExportSchema(ctx, []string{"nope"}); !errors.Is(err, ErrModelNotFound) {
		t.Fatalf("unknown code: %v", err)
	}

	// JSON 往返（服务层经 Struct 转换走的就是这条路）。
	raw, err := json.Marshal(bundle)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{`"id"`, `"create_time"`, `"builtin"`, `"ci_count"`, `"deprecated"`} {
		if strings.Contains(string(raw), key) {
			t.Fatalf("bundle must not carry %s: %s", key, raw)
		}
	}
	var decoded SchemaBundle
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}

	dst := newBundleFixture()
	res, err := dst.uc.ImportSchema(ctx, Actor{UserID: "u"}, &decoded, false)
	if err != nil {
		t.Fatalf("ImportSchema() error = %v", err)
	}
	if !res.Applied || res.Error != "" || int(res.Created) != len(res.Changes) {
		t.Fatalf("import into empty env must create everything: %+v", res)
	}
	// 停用状态随包走；缺省值、展示值、索引标记落库。
	if dst.models.models["app"].Status != ModelStatusDisabled {
		t.Fatal("disabled status must be imported")
	}
	if got := dst.fields.byCode("host", "roles"); got == nil || got.EnumLabels["web"] != "Web" || got.Rule.Default == nil {
		t.Fatalf("roles field not imported faithfully: %+v", got)
	}
	if got := dst.fields.byCode("host", "ip"); got == nil || !got.Indexed || !got.Required {
		t.Fatalf("ip field not imported faithfully: %+v", got)
	}
	if dst.views.views["host"] == nil || len(dst.views.views["host"].Sections) != 2 {
		t.Fatal("view must be imported")
	}
	again, err := dst.uc.ExportSchema(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	bundle.ExportedAt, again.ExportedAt = "", ""
	if !sameJSON(bundle, again) {
		a, _ := json.Marshal(bundle)
		b, _ := json.Marshal(again)
		t.Fatalf("round trip differs:\n%s\n%s", a, b)
	}
	// 再导入一次：全部不变。
	res, err = dst.uc.ImportSchema(ctx, Actor{UserID: "u"}, again, true)
	if err != nil {
		t.Fatal(err)
	}
	if int(res.Unchanged) != len(res.Changes) {
		t.Fatalf("re-import must be a no-op: %+v", res)
	}
}

// 试运行：按编码对照给出 create / update / unchanged / conflict / skipped，并且不写任何东西。
func TestImportSchema_DryRunKinds(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newBundleFixture()
	f.seed()
	fieldsBefore := len(f.fields.items)
	bundle := &SchemaBundle{
		Version: SchemaBundleVersion,
		Groups:  []SchemaBundleGroup{{Code: "compute", Name: "改名也不动", Sort: 1}, {Code: "network", Name: "网络", Sort: 200}},
		Models: []SchemaBundleModel{
			{
				Code: "host", Name: "主机", Category: "compute", Icon: "server", Description: "改了说明", Status: ModelStatusEnabled,
				Fields: []SchemaBundleField{
					{Code: "ip", Name: "IP", Type: FieldTypeIP, Required: true, Owner: FieldOwnerBoth, ListVisible: true, Sort: 1, Indexed: true},
					{Code: "roles", Name: "角色", Type: FieldTypeMultiEnum, EnumValues: []string{"web", "db", "cache"}, EnumLabels: map[string]string{"web": "Web"}, Rule: &FieldRule{Default: []any{"web"}}, Owner: FieldOwnerManual, Sort: 2},
					{Code: "app", Name: "应用", Type: FieldTypeString, Owner: FieldOwnerManual, Sort: 3},
					{Code: "old", Name: "旧", Type: FieldTypeString, Owner: FieldOwnerManual, Sort: 9},
					{Code: "rack", Name: "机柜", Type: FieldTypeString, Owner: FieldOwnerManual, Sort: 4},
				},
				UniqueRules: []SchemaBundleUniqueRule{{Name: "管理 IP", FieldCodes: []string{"ip"}}, {Name: "机柜位", FieldCodes: []string{"rack", "ip"}}},
				View:        []ViewSection{{Type: ViewSectionAttrs, Title: "基本", Fields: []string{"ip", "roles", "rack"}}},
			},
			{Code: "switch", Name: "交换机", Category: "network", Fields: []SchemaBundleField{{Code: "ip", Name: "IP", Type: FieldTypeIP}}},
		},
		RelationTypes: []SchemaBundleRelationType{
			{Code: "host_runs_app", Name: "运行", ForwardName: "运行的应用", BackwardName: "运行于", SrcModel: "host", DstModel: "app", Cardinality: CardinalityOneToMany, OnDelete: OnDeleteRestrict},
			{Code: "host_uplink", Name: "上联", ForwardName: "上联", BackwardName: "下联", SrcModel: "host", DstModel: "switch", Cardinality: CardinalityManyToMany},
		},
	}
	res, err := f.uc.ImportSchema(ctx, Actor{UserID: "u"}, bundle, true)
	if err != nil {
		t.Fatalf("ImportSchema(dry) error = %v", err)
	}
	if res.Applied || res.Error != "" {
		t.Fatalf("dry run must not apply: %+v", res)
	}
	want := map[string]string{
		"group:compute":               SchemaChangeUnchanged,
		"group:network":               SchemaChangeCreate,
		"model:host":                  SchemaChangeUpdate + ":description",
		"model:switch":                SchemaChangeCreate,
		"field:host.ip":               SchemaChangeUnchanged,
		"field:host.roles":            SchemaChangeUpdate + ":enum_values",
		"field:host.app":              SchemaChangeConflict,
		"field:host.old":              SchemaChangeSkipped,
		"field:host.rack":             SchemaChangeCreate,
		"field:switch.ip":             SchemaChangeCreate,
		"unique_rule:host.ip":         SchemaChangeUpdate + ":name",
		"unique_rule:host.ip+rack":    SchemaChangeCreate,
		"relation_type:host_runs_app": SchemaChangeUpdate + ":forward_name",
		"relation_type:host_uplink":   SchemaChangeCreate,
		"view:host":                   SchemaChangeUpdate + ":sections",
	}
	got := map[string]string{}
	var order []string
	for _, c := range res.Changes {
		key := c.TargetType + ":" + c.Code
		if c.ModelCode != "" && c.TargetType != SchemaTargetModel && c.TargetType != SchemaTargetView {
			key = c.TargetType + ":" + c.ModelCode + "." + c.Code
		}
		kind := c.Kind
		if len(c.Changed) > 0 {
			kind += ":" + strings.Join(c.Changed, ",")
		}
		got[key] = kind
		order = append(order, c.TargetType)
		if c.Applied {
			t.Fatalf("dry run must not mark applied: %+v", c)
		}
		if (c.Kind == SchemaChangeConflict || c.Kind == SchemaChangeSkipped) && c.Reason == "" {
			t.Fatalf("conflict / skipped must carry a reason: %+v", c)
		}
	}
	for key, kind := range want {
		if got[key] != kind {
			t.Errorf("%s: kind = %q, want %q", key, got[key], kind)
		}
	}
	if len(got) != len(want) {
		t.Errorf("changes = %v", got)
	}
	if res.Created != 6 || res.Updated != 5 || res.Unchanged != 2 || res.Conflicts != 1 || res.Skipped != 1 {
		t.Errorf("counts = %+v", res)
	}
	// 执行顺序：分组 → 模型 → 字段 → 唯一规则 → 关系类型 → 布局。
	rank := map[string]int{SchemaTargetGroup: 0, SchemaTargetModel: 1, SchemaTargetField: 2, SchemaTargetUniqueRule: 3, SchemaTargetRelationType: 4, SchemaTargetView: 5}
	for i := 1; i < len(order); i++ {
		if rank[order[i]] < rank[order[i-1]] {
			t.Fatalf("order broken at %d: %v", i, order)
		}
	}
	// 没有写入。
	if len(f.fields.items) != fieldsBefore || len(f.models.models) != 2 || len(f.groups.groups) != 1 || len(f.types.types) != 1 || len(f.rules.rules) != 1 {
		t.Fatal("dry run must not write")
	}
	if f.models.models["host"].Description != "物理机" {
		t.Fatal("dry run must not update")
	}
}

// 校验：版本、编码格式、引用（分组 / ref_model / 关系两端 / 规则字段）不在包内也不在环境里，都整包拒绝。
func TestImportSchema_Validation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newBundleFixture()
	f.seed()
	base := func() *SchemaBundle {
		return &SchemaBundle{Version: SchemaBundleVersion, Models: []SchemaBundleModel{{Code: "vm", Name: "虚拟机", Category: "compute", Fields: []SchemaBundleField{{Code: "ip", Name: "IP", Type: FieldTypeIP}}}}}
	}
	cases := map[string]func(b *SchemaBundle){
		"version":            func(b *SchemaBundle) { b.Version = 2 },
		"model code":         func(b *SchemaBundle) { b.Models[0].Code = "Vm" },
		"model name":         func(b *SchemaBundle) { b.Models[0].Name = "" },
		"status":             func(b *SchemaBundle) { b.Models[0].Status = 3 },
		"unknown group":      func(b *SchemaBundle) { b.Models[0].Category = "nope" },
		"field code":         func(b *SchemaBundle) { b.Models[0].Fields[0].Code = "1ip" },
		"field type":         func(b *SchemaBundle) { b.Models[0].Fields[0].Type = "text" },
		"enum without value": func(b *SchemaBundle) { b.Models[0].Fields[0].Type = FieldTypeMultiEnum },
		"bad default":        func(b *SchemaBundle) { b.Models[0].Fields[0].Rule = &FieldRule{Default: "300.1.1.1"} },
		"unknown ref model": func(b *SchemaBundle) {
			b.Models[0].Fields[0] = SchemaBundleField{Code: "peer", Name: "对端", Type: FieldTypeRef, RefModel: "nope"}
		},
		"duplicate field": func(b *SchemaBundle) { b.Models[0].Fields = append(b.Models[0].Fields, b.Models[0].Fields[0]) },
		"rule unknown field": func(b *SchemaBundle) {
			b.Models[0].UniqueRules = []SchemaBundleUniqueRule{{Name: "x", FieldCodes: []string{"nope"}}}
		},
		"rule too many fields": func(b *SchemaBundle) {
			b.Models[0].UniqueRules = []SchemaBundleUniqueRule{{Name: "x", FieldCodes: []string{"a", "b", "c", "d", "e", "f"}}}
		},
		"relation unknown end": func(b *SchemaBundle) {
			b.RelationTypes = []SchemaBundleRelationType{{Code: "vm_on", Name: "x", ForwardName: "x", BackwardName: "x", SrcModel: "vm", DstModel: "nope", Cardinality: CardinalityOneToMany}}
		},
		"relation both any": func(b *SchemaBundle) {
			b.RelationTypes = []SchemaBundleRelationType{{Code: "any", Name: "x", ForwardName: "x", BackwardName: "x", SrcModel: ModelAny, DstModel: ModelAny, Cardinality: CardinalityOneToMany}}
		},
		"relation cardinality": func(b *SchemaBundle) {
			b.RelationTypes = []SchemaBundleRelationType{{Code: "vm_on", Name: "x", ForwardName: "x", BackwardName: "x", SrcModel: "vm", DstModel: "host", Cardinality: "n_to_n"}}
		},
		"view section type": func(b *SchemaBundle) { b.Models[0].View = []ViewSection{{Type: "tabs"}} },
	}
	for name, mutate := range cases {
		b := base()
		mutate(b)
		_, err := f.uc.ImportSchema(ctx, Actor{UserID: "u"}, b, true)
		if !errors.Is(err, ErrSchemaBundleInvalid) {
			t.Errorf("%s: error = %v, want ErrSchemaBundleInvalid", name, err)
		}
	}
	// 合法：引用包内其它模型、关系两端一端在环境里一端在包里。
	b := base()
	b.Models = append(b.Models, SchemaBundleModel{Code: "vm_pool", Name: "资源池", Category: "compute", Fields: []SchemaBundleField{{Code: "vm", Name: "虚拟机", Type: FieldTypeRef, RefModel: "vm"}}})
	b.RelationTypes = []SchemaBundleRelationType{{Code: "host_hosts_vm", Name: "承载", ForwardName: "承载", BackwardName: "宿主", SrcModel: "host", DstModel: "vm", Cardinality: CardinalityOneToMany}}
	res, err := f.uc.ImportSchema(ctx, Actor{UserID: "u"}, b, true)
	if err != nil || res.Created != 5 {
		t.Fatalf("valid bundle: res=%+v err=%v", res, err)
	}
	if _, err := f.uc.ImportSchema(ctx, Actor{UserID: "u"}, nil, true); !errors.Is(err, ErrSchemaBundleInvalid) {
		t.Fatalf("nil bundle: %v", err)
	}
}

// 执行：遇到第一处错误即停，之前的变更保留并标为已生效，之后的不执行；结果带错误而不是返回 error。
func TestImportSchema_ApplyStopsAtFirstError(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newBundleFixture()
	f.seed()
	f.fields.failCode = "rack"
	bundle := &SchemaBundle{
		Version: SchemaBundleVersion,
		Groups:  []SchemaBundleGroup{{Code: "network", Name: "网络"}},
		Models: []SchemaBundleModel{
			{
				Code: "host", Name: "主机", Category: "compute", Icon: "server", Description: "物理机", Status: ModelStatusEnabled,
				Fields: []SchemaBundleField{
					{Code: "ip", Name: "管理 IP", Type: FieldTypeIP, Required: true, Owner: FieldOwnerBoth, ListVisible: true, Sort: 1, Indexed: true},
					{Code: "rack", Name: "机柜", Type: FieldTypeString, Owner: FieldOwnerManual},
					{Code: "sn", Name: "序列号", Type: FieldTypeString, Owner: FieldOwnerManual},
				},
			},
			{Code: "switch", Name: "交换机", Category: "network", Fields: []SchemaBundleField{{Code: "ip", Name: "IP", Type: FieldTypeIP}}},
		},
	}
	res, err := f.uc.ImportSchema(ctx, Actor{UserID: "u"}, bundle, false)
	if err != nil {
		t.Fatalf("ImportSchema() error = %v", err)
	}
	if res.Applied || res.Error == "" || !strings.Contains(res.Error, "rack") {
		t.Fatalf("result = %+v", res)
	}
	applied := map[string]bool{}
	for _, c := range res.Changes {
		applied[c.TargetType+":"+c.ModelCode+":"+c.Code] = c.Applied
		if c.Code == "rack" && c.Reason == "" {
			t.Fatal("failed change must carry the error as reason")
		}
	}
	if !applied["group::network"] || !applied["model:switch:switch"] || !applied["field:host:ip"] {
		t.Fatalf("changes before the failure must be applied: %v", applied)
	}
	if applied["field:host:rack"] || applied["field:host:sn"] || applied["field:switch:ip"] {
		t.Fatalf("changes from the failure on must not be applied: %v", applied)
	}
	if f.groups.groups["network"] == nil || f.models.models["switch"] == nil || f.fields.byCode("host", "ip").Name != "管理 IP" {
		t.Fatal("applied changes must persist")
	}
	if f.fields.byCode("host", "sn") != nil || f.fields.byCode("switch", "ip") != nil {
		t.Fatal("nothing after the failure may be written")
	}
	// 修正后重跑：已生效的判为不变，剩下的继续。
	f.fields.failCode = ""
	res, err = f.uc.ImportSchema(ctx, Actor{UserID: "u"}, bundle, false)
	if err != nil || !res.Applied || res.Error != "" {
		t.Fatalf("retry: res=%+v err=%v", res, err)
	}
	if res.Unchanged != 4 || res.Created != 3 {
		t.Fatalf("retry counts: %+v", res)
	}
	// 从不删除：环境里包外的字段、规则、关系类型、模型都还在。
	if f.fields.byCode("host", "roles") == nil || f.fields.byCode("host", "old") == nil || len(f.rules.rules) != 1 || len(f.types.types) != 1 || f.models.models["app"] == nil {
		t.Fatal("import must never delete")
	}
}
