package biz

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

// 字段定义校验：多选枚举与缺省值。
func TestValidateFieldDefinition_MultiEnumAndDefault(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	uc := NewModelUsecase(ModelDeps{Models: &memModelRepo{models: map[string]*Model{"app": {Code: "app", Status: ModelStatusEnabled}}}})
	message := func(err error) string { return kerrors.FromError(err).Message }

	ok := []struct {
		name   string
		typ    string
		values []string
		labels map[string]string
		rule   FieldRule
	}{
		{"multi_enum", FieldTypeMultiEnum, []string{"a", "b"}, map[string]string{"a": "A"}, FieldRule{}},
		{"multi_enum default", FieldTypeMultiEnum, []string{"a", "b"}, nil, FieldRule{Default: []any{"a", "b"}}},
		{"enum default", FieldTypeEnum, []string{"a", "b"}, nil, FieldRule{Default: "b"}},
		{"string default", FieldTypeString, nil, nil, FieldRule{Pattern: ptr("^[a-z]+$"), MaxLen: ptr(int32(5)), Default: "abc"}},
		{"int default", FieldTypeInt, nil, nil, FieldRule{Min: ptr(1.0), Max: ptr(10.0), Default: float64(3)}},
		{"float default", FieldTypeFloat, nil, nil, FieldRule{Default: 1.5}},
		{"bool default false", FieldTypeBool, nil, nil, FieldRule{Default: false}},
		{"ip default", FieldTypeIP, nil, nil, FieldRule{Default: "10.0.0.1"}},
		{"datetime default", FieldTypeDatetime, nil, nil, FieldRule{Default: "2026-01-01T00:00:00Z"}},
	}
	for _, c := range ok {
		if err := uc.validateFieldDefinition(ctx, c.typ, c.values, c.labels, "", c.rule); err != nil {
			t.Errorf("%s: unexpected error %v", c.name, err)
		}
	}

	bad := []struct {
		name   string
		typ    string
		values []string
		labels map[string]string
		rule   FieldRule
		want   string
	}{
		{"multi_enum without values", FieldTypeMultiEnum, nil, nil, FieldRule{}, "requires enum_values"},
		{"multi_enum duplicate values", FieldTypeMultiEnum, []string{"a", "a"}, nil, FieldRule{}, "duplicate"},
		{"multi_enum label key", FieldTypeMultiEnum, []string{"a"}, map[string]string{"z": "Z"}, FieldRule{}, "not in enum_values"},
		{"multi_enum default not a list", FieldTypeMultiEnum, []string{"a"}, nil, FieldRule{Default: "a"}, "invalid default"},
		{"multi_enum default unknown option", FieldTypeMultiEnum, []string{"a"}, nil, FieldRule{Default: []any{"a", "zzz"}}, "invalid default"},
		{"multi_enum default empty list", FieldTypeMultiEnum, []string{"a"}, nil, FieldRule{Default: []any{}}, "must not be empty"},
		{"enum default unknown option", FieldTypeEnum, []string{"a"}, nil, FieldRule{Default: "zzz"}, "invalid default"},
		{"string default empty", FieldTypeString, nil, nil, FieldRule{Default: ""}, "must not be empty"},
		{"string default pattern", FieldTypeString, nil, nil, FieldRule{Pattern: ptr("^[a-z]+$"), Default: "ABC"}, "invalid default"},
		{"string default wrong type", FieldTypeString, nil, nil, FieldRule{Default: float64(1)}, "invalid default"},
		{"int default fraction", FieldTypeInt, nil, nil, FieldRule{Default: 1.5}, "invalid default"},
		{"int default out of range", FieldTypeInt, nil, nil, FieldRule{Min: ptr(1.0), Max: ptr(10.0), Default: float64(11)}, "invalid default"},
		{"bool default string", FieldTypeBool, nil, nil, FieldRule{Default: "true"}, "invalid default"},
		{"ip default invalid", FieldTypeIP, nil, nil, FieldRule{Default: "300.1.1.1"}, "invalid default"},
		{"json default unsupported", FieldTypeJSON, nil, nil, FieldRule{Default: map[string]any{"a": 1}}, "not supported"},
		{"ref default unsupported", FieldTypeRef, nil, nil, FieldRule{Default: "x"}, "not supported"},
	}
	for _, c := range bad {
		refModel := ""
		if c.typ == FieldTypeRef {
			refModel = "app"
		}
		err := uc.validateFieldDefinition(ctx, c.typ, c.values, c.labels, refModel, c.rule)
		if !errors.Is(err, ErrFieldInvalid) {
			t.Errorf("%s: error = %v, want ErrFieldInvalid", c.name, err)
			continue
		}
		if !strings.Contains(message(err), c.want) {
			t.Errorf("%s: message %q does not mention %q", c.name, message(err), c.want)
		}
	}
	// 多选枚举不可用于唯一规则（非标量）。
	if uniqueRuleFieldTypes[FieldTypeMultiEnum] {
		t.Fatal("multi_enum must not be allowed in unique rules")
	}
}

// CreateField / UpdateField：多选枚举与单选枚举同样保留枚举值与展示值；缺省值随 rule 整组替换。
func TestCreateField_MultiEnumKeepsOptions(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	fields := &recordingFieldRepo{}
	uc := NewModelUsecase(ModelDeps{
		Models: &memModelRepo{models: map[string]*Model{"app": {Code: "app", Status: ModelStatusEnabled}}},
		Fields: fields,
	})
	created, err := uc.CreateField(ctx, &Field{
		ModelCode: "app", Code: "tags", Name: "标签", Type: FieldTypeMultiEnum,
		EnumValues: []string{"a", "b"}, EnumLabels: map[string]string{"a": "A", "b": ""}, Rule: FieldRule{Default: []any{"a"}},
	})
	if err != nil {
		t.Fatalf("CreateField() error = %v", err)
	}
	if !slices.Equal(created.EnumValues, []string{"a", "b"}) || created.EnumLabels["a"] != "A" || len(created.EnumLabels) != 1 {
		t.Fatalf("enum options must be kept for multi_enum: %+v", created)
	}
	if d, ok := created.Rule.Default.([]any); !ok || len(d) != 1 || d[0] != "a" {
		t.Fatalf("default must be kept: %#v", created.Rule.Default)
	}
	// 更新：枚举组收窄后缺省值不再属于枚举值 → 拒绝。
	_, err = uc.UpdateField(ctx, "app", created.ID, FieldUpdate{EnumValues: &[]string{"b"}})
	if !errors.Is(err, ErrFieldInvalid) {
		t.Fatalf("narrowing options below the default must be rejected, got %v", err)
	}
	// 清掉缺省值（rule 整组替换为空）后再收窄可以。
	_, err = uc.UpdateField(ctx, "app", created.ID, FieldUpdate{EnumValues: &[]string{"b"}, Rule: &FieldRule{}})
	if err != nil {
		t.Fatalf("UpdateField() error = %v", err)
	}
	if got := fields.items[created.ID]; got.Rule.Default != nil || !slices.Equal(got.EnumValues, []string{"b"}) {
		t.Fatalf("update not applied: %+v", got)
	}
}

// recordingFieldRepo 内存字段仓储（CreateField / UpdateField 的最小实现）。
type recordingFieldRepo struct {
	FieldRepo
	items map[string]*Field
}

func (r *recordingFieldRepo) Create(_ context.Context, f *Field) error {
	if r.items == nil {
		r.items = map[string]*Field{}
	}
	cp := *f
	r.items[f.ID] = &cp
	return nil
}

func (r *recordingFieldRepo) Get(_ context.Context, _, id string) (*Field, error) {
	f, ok := r.items[id]
	if !ok {
		return nil, ErrFieldNotFound
	}
	cp := *f
	return &cp, nil
}

func (r *recordingFieldRepo) Update(_ context.Context, _, id string, upd FieldUpdate) error {
	f, ok := r.items[id]
	if !ok {
		return ErrFieldNotFound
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
	return nil
}

// 取值校验：多选枚举的取值是枚举值列表，去重；空列表视为未填（必填时拒绝）；非列表 / 未知项拒绝。
func TestValidateAttrs_MultiEnum(t *testing.T) {
	t.Parallel()
	fields := []*Field{
		{Code: "roles", Type: FieldTypeMultiEnum, EnumValues: []string{"web", "db", "cache"}},
		{Code: "must", Type: FieldTypeMultiEnum, EnumValues: []string{"x"}, Required: true},
	}
	out, err := ValidateAttrs(fields, map[string]any{"roles": []any{"db", "web", "db"}, "must": []any{"x"}}, false)
	if err != nil {
		t.Fatalf("ValidateAttrs() error = %v", err)
	}
	if got, ok := out["roles"].([]any); !ok || len(got) != 2 || got[0] != "db" || got[1] != "web" {
		t.Fatalf("multi_enum must be a de-duplicated list of codes, got %#v", out["roles"])
	}
	// 非必填的空列表 = 未填：不落值。
	out, err = ValidateAttrs(fields, map[string]any{"roles": []any{}}, true)
	if err != nil {
		t.Fatalf("empty list on optional field: %v", err)
	}
	if _, ok := out["roles"]; ok {
		t.Fatal("empty list must be dropped")
	}
	bad := map[string]map[string]any{
		"required empty list": {"must": []any{}},
		"required missing":    {"roles": []any{"web"}},
		"not a list":          {"must": "x"},
		"unknown option":      {"must": []any{"x", "zzz"}},
		"non-string item":     {"must": []any{"x", 1}},
	}
	for name, attrs := range bad {
		if _, err := ValidateAttrs(fields, attrs, false); !errors.Is(err, ErrCIInvalid) {
			t.Errorf("%s: error = %v, want ErrCIInvalid", name, err)
		}
	}
}

// 缺省值只补「未提供」的属性（键不存在或为 nil）；已废弃字段不补；入参不被修改；列表按值复制。
func TestApplyDefaults(t *testing.T) {
	t.Parallel()
	list := []any{"a", "b"}
	fields := []*Field{
		{Code: "kind", Type: FieldTypeEnum, EnumValues: []string{"a", "b"}, Rule: FieldRule{Default: "a"}},
		{Code: "tags", Type: FieldTypeMultiEnum, EnumValues: []string{"a", "b"}, Rule: FieldRule{Default: list}},
		{Code: "cores", Type: FieldTypeInt, Rule: FieldRule{Default: float64(2)}},
		{Code: "on", Type: FieldTypeBool, Rule: FieldRule{Default: false}},
		{Code: "old", Type: FieldTypeString, Deprecated: true, Rule: FieldRule{Default: "x"}},
		{Code: "plain", Type: FieldTypeString},
	}
	in := map[string]any{"kind": "b", "cores": nil}
	out := applyDefaults(fields, in)
	if out["kind"] != "b" {
		t.Fatalf("provided value must win, got %v", out["kind"])
	}
	if out["cores"] != float64(2) || out["on"] != false {
		t.Fatalf("absent / nil values must take the default: %v", out)
	}
	if _, ok := out["old"]; ok {
		t.Fatal("deprecated field must not get a default")
	}
	if _, ok := out["plain"]; ok {
		t.Fatal("field without default must stay absent")
	}
	got, ok := out["tags"].([]any)
	if !ok || len(got) != 2 {
		t.Fatalf("list default: %#v", out["tags"])
	}
	got[0] = "changed"
	if list[0] != "a" {
		t.Fatal("list default must be copied, not shared")
	}
	if len(in) != 2 || in["cores"] != nil {
		t.Fatalf("input must not be modified: %v", in)
	}
}

// 创建链路补缺省值；更新链路不补、也不回填存量。
func TestCreate_AppliesFieldDefaults(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newCIFixture()
	f.fields.byModel["app"] = []*Field{
		{Code: "name", Type: FieldTypeString, Required: true},
		{Code: "tier", Type: FieldTypeEnum, EnumValues: []string{"gold", "silver"}, Rule: FieldRule{Default: "silver"}},
		{Code: "roles", Type: FieldTypeMultiEnum, EnumValues: []string{"web", "db"}, Rule: FieldRule{Default: []any{"web"}}},
		{Code: "cores", Type: FieldTypeInt, Required: true, Rule: FieldRule{Default: float64(4)}},
	}
	uc := f.usecase()
	scope := Scope{Unrestricted: true}
	app := &CI{ModelCode: "app", Name: "a-new", Env: "dev", Attrs: map[string]any{"name": "a-new", "tier": "gold"}}
	if _, err := uc.Create(ctx, Actor{UserID: "u"}, scope, app); err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	created := f.cis.items[app.ID]
	if created.Attrs["tier"] != "gold" {
		t.Fatalf("provided value must win over the default: %v", created.Attrs)
	}
	if created.Attrs["cores"] != int64(4) {
		t.Fatalf("required field must be satisfied by its default (normalized to int64): %#v", created.Attrs["cores"])
	}
	if roles, ok := created.Attrs["roles"].([]any); !ok || len(roles) != 1 || roles[0] != "web" {
		t.Fatalf("multi_enum default must be applied: %#v", created.Attrs["roles"])
	}
	// 更新：清空带缺省值的属性后不再补回。
	_, err := uc.Update(ctx, Actor{UserID: "u"}, scope, created.ID, created.Version, CIUpdate{Attrs: map[string]any{"roles": nil}})
	if err != nil {
		t.Fatalf("Update() error = %v", err)
	}
	if _, ok := f.cis.items[app.ID].Attrs["roles"]; ok {
		t.Fatal("update must not re-apply defaults")
	}
	// 导入新建同样补缺省值；导入更新不补。
	res, err := uc.Import(ctx, Actor{UserID: "u"}, scope, "app", []ImportRow{
		{Name: "a-import", Attrs: map[string]any{"name": "a-import"}},
		{Name: "a-new", Attrs: map[string]any{"name": "a-new"}},
	}, false)
	if err != nil {
		t.Fatalf("Import() error = %v", err)
	}
	if res.Created != 1 || res.Failed != 0 {
		t.Fatalf("import result = %+v", res.Results)
	}
	imported := f.cis.items[res.Results[0].CIID]
	if imported.Attrs["tier"] != "silver" || imported.Attrs["cores"] != int64(4) {
		t.Fatalf("imported row must get defaults: %v", imported.Attrs)
	}
	if _, ok := f.cis.items[app.ID].Attrs["roles"]; ok {
		t.Fatal("import update must not re-apply defaults")
	}
}

// 列表过滤：多选枚举字段的单个过滤值归一为单元素列表（仓储据此做任一匹配）；其它字段不动。
func TestNormalizeAttrFilter(t *testing.T) {
	t.Parallel()
	fields := []*Field{
		{Code: "roles", Type: FieldTypeMultiEnum, EnumValues: []string{"web", "db"}},
		{Code: "kind", Type: FieldTypeEnum, EnumValues: []string{"a"}},
	}
	attrs := map[string]any{"roles": "web", "kind": "a", "other": "x"}
	normalizeAttrFilter(fields, attrs)
	if got, ok := attrs["roles"].([]any); !ok || len(got) != 1 || got[0] != "web" {
		t.Fatalf("multi_enum scalar filter must become a list: %#v", attrs["roles"])
	}
	if attrs["kind"] != "a" || attrs["other"] != "x" {
		t.Fatalf("other filters must be untouched: %v", attrs)
	}
	attrs = map[string]any{"roles": []any{"web", "db"}}
	normalizeAttrFilter(fields, attrs)
	if got, ok := attrs["roles"].([]any); !ok || len(got) != 2 {
		t.Fatalf("list filter must be kept: %#v", attrs["roles"])
	}
}
