package biz

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/lanyulei/reborn/backend/core/internal/pkg/formschema"
)

func refForm() []FormField {
	return []FormField{
		{Code: "reason", Name: "原因", Type: formschema.TypeString},
		{Code: "host", Name: "主机", Type: formschema.TypeRef, Source: SourceCI, RefScope: RefScopeOwn, Required: true},
		{Code: "roles", Name: "角色", Type: formschema.TypeRef, Source: SourceRole, RefScope: RefScopeAll, Multiple: true},
	}
}

// 平台数据字段的取值规整：标识一律小写去空白；多选去重；单选空串视为没填；形态不对的原样留给表单校验。
func TestNormalizeRefData(t *testing.T) {
	t.Parallel()
	form := refForm()
	in := map[string]any{"reason": " Keep ", "host": " AAA ", "roles": []any{"R1", "r1", "", "R2"}}
	got := normalizeRefData(form, in, true)
	want := map[string]any{"reason": " Keep ", "host": "aaa", "roles": []any{"r1", "r2"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("normalizeRefData() = %v, want %v", got, want)
	}
	if in["host"] != " AAA " {
		t.Fatal("normalizeRefData() changed its input")
	}
	if got := normalizeRefData(form, map[string]any{"host": "  ", "roles": []any{}}, true); len(got) != 1 || len(got["roles"].([]any)) != 0 {
		t.Fatalf("empty values = %v; want the blank single value dropped and the empty list kept", got)
	}
	// 改表单：空白值规整为空串（表示清空），不去掉键。
	if got := normalizeRefData(form, map[string]any{"host": "  "}, false); got["host"] != "" {
		t.Fatalf("blank value when amending = %v; want an empty string", got)
	}
	// 形态不对：不动，交给 formschema 报错。
	bad := map[string]any{"host": []any{"a"}, "roles": "r1"}
	got = normalizeRefData(form, bad, true)
	if _, isList := got["host"].([]any); !isList {
		t.Fatalf("a list given to a single field was rewritten: %v", got)
	}
	if _, err := validateData(form, bad); err == nil {
		t.Fatal("a list given to a single field passed validation")
	}
	// 没有平台数据字段的表单：原样返回同一个 map（不复制）。
	plain := map[string]any{"reason": "x"}
	if got := normalizeRefData(form[:1], plain, true); reflect.ValueOf(got).Pointer() != reflect.ValueOf(plain).Pointer() {
		t.Fatal("a form without ref fields was copied")
	}
}

// 表单校验：平台数据字段单选是字符串、多选是列表；必填没选被拒绝。
func TestValidateData_RefFields(t *testing.T) {
	t.Parallel()
	form := refForm()
	out, err := validateData(form, map[string]any{"host": "H1", "roles": []any{"R1", "R1"}})
	if err != nil || out["host"] != "h1" || !reflect.DeepEqual(out["roles"], []any{"r1"}) {
		t.Fatalf("validateData() = %v, err %v", out, err)
	}
	for name, data := range map[string]map[string]any{
		"required missing": {"roles": []any{"r1"}}, "required blank": {"host": " "}, "not a string": {"host": 1.0}, "not a list": {"host": "h", "roles": "r1"},
	} {
		if _, err := validateData(form, data); err == nil {
			t.Errorf("%s: validateData() accepted %v", name, data)
		}
	}
}

// 预校验结果的复核：取值都通过了才算覆盖；字段配置变了、有没校验过的值都不算；原来就有的值不必校验。
func TestRefCheckCovers(t *testing.T) {
	t.Parallel()
	form := refForm()
	check := &refCheck{
		keys: map[string]string{"host": refFieldKey(&form[1]), "roles": refFieldKey(&form[2])},
		items: map[string]map[string]RefOption{
			"host":  {"h1": {Value: "h1", Label: "web-01", Resource: &Resource{ID: "h1", Name: "web-01", ModelName: "云主机"}}},
			"roles": {"r1": {Value: "r1", Label: "运维"}},
		},
	}
	data := map[string]any{"host": "h1", "roles": []any{"r1"}}
	if name, ok := check.covers(form, data, nil); !ok {
		t.Fatalf("covers() rejected verified values (field %q)", name)
	}
	if name, ok := check.covers(form, map[string]any{"host": "h2"}, nil); ok || name != "主机" {
		t.Fatalf("covers() = %q, %v for an unverified value; want 主机, false", name, ok)
	}
	// 原来就有的值不必校验；新加的仍要。
	keep := map[string][]string{"roles": {"r9"}}
	if _, ok := check.covers(form, map[string]any{"roles": []any{"r9", "r1"}}, keep); !ok {
		t.Fatal("covers() rejected a kept value")
	}
	if _, ok := check.covers(form, map[string]any{"roles": []any{"r9", "r2"}}, keep); ok {
		t.Fatal("covers() accepted a new unverified value next to a kept one")
	}
	// 字段配置在预校验之后变了：不沿用。
	changed := refForm()
	changed[1].RefScope = RefScopeAll
	changed[1].RefModels = []string{"cloud_host"}
	if _, ok := check.covers(changed, data, nil); ok {
		t.Fatal("covers() reused a check made against a different field configuration")
	}
	// 没做过预校验：有取值就不通过，没有取值通过。
	var none *refCheck
	if _, ok := none.covers(form, data, nil); ok {
		t.Fatal("a nil check covered selected values")
	}
	if _, ok := none.covers(form, map[string]any{"reason": "x"}, nil); !ok {
		t.Fatal("a nil check rejected data without ref values")
	}
	// 名称快照与关联资源只取当前取值里的。
	if got := check.labels(form, data); !reflect.DeepEqual(got, map[string]string{"h1": "web-01", "r1": "运维"}) {
		t.Fatalf("labels() = %v", got)
	}
	if got := check.resources(form, data); len(got) != 1 || got[0].ID != "h1" || got[0].ModelName != "云主机" {
		t.Fatalf("resources() = %v", got)
	}
	if got := none.labels(form, data); len(got) != 0 {
		t.Fatalf("labels() of a nil check = %v", got)
	}
}

// 字段定义校验：平台数据的配置只能出现在平台数据字段上；限定的资源类型只适用于资源来源，并被排序去重。
func TestValidateForm_RefFields(t *testing.T) {
	t.Parallel()
	ok := []FormField{{Code: "host", Name: "主机", Type: formschema.TypeRef, Source: SourceCI, RefScope: RefScopeAll, RefModels: []string{"vm", "cloud_host", "vm"}, Multiple: true}}
	if err := validateForm(ok); err != nil {
		t.Fatalf("validateForm() error = %v", err)
	}
	if got := ok[0].RefModels; !reflect.DeepEqual(got, []string{"cloud_host", "vm"}) {
		t.Fatalf("ref models = %v, want sorted and de-duplicated", got)
	}
	for name, f := range map[string]FormField{
		"source on a text field": {Code: "a", Name: "a", Type: formschema.TypeString, Source: SourceCI},
		"models on a text field": {Code: "a", Name: "a", Type: formschema.TypeString, RefModels: []string{"vm"}},
		"unknown scope":          {Code: "a", Name: "a", Type: formschema.TypeRef, Source: SourceCI, RefScope: "everyone"},
		"models on a role field": {Code: "a", Name: "a", Type: formschema.TypeRef, Source: SourceRole, RefModels: []string{"vm"}},
		"default value":          {Code: "a", Name: "a", Type: formschema.TypeRef, Source: SourceRole, Default: "x"},
		"too many models":        {Code: "a", Name: "a", Type: formschema.TypeRef, Source: SourceCI, RefModels: strings.Split(strings.Repeat("m,", 21)+"x", ",")},
	} {
		if name == "too many models" {
			for i := range f.RefModels {
				f.RefModels[i] += string(rune('a' + i))
			}
		}
		if err := validateForm([]FormField{f}); err == nil {
			t.Errorf("%s: validateForm() accepted %+v", name, f)
		}
	}
}

type countingSource struct {
	RefSource
	resolved int
}

func (s *countingSource) Resolve(_ context.Context, _ string, _ *FormField, ids []string) ([]RefOption, error) {
	s.resolved++
	out := make([]RefOption, 0, len(ids))
	for _, id := range ids {
		out = append(out, RefOption{Value: id, Label: "n-" + id})
	}
	return out, nil
}

// 标识格式不对的取值按「不存在」拒绝，不会被拿去查库（uuid 列上的非法字面量会让查询报错 → 500）。
func TestCheckRefs_RejectsMalformedIDs(t *testing.T) {
	src := &countingSource{}
	uc := &Usecase{ext: Extensions{Refs: RefSources{SourceRole: src}}}
	form := []FormField{{Code: "role", Name: "角色", Type: formschema.TypeRef, Source: SourceRole, Multiple: true}}
	good := "0190a000-0000-7000-8000-000000000001"
	for _, bad := range []any{"abc", "' or 1=1 --", []any{good, "0190a000"}, good + "x"} {
		_, err := uc.checkRefs(context.Background(), "u1", form, map[string]any{"role": bad}, nil)
		if !errors.Is(err, ErrFormInvalid) {
			t.Errorf("checkRefs(%v) error = %v, want ErrFormInvalid", bad, err)
		}
	}
	if src.resolved != 0 {
		t.Fatalf("malformed ids reached the data source %d times", src.resolved)
	}
	check, err := uc.checkRefs(context.Background(), "u1", form, map[string]any{"role": []any{good}}, nil)
	if err != nil || check == nil || src.resolved != 1 {
		t.Fatalf("checkRefs(valid) = %v, %v (resolved %d)", check, err, src.resolved)
	}
	// 原来就有的值（keep）不重新校验，格式也不看。
	if _, err := uc.checkRefs(context.Background(), "u1", form, map[string]any{"role": []any{"legacy"}}, map[string][]string{"role": {"legacy"}}); err != nil {
		t.Fatalf("checkRefs(kept value) error = %v", err)
	}
}
