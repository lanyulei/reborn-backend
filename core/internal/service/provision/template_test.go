package service

import (
	"encoding/json"
	"reflect"
	"testing"

	v1 "github.com/lanyulei/reborn/backend/core/api/provision/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// 表单扩展字段（分组、显隐联动、取值规则、实时候选项）在接口 ↔ 契约之间往返不丢。
func TestVariablesRoundTrip(t *testing.T) {
	lo, hi := 1.5, 64.0
	in := []*v1.ProvisionVariable{
		{
			Name: "size", Type: pc.VarString, Label: "规格", Required: true, DefaultValue: `"s1"`, Group: "规格",
			Options: []*v1.ProvisionVariableOption{{Label: "小", Value: `"s1"`}},
			Rule:    &v1.ProvisionVariableRule{MinLen: 2, MaxLen: 8, Pattern: `^s[0-9]+$`},
		},
		{Name: "count", Type: pc.VarNumber, Rule: &v1.ProvisionVariableRule{Min: &lo, Max: &hi}},
		{
			Name: "subnet", Type: pc.VarString,
			ShowIf:        &v1.ProvisionVariableCondition{Variable: "size", Values: []string{`"s1"`, `"s2"`}},
			OptionsSource: &v1.ProvisionVariableSource{Query: pc.OptionsVSwitches, Param: "vpc"},
		},
		{Name: "zones", Type: pc.VarList, Rule: &v1.ProvisionVariableRule{MinItems: 1, MaxItems: 3}},
		// 各项都是零值的规则 = 没有规则。
		{Name: "plain", Type: pc.VarBool, Rule: &v1.ProvisionVariableRule{}},
	}
	vars := toVariables(in)
	if vars[0].Group != "规格" || vars[0].Rule == nil || vars[0].Rule.Pattern != `^s[0-9]+$` || vars[0].Rule.MaxLen != 8 {
		t.Fatalf("size = %+v", vars[0])
	}
	if r := vars[1].Rule; r == nil || r.Min == nil || *r.Min != lo || r.Max == nil || *r.Max != hi {
		t.Fatalf("count rule = %+v", vars[1].Rule)
	}
	if c := vars[2].ShowIf; c == nil || c.Variable != "size" || len(c.Values) != 2 || string(c.Values[1]) != `"s2"` {
		t.Fatalf("subnet show_if = %+v", vars[2].ShowIf)
	}
	if s := vars[2].OptionsSource; s == nil || s.Query != pc.OptionsVSwitches || s.Param != "vpc" {
		t.Fatalf("subnet options_source = %+v", vars[2].OptionsSource)
	}
	if vars[4].Rule != nil {
		t.Fatalf("an all-zero rule must be dropped, got %+v", vars[4].Rule)
	}
	if err := pc.ValidateVariables(append(vars, pc.Variable{Name: "vpc", Type: pc.VarString})); err != nil {
		t.Fatalf("converted variables do not validate: %v", err)
	}
	back := toProtoVariables(vars)
	in[4].Rule = nil
	for i := range in {
		if !reflect.DeepEqual(toVariables([]*v1.ProvisionVariable{back[i]}), toVariables([]*v1.ProvisionVariable{in[i]})) {
			t.Errorf("variable %s does not survive the round trip: %+v", in[i].GetName(), back[i])
		}
	}
}

func TestTemplateConversions(t *testing.T) {
	spec := &v1.ProvisionTemplateSpec{
		Name: "db", Layer: pc.LayerData, Category: pc.CategoryDatabase, Enabled: true, ApplyRoles: []string{"r1", "r2"},
	}
	got := toTemplateInput(spec)
	if got.Category != pc.CategoryDatabase || len(got.ApplyRoles) != 2 || !got.Enabled {
		t.Fatalf("toTemplateInput() = %+v", got)
	}
	out := toProtoTemplate(&biz.Template{
		ID: "t1", Name: "db", Category: pc.CategoryDatabase, ApplyRoles: []string{"r1"}, Builtin: true,
		LatestVersionID: "v1", LatestLabel: "v1.0.0", VersionCount: 3,
	})
	if out.GetSpec().GetCategory() != pc.CategoryDatabase || len(out.GetSpec().GetApplyRoles()) != 1 || !out.GetBuiltin() ||
		out.GetLatestVersionId() != "v1" || out.GetLatestLabel() != "v1.0.0" || out.GetVersionCount() != 3 {
		t.Fatalf("toProtoTemplate() = %+v", out)
	}

	// 估价规则：不传或没有规则 = 不估价。
	if toPricing(nil) != nil || toPricing(&v1.ProvisionPricing{Currency: "CNY"}) != nil {
		t.Fatal("a pricing without items must convert to nil")
	}
	pricing := toPricing(&v1.ProvisionPricing{Currency: "CNY", Items: []*v1.ProvisionPriceItem{
		{Resource: "x_vm.", Attribute: "size", Prices: map[string]string{"s1": "10.50"}, Label: "云主机"},
	}})
	if err := pricing.Validate(); err != nil || pricing.Items[0].Prices["s1"] != "10.50" {
		t.Fatalf("toPricing() = %+v, %v", pricing, err)
	}
	v := toProtoTemplateVersion(&biz.TemplateVersion{
		ID: "v1", Pricing: pricing, ValidateStatus: biz.ValidateFailed,
		ValidateReport: []pc.Diagnostic{{Severity: "error", Summary: "boom", File: "main.tf", Line: 3}, {Severity: "warning", Summary: "meh"}},
		Variables:      []pc.Variable{{Name: "a", Type: pc.VarString, Default: json.RawMessage(`"x"`)}},
	})
	if v.GetPricing().GetCurrency() != "CNY" || len(v.GetPricing().GetItems()) != 1 || v.GetValidateStatus() != biz.ValidateFailed ||
		v.GetValidationErrors() != 1 || v.GetValidationWarnings() != 1 || len(v.GetDiagnostics()) != 2 || v.GetDiagnostics()[0].GetLine() != 3 ||
		v.GetValidateTime() != nil {
		t.Fatalf("toProtoTemplateVersion() = %+v", v)
	}
}
