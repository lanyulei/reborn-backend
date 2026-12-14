package biz

import (
	"errors"
	"testing"
	"time"
)

func TestValidateConditions(t *testing.T) {
	t.Parallel()
	bad := [][]Condition{
		nil,
		{{Field: FieldTag, Op: OpIn, Values: []string{"a"}}},              // 标签条件缺 key
		{{Field: FieldRegion, Key: "x", Op: OpIn, Values: []string{"a"}}}, // 非标签条件带 key
		{{Field: FieldRegion, Op: OpExists, Values: []string{"a"}}},       // exists 带取值
		{{Field: FieldAccount, Op: OpExists}},                             // 恒真
		{{Field: FieldAccount, Op: OpPrefix, Values: []string{"a"}}},      // 账号只支持 in
		{{Field: FieldRegion, Op: OpIn}},                                  // in 没有取值
		{{Field: FieldRegion, Op: OpIn, Values: []string{" "}}},           // 空白取值
		{{Field: "owner", Op: OpIn, Values: []string{"a"}}},               // 不认识的属性
		{{Field: FieldRegion, Op: "regex", Values: []string{"a"}}},        // 不认识的比较
		make([]Condition, maxConditions+1),
	}
	for i, conds := range bad {
		if err := validateConditions(conds); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("case %d: error = %v, want ErrInvalidArgument", i, err)
		}
	}
	ok := []Condition{{Field: FieldTag, Key: " team ", Op: OpIn, Values: []string{"pay", " pay ", "ads"}}, {Field: FieldCIEnv, Op: OpExists}}
	if err := validateConditions(ok); err != nil {
		t.Fatalf("validateConditions(ok) error = %v", err)
	}
	if ok[0].Key != "team" || len(ok[0].Values) != 2 || ok[0].Values[0] != "ads" {
		t.Errorf("normalized condition = %+v, want trimmed key and sorted distinct values", ok[0])
	}
}

// 规则按（优先级, 创建时间, ID）首条命中；条件之间是「且」，取值之间是「或」；停用的规则不参与。
func TestRuleSet_Match(t *testing.T) {
	t.Parallel()
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	rules := []*AllocRule{
		{
			ID: "r-late", Priority: 10, Enabled: true, CreateTime: t0.Add(time.Hour), DeptID: "d-late",
			Conditions: []Condition{{Field: FieldService, Op: OpIn, Values: []string{"ecs"}}},
		},
		{
			ID: "r-early", Priority: 10, Enabled: true, CreateTime: t0, DeptID: "d-early",
			Conditions: []Condition{{Field: FieldService, Op: OpIn, Values: []string{"rds", "ecs"}}, {Field: FieldTag, Key: "team", Op: OpPrefix, Values: []string{"pay"}}},
		},
		{
			ID: "r-off", Priority: 1, Enabled: false, CreateTime: t0, DeptID: "d-off",
			Conditions: []Condition{{Field: FieldService, Op: OpIn, Values: []string{"ecs"}}},
		},
		{
			ID: "r-ci", Priority: 5, Enabled: true, CreateTime: t0, DeptID: "d-ci",
			Conditions: []Condition{{Field: FieldCITag, Op: OpIn, Values: []string{"core"}}, {Field: FieldCIEnv, Op: OpExists}},
		},
		{
			ID: "r-acct", Priority: 50, Enabled: true, CreateTime: t0, DeptID: "d-acct",
			Conditions: []Condition{{Field: FieldAccount, Op: OpIn, Values: []string{"acct-2"}}},
		},
	}
	rs := NewRuleSet(7, rules)
	dim := func(service string, tags map[string]string, ci *CIRef) *ResourceDim {
		return &ResourceDim{ResourceKey: ResourceKey{ServiceCode: service, ResourceID: "x"}, Tags: tags, CI: ci}
	}
	cases := []struct {
		name    string
		account string
		dim     *ResourceDim
		want    string
	}{
		{"both conditions hold: the earlier rule of the same priority wins", "acct-1", dim("ecs", map[string]string{"team": "payment"}, nil), "r-early"},
		{"tag missing: falls to the later rule", "acct-1", dim("ecs", nil, nil), "r-late"},
		{"cmdb attributes: lower priority number first", "acct-1", dim("ecs", map[string]string{"team": "pay"}, &CIRef{Env: "prod", Tags: []string{"x", "core"}}), "r-ci"},
		{"cmdb tag matches but env is empty", "acct-1", dim("rds", nil, &CIRef{Tags: []string{"core"}}), ""},
		{"account condition", "acct-2", dim("oss", nil, nil), "r-acct"},
		{"nothing matches", "acct-1", dim("oss", nil, nil), ""},
	}
	for _, tc := range cases {
		got := ""
		if r := rs.Match(AllocSubject{AccountID: tc.account, ResourceDim: tc.dim}); r != nil {
			got = r.ID
		}
		if got != tc.want {
			t.Errorf("%s: matched %q, want %q", tc.name, got, tc.want)
		}
	}
	dims := []*ResourceDim{dim("ecs", nil, nil), dim("oss", nil, nil)}
	dims[1].DeptID, dims[1].RuleID = "stale", "stale"
	rs.Apply("acct-1", dims)
	if dims[0].DeptID != "d-late" || dims[0].RuleID != "r-late" || dims[1].DeptID != "" || dims[1].RuleID != "" {
		t.Errorf("Apply() = %+v / %+v, want the first allocated and the second cleared", dims[0], dims[1])
	}
}
