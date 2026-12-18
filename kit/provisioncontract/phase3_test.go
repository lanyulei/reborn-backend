package provisioncontract

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestRunContractAndKinds(t *testing.T) {
	t.Parallel()
	for _, k := range []string{RunPlan, RunApply, RunCheck, RunSync, RunValidate, RunDetach} {
		if !ValidRunKind(k) {
			t.Errorf("%s must be a valid run kind", k)
		}
	}
	if ValidRunKind("import") {
		t.Error("unknown kinds must be rejected")
	}
	if RunNeedsStack(RunValidate) || !RunNeedsStack(RunDetach) || !RunNeedsStack(RunPlan) {
		t.Error("only template validation runs without a stack")
	}
	if !RunWritesState(RunDetach) || RunWritesCloud(RunDetach) || RunWritesCloud(RunSync) ||
		RunWritesState(RunValidate) || RunWritesState(RunCheck) || RunReadsCloud(RunValidate) || RunReadsCloud(RunDetach) {
		t.Error("detach writes state only; validation neither reads the cloud nor writes state")
	}
	cases := map[string]int32{
		"plan": ContractVersion2, "apply": ContractVersion2, "check": ContractVersion2, "sync": ContractVersion2,
		"validate": ContractVersion, "detach": ContractVersion,
	}
	for kind, want := range cases {
		if got := RunContract(kind, false); got != want {
			t.Errorf("RunContract(%s) = %d, want %d", kind, got, want)
		}
	}
	for _, kind := range []string{RunPlan, RunApply} {
		if RunContract(kind, true) != ContractVersion {
			t.Errorf("a %s run carrying state operations needs contract %d", kind, ContractVersion)
		}
	}
	if ContractVersion <= ContractVersion2 {
		t.Error("contract versions must increase")
	}
}

func TestCheckStateDeltaStateOperations(t *testing.T) {
	t.Parallel()
	base := []string{"a.keep", "b.old[0]", "b.old[1]"}
	cs := func(actions map[string]string) *ChangeSet {
		out := &ChangeSet{}
		for addr, action := range actions {
			out.Resources = append(out.Resources, ResourceChange{Address: addr, Action: action})
		}
		return out
	}
	// 导入的资源可以出现，移出的资源可以消失，别的资源不动。
	ok := cs(map[string]string{"c.new": ActionImport, "b.old[0]": ActionForget})
	if err := CheckStateDelta(RunApply, base, []string{"a.keep", "b.old[1]", "c.new"}, ok); err != nil {
		t.Fatalf("import + forget: %v", err)
	}
	// 没在计划里的资源凭空出现 / 消失仍然被拒。
	for _, tc := range []struct {
		name string
		next []string
	}{{"stray appearance", []string{"a.keep", "b.old[0]", "b.old[1]", "c.stray"}}, {"stray vanish", []string{"b.old[0]", "b.old[1]"}}} {
		if err := CheckStateDelta(RunApply, base, tc.next, ok); !errors.Is(err, ErrStateDelta) {
			t.Errorf("%s: got %v, want ErrStateDelta", tc.name, err)
		}
	}
	// 一个不在状态里的资源被「移出」不算解释：它本来就不在。
	if err := CheckStateDelta(RunApply, base, []string{"a.keep", "b.old[0]", "b.old[1]", "x.gone"}, cs(map[string]string{"x.gone": ActionForget})); !errors.Is(err, ErrStateDelta) {
		t.Errorf("forgetting a resource that was never in state: got %v", err)
	}
	// 迁出：资源都可以消失，不得出现新资源。
	if err := CheckStateDelta(RunDetach, base, nil, nil); err != nil {
		t.Fatalf("detach to an empty state: %v", err)
	}
	if err := CheckStateDelta(RunDetach, base, append(base, "c.new"), nil); !errors.Is(err, ErrStateDelta) {
		t.Errorf("detach must not add resources: got %v", err)
	}
	// 模板校验与只读核对不许写状态。
	for _, kind := range []string{RunValidate, RunCheck, RunPlan} {
		if err := CheckStateDelta(kind, base, base, nil); !errors.Is(err, ErrStateDelta) {
			t.Errorf("%s must not write state: got %v", kind, err)
		}
	}
}

func TestChangeSetWithStateOperations(t *testing.T) {
	t.Parallel()
	cs := &ChangeSet{Resources: []ResourceChange{
		{Address: "c.new", Action: ActionImport, Before: json.RawMessage(`{"id":"i-1","size":"s"}`), After: json.RawMessage(`{"id":"i-1","size":"s"}`)},
		{Address: "a.gone", Action: ActionForget, Before: json.RawMessage(`{"id":"i-9"}`)},
		{Address: "a.keep", Action: ActionUpdate, Before: json.RawMessage(`{"a":1}`), After: json.RawMessage(`{"a":2}`)},
	}}
	if err := cs.Normalize(); err != nil {
		t.Fatal(err)
	}
	if c := cs.Counts(); c.Import != 1 || c.Forget != 1 || c.Update != 1 || c.Total() != 1 {
		t.Fatalf("counts = %+v", c)
	}
	if cs.StateOnly() {
		t.Error("a change set with an update is not state-only")
	}
	stateOnly := &ChangeSet{Resources: []ResourceChange{{Address: "c.new", Action: ActionImport}, {Address: "a.gone", Action: ActionForget}}}
	if !stateOnly.StateOnly() {
		t.Error("import + forget only changes state")
	}
	// 导入带替换路径、别的动作标「声明与实际不一致」不合法；导入带未知属性是合法的（不一致的导入）。
	bad := &ChangeSet{Resources: []ResourceChange{{Address: "c.new", Action: ActionImport, ReplacePaths: []string{"size"}}}}
	if err := bad.Normalize(); err == nil {
		t.Error("an imported resource must not carry replace paths")
	}
	bad = &ChangeSet{Resources: []ResourceChange{{Address: "c.new", Action: ActionUpdate, ImportDrift: true}}}
	if err := bad.Normalize(); err == nil {
		t.Error("import drift is only meaningful for imports")
	}
	if err := (&ChangeSet{Resources: []ResourceChange{{Address: "c.new", Action: ActionImport, ImportDrift: true, Unknown: []string{"out"}}}}).Normalize(); err != nil {
		t.Errorf("a mismatched import may carry unknown values: %v", err)
	}
	// 导入 / 移出不得带原地址。
	for _, a := range []string{ActionImport, ActionForget} {
		bad = &ChangeSet{Resources: []ResourceChange{{Address: "c.new", Action: a, PreviousAddress: "c.old"}}}
		if err := bad.Normalize(); err == nil {
			t.Errorf("%s with a previous address must be rejected", a)
		}
	}
	for _, a := range []string{ActionImport, ActionForget} {
		if ActionWritesCloud(a) || ActionDestroys(a) || !ValidAction(a) {
			t.Errorf("%s must be a valid state-only action", a)
		}
	}
}

func TestNormalizeStateOps(t *testing.T) {
	t.Parallel()
	ops, err := NormalizeStateOps([]StateOp{
		{Kind: OpForget, Address: " alicloud_instance.old "},
		{Kind: OpImport, Address: `alicloud_instance.web["k"]`, ExternalID: " i-123 "},
		{Kind: OpImport, Address: "alicloud_db.rds[0]", ExternalID: "rm-1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(ops) != 3 || ops[0].Kind != OpForget || ops[0].Address != "alicloud_instance.old" ||
		ops[1].Address != "alicloud_db.rds[0]" || ops[2].ExternalID != "i-123" {
		t.Fatalf("normalized = %+v", ops)
	}
	imports, forgets := SplitStateOps(ops)
	if len(imports) != 2 || imports[0].ID != "rm-1" || len(forgets) != 1 || forgets[0] != "alicloud_instance.old" {
		t.Fatalf("split = %+v %v", imports, forgets)
	}
	encoded := EncodeStateOps(ops)
	if back, ok := DecodeStateOps(encoded); !ok || len(back) != 3 {
		t.Fatalf("round trip = %+v %v", back, ok)
	}
	if _, ok := DecodeStateOps([]byte("nope")); ok {
		t.Fatal("garbage must not decode")
	}
	bad := map[string][]StateOp{
		"unknown kind":    {{Kind: "destroy", Address: "a.b"}},
		"bad address":     {{Kind: OpImport, Address: "a.b](", ExternalID: "x"}},
		"empty id":        {{Kind: OpImport, Address: "a.b"}},
		"id with quote":   {{Kind: OpImport, Address: "a.b", ExternalID: `i"1`}},
		"id with newline": {{Kind: OpImport, Address: "a.b", ExternalID: "i\n1"}},
		"forget with id":  {{Kind: OpForget, Address: "a.b", ExternalID: "x"}},
		"duplicate":       {{Kind: OpImport, Address: "a.b", ExternalID: "x"}, {Kind: OpForget, Address: "a.b"}},
		"data source":     {{Kind: OpImport, Address: "data.a.b", ExternalID: "x"}},
		"module data":     {{Kind: OpForget, Address: `module.m["k"].data.a.b`}},
		"provider index":  {{Kind: OpImport, Address: "a.b[c]", ExternalID: "x"}},
	}
	for name, in := range bad {
		if _, err := NormalizeStateOps(in); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
	// 只有根模块里的资源能导入 / 移出：子模块里的资源平台核对不了「模板声明了它」。
	if _, err := NormalizeStateOps([]StateOp{{Kind: OpImport, Address: `module.m["k"].a.b`, ExternalID: "x"}}); err == nil {
		t.Error("resources inside child modules must be rejected")
	}
	if _, err := NormalizeStateOps(make([]StateOp, MaxStateOps+1)); err == nil {
		t.Error("the list size is capped")
	}
}

func TestValidateVariables(t *testing.T) {
	t.Parallel()
	num := func(f float64) *float64 { return &f }
	valid := []Variable{
		{Name: "env", Type: VarString, Options: []VarOption{{Label: "prod", Value: json.RawMessage(`"prod"`)}}},
		{
			Name: "size", Type: VarString, Group: "规格", Rule: &VarRule{MinLen: 1, MaxLen: 32, Pattern: `^[a-z0-9.]+$`},
			ShowIf: &VarCondition{Variable: "env", Values: []json.RawMessage{json.RawMessage(`"prod"`)}},
		},
		{Name: "count", Type: VarNumber, Rule: &VarRule{Min: num(1), Max: num(10)}},
		{Name: "zone", Type: VarString, OptionsSource: &VarOptionsSource{Query: OptionsZones}},
		{Name: "spec", Type: VarString, OptionsSource: &VarOptionsSource{Query: OptionsInstanceTypes, Param: "zone"}},
		{Name: "subnet", Type: VarList, OptionsSource: &VarOptionsSource{Query: OptionsVSwitches, Param: "vpc"}, Rule: &VarRule{MinItems: 1}},
		{Name: "vpc", Type: VarString, OptionsSource: &VarOptionsSource{Query: OptionsVPCs}},
		{Name: "platform_region", Type: VarString},
	}
	if err := ValidateVariables(valid); err != nil {
		t.Fatalf("valid definitions rejected: %v", err)
	}
	bad := map[string]func([]Variable) []Variable{
		"options and source": func(v []Variable) []Variable { v[0].OptionsSource = &VarOptionsSource{Query: OptionsZones}; return v },
		"unknown query":      func(v []Variable) []Variable { v[3].OptionsSource = &VarOptionsSource{Query: "buckets"}; return v },
		"source on number":   func(v []Variable) []Variable { v[2].OptionsSource = &VarOptionsSource{Query: OptionsZones}; return v },
		"param on vpcs": func(v []Variable) []Variable {
			v[6].OptionsSource = &VarOptionsSource{Query: OptionsVPCs, Param: "env"}
			return v
		},
		"self dependency": func(v []Variable) []Variable {
			v[6].OptionsSource = &VarOptionsSource{Query: OptionsVSwitches, Param: "vpc"}
			return v
		},
		"cycle": func(v []Variable) []Variable {
			v[0].ShowIf = &VarCondition{Variable: "size", Values: []json.RawMessage{json.RawMessage(`"x"`)}}
			return v
		},
		"missing target": func(v []Variable) []Variable {
			v[1].ShowIf = &VarCondition{Variable: "nope", Values: []json.RawMessage{json.RawMessage(`"x"`)}}
			return v
		},
		"list target": func(v []Variable) []Variable {
			v[1].ShowIf = &VarCondition{Variable: "subnet", Values: []json.RawMessage{json.RawMessage(`"x"`)}}
			return v
		},
		"type of value": func(v []Variable) []Variable {
			v[1].ShowIf = &VarCondition{Variable: "env", Values: []json.RawMessage{json.RawMessage(`1`)}}
			return v
		},
		"pattern":            func(v []Variable) []Variable { v[1].Rule = &VarRule{Pattern: "("}; return v },
		"length order":       func(v []Variable) []Variable { v[1].Rule = &VarRule{MinLen: 5, MaxLen: 2}; return v },
		"number rule string": func(v []Variable) []Variable { v[2].Rule = &VarRule{MinLen: 1}; return v },
		"max < min":          func(v []Variable) []Variable { v[2].Rule = &VarRule{Min: num(5), Max: num(2)}; return v },
		"bool rule": func(v []Variable) []Variable {
			v[0].Type = VarBool
			v[0].Options = nil
			v[0].Rule = &VarRule{MinLen: 1}
			return v
		},
		"bad type":  func(v []Variable) []Variable { v[0].Type = "object"; return v },
		"bad name":  func(v []Variable) []Variable { v[0].Name = "1abc"; return v },
		"duplicate": func(v []Variable) []Variable { v[1].Name = "env"; v[1].ShowIf = nil; return v },
	}
	for name, mutate := range bad {
		in := mutate(append([]Variable(nil), valid...))
		if err := ValidateVariables(in); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
}

func TestVisibleVariables(t *testing.T) {
	t.Parallel()
	vars := []Variable{
		{Name: "env", Type: VarString},
		{Name: "size", Type: VarString, ShowIf: &VarCondition{Variable: "env", Values: []json.RawMessage{json.RawMessage(`"prod"`)}}},
		{Name: "count", Type: VarNumber, ShowIf: &VarCondition{Variable: "size", Values: []json.RawMessage{json.RawMessage(`"large"`)}}},
		{Name: "other", Type: VarString},
	}
	got := VisibleVariables(vars, map[string]json.RawMessage{"env": json.RawMessage(`"prod"`), "size": json.RawMessage(`"large"`)})
	if !got["env"] || !got["size"] || !got["count"] || !got["other"] {
		t.Fatalf("prod/large: %v", got)
	}
	got = VisibleVariables(vars, map[string]json.RawMessage{"env": json.RawMessage(`"test"`), "size": json.RawMessage(`"large"`)})
	if !got["env"] || got["size"] || got["count"] || !got["other"] {
		t.Fatalf("test: hidden variables and everything that depends on them stay hidden: %v", got)
	}
	got = VisibleVariables(vars, map[string]json.RawMessage{"env": json.RawMessage(`"prod"`)})
	if !got["size"] || got["count"] {
		t.Fatalf("a condition on a variable without a value does not hold: %v", got)
	}
}

func TestCheckVarRule(t *testing.T) {
	t.Parallel()
	num := func(f float64) *float64 { return &f }
	cases := []struct {
		v    Variable
		raw  string
		want bool
	}{
		{Variable{Name: "a", Type: VarString, Rule: &VarRule{MinLen: 2, MaxLen: 4}}, `"abc"`, true},
		{Variable{Name: "a", Type: VarString, Rule: &VarRule{MinLen: 2, MaxLen: 4}}, `"a"`, false},
		{Variable{Name: "a", Type: VarString, Rule: &VarRule{MinLen: 2, MaxLen: 4}}, `"abcde"`, false},
		{Variable{Name: "a", Type: VarString, Rule: &VarRule{Pattern: `^i-[0-9]+$`}}, `"i-123"`, true},
		{Variable{Name: "a", Type: VarString, Rule: &VarRule{Pattern: `^i-[0-9]+$`}}, `"x-123"`, false},
		{Variable{Name: "a", Type: VarNumber, Rule: &VarRule{Min: num(1), Max: num(3)}}, `2`, true},
		{Variable{Name: "a", Type: VarNumber, Rule: &VarRule{Min: num(1), Max: num(3)}}, `0`, false},
		{Variable{Name: "a", Type: VarNumber, Rule: &VarRule{Min: num(1)}}, `30`, true},
		{Variable{Name: "a", Type: VarList, Rule: &VarRule{MinItems: 1, MaxItems: 2}}, `["a"]`, true},
		{Variable{Name: "a", Type: VarList, Rule: &VarRule{MinItems: 1, MaxItems: 2}}, `[]`, false},
		{Variable{Name: "a", Type: VarList, Rule: &VarRule{MinItems: 1, MaxItems: 2}}, `["a","b","c"]`, false},
		{Variable{Name: "a", Type: VarMap, Rule: &VarRule{MinItems: 1}}, `{"k":"v"}`, true},
		{Variable{Name: "a", Type: VarString}, `"anything"`, true},
	}
	for _, tc := range cases {
		if err := CheckVarRule(&tc.v, json.RawMessage(tc.raw)); (err == nil) != tc.want {
			t.Errorf("%s %s %s: err = %v, want ok = %v", tc.v.Type, tc.v.Name, tc.raw, err, tc.want)
		}
	}
}

func TestPricing(t *testing.T) {
	t.Parallel()
	if c, err := ParseMoney("320.5"); err != nil || c != 32050 {
		t.Fatalf("ParseMoney(320.5) = %d, %v", c, err)
	}
	if c, err := ParseMoney("0.07"); err != nil || c != 7 {
		t.Fatalf("ParseMoney(0.07) = %d, %v", c, err)
	}
	if FormatMoney(-1505) != "-15.05" || FormatMoney(200) != "2.00" {
		t.Fatalf("FormatMoney: %s %s", FormatMoney(-1505), FormatMoney(200))
	}
	for _, s := range []string{"", "-1", "1.234", "1e3", "abc", ".5", "99999999999999999999"} {
		if _, err := ParseMoney(s); err == nil {
			t.Errorf("ParseMoney(%q) must fail", s)
		}
	}
	if c, err := ParseMoney("1."); err != nil || c != 100 {
		t.Fatalf(`ParseMoney("1.") = %d, %v`, c, err)
	}

	p := &Pricing{Currency: "CNY", Items: []PriceItem{
		{Resource: "alicloud_instance.web", Attribute: "instance_type", Prices: map[string]string{"ecs.g7.large": "320.50", "ecs.g7.xlarge": "641"}, Label: "云主机"},
		{Resource: "alicloud_instance.", Monthly: "100"},
		{Resource: "alicloud_disk.", Monthly: "3.5"},
	}}
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
	cs := &ChangeSet{Resources: []ResourceChange{
		{Address: "alicloud_instance.web[0]", Action: ActionUpdate, Before: json.RawMessage(`{"instance_type":"ecs.g7.large"}`), After: json.RawMessage(`{"instance_type":"ecs.g7.xlarge"}`)},
		{Address: "alicloud_instance.web[1]", Action: ActionCreate, After: json.RawMessage(`{"instance_type":"ecs.g7.large"}`)},
		{Address: "alicloud_instance.batch[0]", Action: ActionDelete, Before: json.RawMessage(`{"instance_type":"any"}`)},
		{Address: "alicloud_disk.data", Action: ActionCreate, After: json.RawMessage(`{"size":100}`)},
		{Address: "alicloud_slb.lb", Action: ActionCreate, After: json.RawMessage(`{}`)},
		{Address: "alicloud_instance.imported", Action: ActionImport, After: json.RawMessage(`{"instance_type":"ecs.g7.large"}`)},
	}}
	if err := cs.Normalize(); err != nil {
		t.Fatal(err)
	}
	est, err := p.Estimate(cs)
	if err != nil {
		t.Fatal(err)
	}
	// 变更前：web[0] 320.50 + batch[0] 100 = 420.50；变更后：web[0] 641 + web[1] 320.50 + disk 3.50 = 965。
	if est.Currency != "CNY" || est.Before != 42050 || est.After != 96500 || est.Delta != 54450 {
		t.Fatalf("estimate = %+v", est)
	}
	if len(est.Unpriced) != 1 || est.Unpriced[0] != "alicloud_slb.lb" {
		t.Fatalf("unpriced = %v (imports must not count)", est.Unpriced)
	}
	if len(est.Lines) != 2 || est.Lines[0].Resource != "alicloud_disk.data" || est.Lines[1].Count != 2 || est.Lines[1].Monthly != 96150 || est.Lines[1].Label != "云主机" {
		t.Fatalf("lines = %+v", est.Lines)
	}
	// 属性还不知道的新建资源估不出来。
	unknown := &ChangeSet{Resources: []ResourceChange{{Address: "alicloud_instance.web", Action: ActionCreate, After: json.RawMessage(`{}`)}}}
	if est, _ := p.Estimate(unknown); len(est.Unpriced) != 1 || est.After != 0 {
		t.Fatalf("unknown attribute: %+v", est.Unpriced)
	}
	// 规则不合法。
	for name, bad := range map[string]*Pricing{
		"currency":   {Currency: "rmb", Items: []PriceItem{{Resource: "a.", Monthly: "1"}}},
		"both":       {Currency: "CNY", Items: []PriceItem{{Resource: "a.", Attribute: "x", Monthly: "1"}}},
		"neither":    {Currency: "CNY", Items: []PriceItem{{Resource: "a.", Attribute: "x"}}},
		"duplicate":  {Currency: "CNY", Items: []PriceItem{{Resource: "a.b", Monthly: "1"}, {Resource: "a.b.", Monthly: "2"}}},
		"bad money":  {Currency: "CNY", Items: []PriceItem{{Resource: "a.", Monthly: "1.234"}}},
		"bad prefix": {Currency: "CNY", Items: []PriceItem{{Resource: "a b", Monthly: "1"}}},
	} {
		if _, err := bad.Estimate(cs); !errors.Is(err, ErrPricing) {
			t.Errorf("%s: want ErrPricing, got %v", name, err)
		}
	}
	var none *Pricing
	if est, err := none.Estimate(cs); err != nil || est.Currency != "" || len(est.Unpriced) != 0 {
		t.Fatalf("no pricing rules: %+v %v", est, err)
	}
}

func TestDiagnosticJSON(t *testing.T) {
	t.Parallel()
	raw, err := json.Marshal(RunResult{Diagnostics: []Diagnostic{{Severity: "error", Summary: "Unsupported argument", File: "main.tf", Line: 8, Column: 3}}})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"line":8`) || !strings.Contains(string(raw), `"column":3`) {
		t.Fatalf("diagnostic json = %s", raw)
	}
}
