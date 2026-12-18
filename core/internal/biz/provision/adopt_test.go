package biz

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

func testAdoptDefs() *adoptDefs {
	return &adoptDefs{
		defs: map[string]*pc.Variable{
			"size":      {Name: "size", Type: pc.VarString, Options: []pc.VarOption{{Label: "s", Value: json.RawMessage(`"s"`)}, {Label: "m", Value: json.RawMessage(`"m"`)}}},
			"count":     {Name: "count", Type: pc.VarNumber},
			"secret":    {Name: "secret", Type: pc.VarString, Sensitive: true},
			"zone":      {Name: "zone", Type: pc.VarString, Immutable: true},
			"vpc":       {Name: "vpc", Type: pc.VarString},
			"tags":      {Name: "tags", Type: pc.VarMap},
			"user_data": {Name: "user_data", Type: pc.VarString},
		},
		refVars: map[string]struct{}{"vpc": {}},
	}
}

func updateChange(config map[string]string, before, after string) *pc.ResourceChange {
	return &pc.ResourceChange{
		Address: "x_vm.a", Action: pc.ActionUpdate, ConfigKnown: config != nil, Config: config,
		Before: json.RawMessage(before), After: json.RawMessage(after),
	}
}

func TestAdoptPlan(t *testing.T) {
	d := testAdoptDefs()
	cases := []struct {
		name    string
		rc      *pc.ResourceChange
		want    map[string]string
		blocker string
	}{
		{
			name: "variable-backed attribute writes back",
			rc:   updateChange(map[string]string{"size": "size"}, `{"size":"s"}`, `{"size":"m"}`),
			want: map[string]string{"size": `"m"`},
		},
		{
			name: "undeclared attribute needs state only",
			rc:   updateChange(map[string]string{"size": "size"}, `{"size":"s","arn":"a"}`, `{"size":"s","arn":"b"}`),
		},
		{
			name:    "literal attribute",
			rc:      updateChange(map[string]string{"size": ""}, `{"size":"s"}`, `{"size":"m"}`),
			blocker: "写死",
		},
		{
			name:    "not in root module",
			rc:      updateChange(nil, `{"size":"s"}`, `{"size":"m"}`),
			blocker: "根模块",
		},
		{
			name:    "sensitive variable",
			rc:      updateChange(map[string]string{"pw": "secret"}, `{"pw":"(sensitive)"}`, `{"pw":"x"}`),
			blocker: "敏感",
		},
		{
			name:    "immutable variable",
			rc:      updateChange(map[string]string{"zone": "zone"}, `{"zone":"a"}`, `{"zone":"b"}`),
			blocker: "不可修改",
		},
		{
			name:    "reference-fed variable",
			rc:      updateChange(map[string]string{"vpc_id": "vpc"}, `{"vpc_id":"a"}`, `{"vpc_id":"b"}`),
			blocker: "跨栈引用",
		},
		{
			name:    "masked actual value",
			rc:      updateChange(map[string]string{"tags": "tags"}, `{"tags":{"k":"1"}}`, `{"tags":{"k":"(sensitive)"}}`),
			blocker: "打码",
		},
		{
			name:    "type mismatch",
			rc:      updateChange(map[string]string{"n": "count"}, `{"n":1}`, `{"n":"two"}`),
			blocker: "类型",
		},
		{
			name:    "outside options",
			rc:      updateChange(map[string]string{"size": "size"}, `{"size":"s"}`, `{"size":"xl"}`),
			blocker: "候选项",
		},
		{
			name:    "null actual value",
			rc:      updateChange(map[string]string{"size": "size"}, `{"size":"s"}`, `{"size":null}`),
			blocker: "为空",
		},
		{
			name:    "oversized actual value",
			rc:      updateChange(map[string]string{"user_data": "user_data"}, `{"id":"i","user_data":"a"}`, `{"id":"i","user_data":"`+strings.Repeat("x", maxVariableValueLen)+`"}`),
			blocker: "太长",
		},
		{
			name:    "unknown variable",
			rc:      updateChange(map[string]string{"size": "nope"}, `{"size":"s"}`, `{"size":"m"}`),
			blocker: "变量定义",
		},
		{
			name:    "deleted resource",
			rc:      &pc.ResourceChange{Address: "x_vm.b", Action: pc.ActionDelete, Before: json.RawMessage(`{"id":"b"}`)},
			blocker: "带外删除",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			attrs := pc.ChangedAttributes(tc.rc.Before, tc.rc.After)
			values, blocker := adoptPlan(tc.rc, attrs, d)
			if tc.blocker != "" {
				if !strings.Contains(blocker, tc.blocker) || values != nil {
					t.Fatalf("got values=%v blocker=%q, want blocker containing %q", values, blocker, tc.blocker)
				}
				return
			}
			if blocker != "" || len(values) != len(tc.want) {
				t.Fatalf("got values=%v blocker=%q, want %v", values, blocker, tc.want)
			}
			for k, v := range tc.want {
				if string(values[k]) != v {
					t.Fatalf("values[%s] = %s, want %s", k, values[k], v)
				}
			}
		})
	}
}

func TestAdoptPlanWithoutDefs(t *testing.T) {
	rc := updateChange(map[string]string{"size": "size"}, `{"size":"s"}`, `{"size":"m"}`)
	if values, blocker := adoptPlan(rc, []string{"size"}, nil); values != nil || blocker == "" {
		t.Fatalf("without defs: values=%v blocker=%q", values, blocker)
	}
}

func TestAdoptMerge(t *testing.T) {
	items := []*Drift{
		{Status: pc.DriftOpen, Kind: pc.DriftAttribute, AdoptValues: map[string]json.RawMessage{"size": json.RawMessage(`"m"`), "count": json.RawMessage(`2`)}},
		{Status: pc.DriftOpen, Kind: pc.DriftAttribute, AdoptValues: map[string]json.RawMessage{"size": json.RawMessage(` "m" `)}},
		{Status: pc.DriftOpen, Kind: pc.DriftAttribute, AdoptValues: map[string]json.RawMessage{"count": json.RawMessage(`3`)}},
		{Status: pc.DriftResolved, Kind: pc.DriftAttribute, AdoptValues: map[string]json.RawMessage{"zone": json.RawMessage(`"z"`)}},
		{Status: pc.DriftOpen, Kind: pc.DriftExternalWrite, AdoptValues: map[string]json.RawMessage{"other": json.RawMessage(`"o"`)}},
	}
	values, conflicts := adoptMerge(items)
	if len(values) != 1 || string(values["size"]) != `"m"` {
		t.Fatalf("values = %v", values)
	}
	if len(conflicts) != 1 || conflicts[0] != "count" {
		t.Fatalf("conflicts = %v", conflicts)
	}
}

func TestContainsSensitive(t *testing.T) {
	for raw, want := range map[string]bool{
		`"(sensitive)"`:             true,
		`["a","(sensitive)"]`:       true,
		`{"a":{"b":"(sensitive)"}}`: true,
		`"plain"`:                   false,
		`{"a":1}`:                   false,
		`not json`:                  false,
	} {
		if got := containsSensitive(json.RawMessage(raw)); got != want {
			t.Fatalf("containsSensitive(%s) = %v, want %v", raw, got, want)
		}
	}
}

// 登记兜底的展示名在账号内唯一：不同的栈里同样的地址得到不同的名字，超长时截断后仍然不同且稳定。
func TestInventoryName(t *testing.T) {
	a := &AccountResource{StackID: "s1", StackName: "web-prod", Address: "x_vm.web"}
	b := &AccountResource{StackID: "s2", StackName: "web-test", Address: "x_vm.web"}
	if inventoryName(a) != "web-prod/x_vm.web" || inventoryName(a) == inventoryName(b) {
		t.Fatalf("names = %q, %q", inventoryName(a), inventoryName(b))
	}
	long := strings.Repeat("模块.", 40)
	c := &AccountResource{StackID: "s1", StackName: "web-prod", Address: long + "x_vm.a"}
	d := &AccountResource{StackID: "s1", StackName: "web-prod", Address: long + "x_vm.b"}
	nc, nd := inventoryName(c), inventoryName(d)
	if utf8.RuneCountInString(nc) != inventoryNameMax || nc == nd || nc != inventoryName(c) || !utf8.ValidString(nc) {
		t.Fatalf("long names = %q, %q", nc, nd)
	}
}

// 采纳落账以栈最新的修订为底：批准之后有人保存过配置时不丢他的改动；他改过取值的变量、最新模板版本里已经没有
// （或变成敏感 / 不可修改）的变量不写回。
func TestAdoptOverlay(t *testing.T) {
	raw := func(s string) json.RawMessage { return json.RawMessage(s) }
	defs := []pc.Variable{
		{Name: "size", Type: pc.VarString},
		{Name: "count", Type: pc.VarNumber},
		{Name: "note", Type: pc.VarString},
		{Name: "secret", Type: pc.VarString, Sensitive: true},
		{Name: "fixed", Type: pc.VarString, Immutable: true},
	}
	values := map[string]json.RawMessage{"size": raw(`"large"`), "count": raw(`3`), "gone": raw(`"x"`), "secret": raw(`"y"`), "fixed": raw(`"z"`)}
	rev := func(vars map[string]json.RawMessage) *Revision {
		return &Revision{ID: "r", Variables: vars}
	}
	synced := rev(map[string]json.RawMessage{"size": raw(`"small"`), "count": raw(`2`), "fixed": raw(`"keep"`)})

	// 没人保存过：除了模板版本不允许的都写回。
	all, written, skipped := adoptOverlay(synced, synced, defs, values)
	if !slices.Equal(skipped, []string{"fixed", "gone", "secret"}) || len(written) != 2 || string(written["size"]) != `"large"` ||
		string(all["count"]) != `3` || string(all["fixed"]) != `"keep"` {
		t.Fatalf("unchanged config: written %v, skipped %v, all %v", written, skipped, all)
	}
	// 批准之后改了别的变量：以最新修订为底，他的改动保留，要写回的全部写回。
	latest := rev(map[string]json.RawMessage{"size": raw(`"small"`), "count": raw(`2`), "fixed": raw(`"changed"`)})
	all, written, skipped = adoptOverlay(latest, synced, defs, values)
	if len(written) != 2 || len(skipped) != 3 || string(all["size"]) != `"large"` || string(all["fixed"]) != `"changed"` {
		t.Fatalf("other variable changed: written %v, skipped %v, all %v", written, skipped, all)
	}
	// 批准之后把同一个变量改成了别的值：以他保存的为准，这个变量不写回。
	latest = rev(map[string]json.RawMessage{"size": raw(`"medium"`), "count": raw(`2`)})
	all, written, skipped = adoptOverlay(latest, synced, defs, values)
	if !slices.Equal(skipped, []string{"fixed", "gone", "secret", "size"}) || len(written) != 1 || string(all["size"]) != `"medium"` {
		t.Fatalf("same variable changed: written %v, skipped %v, all %v", written, skipped, all)
	}
	// 批准之后已经手工改成了要写回的值：算作写回。
	latest = rev(map[string]json.RawMessage{"size": raw(`"large"`), "count": raw(`2`)})
	_, written, skipped = adoptOverlay(latest, synced, defs, values)
	if len(written) != 2 || len(skipped) != 3 {
		t.Fatalf("already written back: written %v, skipped %v", written, skipped)
	}
	// 同步所用的修订取不到：只按模板版本过滤。
	_, written, skipped = adoptOverlay(synced, nil, defs, values)
	if len(written) != 2 || len(skipped) != 3 {
		t.Fatalf("without the synced revision: written %v, skipped %v", written, skipped)
	}
	// 最新修订里带着这次不涉及的变量（新模板版本新来的等）：原样保留。
	latest = rev(map[string]json.RawMessage{"size": raw(`"small"`), "count": raw(`2`), "note": raw(`"kept"`)})
	all, written, _ = adoptOverlay(latest, synced, defs, map[string]json.RawMessage{"size": raw(`"large"`)})
	if len(all) != 3 || string(all["note"]) != `"kept"` || len(written) != 1 {
		t.Fatalf("unrelated variable kept: all %v, written %v", all, written)
	}
}

// 兜底采集源的名称不超过采集源名称的上限（64）：云账号名本身可以到 64 个字符，加上前缀必然超长；截断后靠摘要区分
// 前缀相同的账号名，同一个账号每次得到同一个名字。
func TestInventorySourceName(t *testing.T) {
	short := &Account{ID: "a1", Name: "生产账号"}
	if got := inventorySourceName(short); got != "资源编排 · 生产账号" {
		t.Fatalf("short name = %q", got)
	}
	long := &Account{ID: "a2", Name: strings.Repeat("账", 64)}
	other := &Account{ID: "a3", Name: strings.Repeat("账", 64)}
	name := inventorySourceName(long)
	if !strings.HasPrefix(name, inventorySourcePrefix) || utf8.RuneCountInString(name) != inventorySourceNameMax ||
		!utf8.ValidString(name) || name == inventorySourceName(other) || name != inventorySourceName(long) {
		t.Fatalf("long name = %q, other = %q", name, inventorySourceName(other))
	}
}
