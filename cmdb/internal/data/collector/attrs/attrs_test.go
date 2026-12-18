package attrs

import (
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestMap_SkipsEmptyValues(t *testing.T) {
	t.Parallel()
	m := Map{}
	m.Str("a", "")
	m.Str("b", "x")
	m.Int("c", 0)
	m.Int("d", -1)
	m.Int("e", 8)
	if want := (Map{"b": "x", "e": 8}); !reflect.DeepEqual(m, want) {
		t.Fatalf("map = %v, want %v", m, want)
	}
}

func TestMap_Time(t *testing.T) {
	t.Parallel()
	cst := time.FixedZone("CST", 8*3600)
	cases := []struct {
		value   string
		loc     *time.Location
		layouts []string
		want    any // nil = 不写
	}{
		{"2024-05-06T07:08:09Z", nil, []string{time.RFC3339}, "2024-05-06T07:08:09Z"},
		{"2024-05-06T07:08Z", nil, []string{time.RFC3339, "2006-01-02T15:04Z"}, "2024-05-06T07:08:00Z"},
		{"2024-05-06T07:08:09.123Z", nil, []string{time.RFC3339}, "2024-05-06T07:08:09Z"},
		{"2024-05-06T15:08:09+08:00", nil, []string{time.RFC3339}, "2024-05-06T07:08:09Z"},
		{"2024-05-06 15:08:09", cst, []string{time.DateTime}, "2024-05-06T07:08:09Z"},
		{"0000-00-00 00:00:00", cst, []string{time.DateTime}, nil},
		{"", nil, []string{time.RFC3339}, nil},
		{"not a time", nil, []string{time.RFC3339}, nil},
		{"0001-01-01T00:00:00Z", nil, []string{time.RFC3339}, nil},
	}
	for _, tc := range cases {
		m := Map{}
		m.Time("at", tc.value, tc.loc, tc.layouts...)
		if got := m["at"]; got != tc.want {
			t.Errorf("Time(%q) = %v, want %v", tc.value, got, tc.want)
		}
	}
}

func TestLooseScalars(t *testing.T) {
	t.Parallel()
	var v struct {
		A, B, C, D, E Int
		F, G, H, I    Bool
		J, K, L, M    String
	}
	raw := `{"A":8,"B":"16","C":"","D":null,"E":"2.5","F":true,"G":"true","H":"false","I":1,"J":"x","K":4,"L":null,"M":{"a":1}}`
	if err := json.Unmarshal([]byte(raw), &v); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if v.A != 8 || v.B != 16 || v.C != 0 || v.D != 0 || v.E != 2 {
		t.Errorf("ints = %d %d %d %d %d", v.A, v.B, v.C, v.D, v.E)
	}
	if !v.F || !v.G || v.H || !v.I {
		t.Errorf("bools = %v %v %v %v", v.F, v.G, v.H, v.I)
	}
	if v.J != "x" || v.K != "4" || v.L != "" || v.M != "" {
		t.Errorf("strings = %q %q %q %q", v.J, v.K, v.L, v.M)
	}
}

func TestTagsUnmarshal(t *testing.T) {
	long := strings.Repeat("v", maxTagValue+10)
	cases := []struct {
		name, in string
		want     Tags
	}{
		{"key value items", `[{"Key":"reborn_stack","Value":"s1"},{"Key":"env","Value":"prod"}]`, Tags{"reborn_stack": "s1", "env": "prod"}},
		{"tag key items", `[{"TagKey":"reborn_stack","TagValue":"s1"}]`, Tags{"reborn_stack": "s1"}},
		{"wrapped", `{"Tag":[{"TagKey":"a","TagValue":"1"},{"Key":"b","Value":2}]}`, Tags{"a": "1", "b": "2"}},
		{"wrapped empty", `{"Tag":[]}`, nil},
		{"plain object", `{"a":"1","b":true}`, Tags{"a": "1", "b": "true"}},
		{"empty key dropped", `[{"Key":"","Value":"x"},{"Key":"k","Value":""}]`, Tags{"k": ""}},
		{"long value truncated", `[{"Key":"k","Value":"` + long + `"}]`, Tags{"k": long[:maxTagValue]}},
		{"nul removed", `[{"Key":"a\u0000b","Value":"x\u0000y"}]`, Tags{"ab": "xy"}},
		{"nul only key dropped", `[{"Key":"\u0000","Value":"x"}]`, nil},
		{"null", `null`, nil},
		{"unknown shape", `"oops"`, nil},
		{"array of scalars", `["a","b"]`, nil},
	}
	for _, tc := range cases {
		var got struct {
			Tags Tags `json:"Tags"`
		}
		if err := json.Unmarshal([]byte(`{"Tags":`+tc.in+`}`), &got); err != nil {
			t.Fatalf("%s: tags must never fail the decode: %v", tc.name, err)
		}
		if !maps.Equal(got.Tags, tc.want) || (tc.want == nil) != (got.Tags == nil) {
			t.Errorf("%s: got %v, want %v", tc.name, got.Tags, tc.want)
		}
	}
	// 条目数封顶。
	var many strings.Builder
	many.WriteString("[")
	for i := range maxTags + 20 {
		if i > 0 {
			many.WriteString(",")
		}
		fmt.Fprintf(&many, `{"Key":"k%d","Value":"v"}`, i)
	}
	many.WriteString("]")
	var capped Tags
	if err := json.Unmarshal([]byte(many.String()), &capped); err != nil || len(capped) != maxTags {
		t.Fatalf("len = %d, err = %v, want %d", len(capped), err, maxTags)
	}
}

func TestMapTags(t *testing.T) {
	m := Map{}
	m.Tags("cloud_tags", nil)
	if _, ok := m["cloud_tags"]; ok {
		t.Fatal("no tags must not write the key")
	}
	m.Tags("cloud_tags", Tags{"a": "1"})
	if got, ok := m["cloud_tags"].(map[string]any); !ok || got["a"] != "1" {
		t.Fatalf("cloud_tags = %#v", m["cloud_tags"])
	}
}
