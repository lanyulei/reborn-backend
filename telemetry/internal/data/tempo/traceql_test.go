package tempo

import (
	"reflect"
	"strconv"
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

var testMapping = tc.Mapping{Namespace: "k8s.namespace.name", Cluster: "k8s.cluster.name", Pod: "k8s/pod-name"}

func cond(field string, values ...string) tc.Cond { return tc.Cond{Field: field, Values: values} }

func scopeOf(grants ...[]tc.Cond) tc.Scope {
	s := tc.Scope{}
	for _, g := range grants {
		s.Grants = append(s.Grants, tc.Grant{Conds: g})
	}
	return s
}

func TestQuoteAndAttrRef(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		`plain`:          `"plain"`,
		`a"b`:            `"a\"b"`,
		`a\b`:            `"a\\b"`,
		`" } || { true`:  `"\" } || { true"`,
		"line\nbreak\t.": `"line\nbreak\t."`,
		"nul\x00":        `"nul\x00"`,
		`订单`:             `"订单"`,
	} {
		got := quote(in)
		if got != want {
			t.Errorf("quote(%q) = %s, want %s", in, got, want)
		}
		// 转义后的字面量按 Go 的字符串语法（Tempo 词法器用的语法）还原出原值。
		if back, err := strconv.Unquote(got); err != nil || back != in {
			t.Errorf("quote(%q) does not round-trip: %q, %v", in, back, err)
		}
	}
	for _, tt := range []struct{ scope, key, want string }{
		{"resource", "k8s.namespace.name", `resource.k8s.namespace.name`},
		{"", "http.status_code", `.http.status_code`},
		{"span", "_private", `span._private`},
		{"resource", "k8s/pod-name", `resource."k8s/pod-name"`},
		{"", "app-name", `."app-name"`},
		{"", "a..b", `."a..b"`},
		{"", "http.2xx", `."http.2xx"`},
		{"", "@timestamp", `."@timestamp"`},
	} {
		if got := attrRef(tt.scope, tt.key); got != tt.want {
			t.Errorf("attrRef(%q, %q) = %s, want %s", tt.scope, tt.key, got, tt.want)
		}
	}
}

func TestInExprAndTagExpr(t *testing.T) {
	t.Parallel()
	if got := inExpr("resource.x", []string{`a"b`}); got != `resource.x = "a\"b"` {
		t.Errorf("single value: %s", got)
	}
	// 多值：每个值做正则转义并整串锚定，再整体做字符串转义。
	if got := inExpr("resource.x", []string{"a.b", "c|d", `e"f`}); got != `resource.x =~ "^(?:a\\.b|c\\|d|e\"f)$"` {
		t.Errorf("multi value: %s", got)
	}
	for _, tt := range []struct{ key, value, want string }{
		{"http.method", "POST", `.http.method = "POST"`},
		{"http.status_code", "500", `(.http.status_code = "500" || .http.status_code = 500)`},
		{"neg", "-7", `(.neg = "-7" || .neg = -7)`},
		{"error", "true", `(.error = "true" || .error = true)`},
		// 不是规范写法的数字只按字符串比较：原文不会以非字符串的形态进入查询。
		{"code", "007", `.code = "007"`},
		{"code", "1 || true", `.code = "1 || true"`},
		{"code", "+5", `.code = "+5"`},
		{"k8s/app", "x", `."k8s/app" = "x"`},
	} {
		if got := tagExpr(tt.key, tt.value); got != tt.want {
			t.Errorf("tagExpr(%q, %q) = %s, want %s", tt.key, tt.value, got, tt.want)
		}
	}
}

func TestScopeExpr(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		scope tc.Scope
		want  string
		ok    bool
	}{
		{"unrestricted", tc.Unrestricted(), "", true},
		{
			"one grant",
			scopeOf([]tc.Cond{cond(tc.StdCluster, "prod-a"), cond(tc.StdNamespace, "shop", "pay")}),
			`(resource.k8s.cluster.name = "prod-a" && resource.k8s.namespace.name =~ "^(?:shop|pay)$")`, true,
		},
		{
			"several grants are or-ed groups",
			scopeOf([]tc.Cond{cond(tc.StdNamespace, "shop")}, []tc.Cond{cond(tc.StdService, "payment"), cond(tc.StdPod, "p-1")}),
			`((resource.k8s.namespace.name = "shop") || (resource.service.name = "payment" && resource."k8s/pod-name" = "p-1"))`, true,
		},
		{
			"a grant on an unmapped field matches nothing and is left out",
			scopeOf([]tc.Cond{cond(tc.StdHost, "node-1")}, []tc.Cond{cond(tc.StdNamespace, "shop")}),
			`(resource.k8s.namespace.name = "shop")`, true,
		},
		{"only unmapped grants: nothing can match", scopeOf([]tc.Cond{cond(tc.StdNamespace, "shop"), cond(tc.StdHost, "node-1")}), "", false},
		{"no grants at all", tc.Scope{}, "", false},
	}
	for _, tt := range tests {
		got, ok := scopeExpr(tt.scope, testMapping)
		if got != tt.want || ok != tt.ok {
			t.Errorf("%s: got %s, %v; want %s, %v", tt.name, got, ok, tt.want, tt.ok)
		}
	}
}

func TestSearchQuery(t *testing.T) {
	t.Parallel()
	if got, ok := searchQuery(&tc.TraceQuery{}, tc.Unrestricted(), testMapping); got != "{ }" || !ok {
		t.Errorf("empty query = %s, %v", got, ok)
	}
	q := &tc.TraceQuery{
		Service: `check"out`, Operation: "POST /checkout", MinDurationMs: 100, MaxDurationMs: 2000,
		Status: tc.TraceStatusError, Tags: map[string]string{"tenant.id": "t-1", "http.status_code": "500"},
	}
	want := `{ resource.service.name = "check\"out" && name = "POST /checkout" && traceDuration >= 100ms && traceDuration <= 2000ms` +
		` && status = error && (.http.status_code = "500" || .http.status_code = 500) && .tenant.id = "t-1" }`
	if got, _ := searchQuery(q, tc.Unrestricted(), testMapping); got != want {
		t.Errorf("unrestricted:\n got %s\nwant %s", got, want)
	}

	scope := scopeOf([]tc.Cond{cond(tc.StdNamespace, "shop")}, []tc.Cond{cond(tc.StdCluster, "prod-b"), cond(tc.StdService, "inventory")})
	want = `{ name = "Reserve" && ((resource.k8s.namespace.name = "shop") || (resource.k8s.cluster.name = "prod-b" && resource.service.name = "inventory")) }` +
		` | select(resource.service.name, resource.k8s.cluster.name, resource.k8s.namespace.name)`
	if got, _ := searchQuery(&tc.TraceQuery{Operation: "Reserve"}, scope, testMapping); got != want {
		t.Errorf("restricted:\n got %s\nwant %s", got, want)
	}

	// 范围是唯一的条件时也要注入；全部 Grant 都无法表达时不发查询。
	want = `{ (resource.service.name =~ "^(?:a|b)$") } | select(resource.service.name)`
	if got, _ := searchQuery(&tc.TraceQuery{}, scopeOf([]tc.Cond{cond(tc.StdService, "a", "b")}), testMapping); got != want {
		t.Errorf("scope only:\n got %s\nwant %s", got, want)
	}
	if _, ok := searchQuery(q, scopeOf([]tc.Cond{cond(tc.StdHost, "node-1")}), testMapping); ok {
		t.Error("a scope with only unmapped fields must not produce a query")
	}
}

func TestTagValueQueries(t *testing.T) {
	t.Parallel()
	base := []string{`resource.service.name = "cart"`}
	tests := []struct {
		name  string
		scope tc.Scope
		base  []string
		want  []string
	}{
		{"unrestricted, no base: no filter", tc.Unrestricted(), nil, []string{""}},
		{"unrestricted with base", tc.Unrestricted(), base, []string{`{ resource.service.name = "cart" }`}},
		{
			"grants differing in one field are merged into one query",
			scopeOf([]tc.Cond{cond(tc.StdNamespace, "pay")}, []tc.Cond{cond(tc.StdNamespace, "shop")}), nil,
			[]string{`{ resource.k8s.namespace.name =~ "^(?:pay|shop)$" }`},
		},
		{
			"grants that cannot be merged are queried one by one, never or-ed",
			scopeOf([]tc.Cond{cond(tc.StdNamespace, "shop")}, []tc.Cond{cond(tc.StdCluster, "prod-b"), cond(tc.StdNamespace, "warehouse")}), base,
			[]string{
				`{ resource.service.name = "cart" && resource.k8s.namespace.name = "shop" }`,
				`{ resource.service.name = "cart" && resource.k8s.cluster.name = "prod-b" && resource.k8s.namespace.name = "warehouse" }`,
			},
		},
		{"unmapped grants produce no query", scopeOf([]tc.Cond{cond(tc.StdHost, "node-1")}), nil, []string{}},
	}
	for _, tt := range tests {
		got, err := tagValueQueries(tt.scope, testMapping, tt.base)
		if err != nil || !reflect.DeepEqual(got, tt.want) {
			t.Errorf("%s: got %q, %v; want %q", tt.name, got, err, tt.want)
		}
	}

	var grants [][]tc.Cond
	for i := range tc.LokiMaxGrants + 1 {
		n := strconv.Itoa(i)
		grants = append(grants, []tc.Cond{cond(tc.StdCluster, "c"+n), cond(tc.StdNamespace, "n"+n)})
	}
	if _, err := tagValueQueries(scopeOf(grants...), testMapping, nil); tc.ReasonOf(err) != tc.ReasonScopeTooComplex {
		t.Errorf("too many grants: err = %v", err)
	}
}

// 标签取值接口会悄悄丢掉它认不出的条件：取值带空白、键要加引号的 Grant 不发请求（否则返回的是未过滤的取值）。
func TestTagValueQueriesSkipUnsafeGrants(t *testing.T) {
	m := tc.Mapping{Namespace: "k8s.namespace.name", Cluster: "k8s/cluster"}
	cond := func(field string, values ...string) tc.Cond { return tc.Cond{Field: field, Values: values} }
	scope := tc.Scope{Grants: []tc.Grant{
		{Conds: []tc.Cond{cond(tc.StdNamespace, "shop")}},
		{Conds: []tc.Cond{cond(tc.StdNamespace, "has space")}},
		{Conds: []tc.Cond{cond(tc.StdNamespace, "x}")}},
		{Conds: []tc.Cond{cond(tc.StdNamespace, "pay"), cond(tc.StdCluster, "prod")}}, // 键要加引号
	}}
	got, err := tagValueQueries(scope, m, nil)
	if err != nil || len(got) != 1 || got[0] != `{ resource.k8s.namespace.name = "shop" }` {
		t.Fatalf("queries = %q, err = %v", got, err)
	}
}
