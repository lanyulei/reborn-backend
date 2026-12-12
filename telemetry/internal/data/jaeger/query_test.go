package jaeger

import (
	"reflect"
	"strconv"
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

func cond(field string, values ...string) tc.Cond { return tc.Cond{Field: field, Values: values} }

func scopeOf(grants ...[]tc.Cond) tc.Scope {
	s := tc.Scope{}
	for _, g := range grants {
		s.Grants = append(s.Grants, tc.Grant{Conds: g})
	}
	return s
}

func TestSearchServices(t *testing.T) {
	t.Parallel()
	byService := scopeOf(
		[]tc.Cond{cond(tc.StdService, "cart", "checkout")},
		[]tc.Cond{cond(tc.StdNamespace, "pay"), cond(tc.StdService, "payment", "cart")},
	)
	byNamespace := scopeOf([]tc.Cond{cond(tc.StdNamespace, "shop")})
	var many []string
	for i := range maxFanoutServices + 1 {
		many = append(many, "svc-"+strconv.Itoa(i))
	}
	tests := []struct {
		name    string
		scope   tc.Scope
		service string
		want    []string
		reason  string
	}{
		{"given and unrestricted", tc.Unrestricted(), "cart", []string{"cart"}, ""},
		{"given and allowed", byService, "payment", []string{"payment"}, ""},
		{"given but outside the scope", byService, "inventory", nil, tc.ReasonScopeDenied},
		{"given, scope has no service condition", byNamespace, "anything", []string{"anything"}, ""},
		{"omitted: fan out over the allowed services", byService, "", []string{"cart", "checkout", "payment"}, ""},
		{"omitted and unrestricted", tc.Unrestricted(), "", nil, tc.ReasonQueryInvalid},
		{"omitted, a grant has no service condition", byNamespace, "", nil, tc.ReasonQueryInvalid},
		{"omitted, too many services", scopeOf([]tc.Cond{cond(tc.StdService, many...)}), "", nil, tc.ReasonQueryInvalid},
	}
	for _, tt := range tests {
		got, err := searchServices(tt.scope, tt.service)
		if tc.ReasonOf(err) != tt.reason || !reflect.DeepEqual(got, tt.want) {
			t.Errorf("%s: got %v, %v; want %v, reason %q", tt.name, got, err, tt.want, tt.reason)
		}
	}
}

func TestPushdownTags(t *testing.T) {
	t.Parallel()
	m := tc.Mapping{Namespace: "k8s.namespace.name", Cluster: "k8s.cluster.name"}
	tests := []struct {
		name  string
		scope tc.Scope
		want  map[string]string
	}{
		{"unrestricted", tc.Unrestricted(), nil},
		{
			"single grant: single-valued conditions only, service never",
			scopeOf([]tc.Cond{cond(tc.StdCluster, "prod-a"), cond(tc.StdNamespace, "shop", "pay"), cond(tc.StdService, "cart")}),
			map[string]string{"k8s.cluster.name": "prod-a"},
		},
		{
			"several grants: only what every grant shares",
			scopeOf(
				[]tc.Cond{cond(tc.StdCluster, "prod-a"), cond(tc.StdNamespace, "shop")},
				[]tc.Cond{cond(tc.StdCluster, "prod-a"), cond(tc.StdNamespace, "pay")},
			),
			map[string]string{"k8s.cluster.name": "prod-a"},
		},
		{
			"several grants with nothing in common",
			scopeOf([]tc.Cond{cond(tc.StdNamespace, "shop")}, []tc.Cond{cond(tc.StdService, "payment")}),
			map[string]string{},
		},
		{"unmapped field is left to the recheck", scopeOf([]tc.Cond{cond(tc.StdHost, "node-1")}), map[string]string{}},
	}
	for _, tt := range tests {
		if got := pushdownTags(tt.scope, m); !reflect.DeepEqual(got, tt.want) {
			t.Errorf("%s: got %v, want %v", tt.name, got, tt.want)
		}
	}
}

func TestSearchParams(t *testing.T) {
	t.Parallel()
	q := &tc.TraceQuery{
		FromMs: 1700000000000, ToMs: 1700000060000, Operation: "GET /cart",
		MinDurationMs: 100, MaxDurationMs: 2500, Status: tc.TraceStatusError,
		Tags: map[string]string{"http.status_code": "500", "tenant.id": `a"b`}, Limit: 20,
	}
	got, ok := searchParams(q, "cart svc", map[string]string{"k8s.namespace.name": "shop"})
	if !ok {
		t.Fatal("searchParams reported a contradiction")
	}
	want := map[string]string{
		"service": "cart svc", "operation": "GET /cart",
		"start": "1700000000000000", "end": "1700000060000000",
		"minDuration": "100ms", "maxDuration": "2500ms", "limit": "20",
		"tags": `{"error":"true","http.status_code":"500","k8s.namespace.name":"shop","tenant.id":"a\"b"}`,
	}
	for k, v := range want {
		if got.Get(k) != v {
			t.Errorf("param %s = %q, want %q", k, got.Get(k), v)
		}
	}
	if len(got) != len(want) {
		t.Errorf("params = %v", got)
	}

	// 最少的条件：不带 tags / operation / 时长。
	got, _ = searchParams(&tc.TraceQuery{FromMs: 1, ToMs: 2, Limit: 5}, "cart", nil)
	if got.Encode() != "end=2000&limit=5&service=cart&start=1000" {
		t.Errorf("minimal params = %s", got.Encode())
	}

	// 用户的 tag 与范围下推的 tag 矛盾、或与「仅错误」矛盾：结果必为空。
	if _, ok := searchParams(&tc.TraceQuery{Tags: map[string]string{"k8s.namespace.name": "pay"}}, "cart", map[string]string{"k8s.namespace.name": "shop"}); ok {
		t.Error("conflicting scope tag should be reported")
	}
	if _, ok := searchParams(&tc.TraceQuery{Status: tc.TraceStatusError, Tags: map[string]string{"error": "false"}}, "cart", nil); ok {
		t.Error("error=false with errors-only should be reported")
	}
}
