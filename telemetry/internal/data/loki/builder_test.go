package loki

import (
	"strings"
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

var (
	testMapping = tc.Mapping{Level: "level", Service: "app", Cluster: "cluster", Namespace: "namespace", Pod: "pod", TraceID: "trace_id"}
	testLabels  = map[string]bool{"app": true, "cluster": true, "namespace": true, "pod": true, "level": true, "service_name": true}
)

func testSpec(parser string) *tc.DatasourceSpec {
	return &tc.DatasourceSpec{Mapping: testMapping, Loki: &tc.LokiSpec{Parser: parser}}
}

func flt(field, op string, values ...string) tc.Filter {
	return tc.Filter{Field: field, Op: op, Values: values}
}

func TestBuildQuery(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		parser  string
		labels  map[string]bool
		filters []tc.Filter
		keyword string
		scope   []matcher
		want    string
	}{
		{
			"std label + keyword escaping", "json", testLabels,
			[]tc.Filter{flt("namespace", tc.OpEq, "prod")},
			"say \"hi\"\n`x`\\", nil,
			`{namespace="prod"} |= "say \"hi\"\n` + "`x`" + `\\" | json`,
		},
		{
			"in / not_in are regex-escaped", "none", testLabels,
			[]tc.Filter{flt("service", tc.OpIn, "a.b", "c|d"), flt("pod", tc.OpNotIn, "p(1)", "p2")},
			"", nil,
			`{app=~"a\\.b|c\\|d", pod!~"p\\(1\\)|p2"}`,
		},
		{
			"value cannot break out of the literal", "none", testLabels,
			[]tc.Filter{flt("app", tc.OpEq, `x"} or {namespace="kube-system`)},
			"", nil,
			`{app="x\"} or {namespace=\"kube-system"}`,
		},
		{
			"contains / regex / exists on labels", "none", testLabels,
			[]tc.Filter{flt("pod", tc.OpContains, "a.b"), flt("app", tc.OpRegex, "api-.*"), flt("cluster", tc.OpExists), flt("namespace", tc.OpNotExists)},
			"", nil,
			`{pod=~".*a\\.b.*", app=~"api-.*", cluster=~".+", namespace=""}`,
		},
		{
			"no positive matcher → fallback on a mapped label", "none", testLabels,
			[]tc.Filter{flt("namespace", tc.OpNe, "prod")},
			"", nil,
			`{namespace!="prod", app=~".+"}`,
		},
		{
			"scope matcher counts as positive", "none", testLabels, nil, "",
			[]matcher{{"namespace", "=", "a"}},
			`{namespace="a"}`,
		},
		{
			"no label condition at all", "none",
			map[string]bool{"job": true, "service_name": true},
			nil, "x", nil,
			`{service_name=~".+"} |= "x"`,
		},
		{
			"parsed field goes after the parser", "json", testLabels,
			[]tc.Filter{flt("trace_id", tc.OpEq, "abc"), flt("http.status", tc.OpIn, "500", "502"), flt("user", tc.OpExists)},
			"", nil,
			`{app=~".+"} | json | trace_id="abc" | http_status=~"500|502" | user!=""`,
		},
		{
			"logfmt + contains on a parsed field", "logfmt", testLabels,
			[]tc.Filter{flt("msg", tc.OpContains, "a+b")},
			"", nil,
			`{app=~".+"} | logfmt | msg=~"(?s).*a\\+b.*"`,
		},
		{
			"parser none: mapped non-label field is structured metadata", "none", testLabels,
			[]tc.Filter{flt("trace_id", tc.OpEq, "abc")},
			"", nil,
			`{app=~".+"} | trace_id="abc"`,
		},
		{
			"level is a stream label", "json", testLabels,
			[]tc.Filter{flt("level", tc.OpIn, "error", "warn")},
			"", nil,
			`{level=~"error|warn"} | json`,
		},
		{
			"level not a label, parser none → detected_level", "none",
			map[string]bool{"app": true},
			[]tc.Filter{flt("level", tc.OpEq, "error")},
			"", nil,
			`{app=~".+"} | detected_level="error"`,
		},
		{
			"level not a label, parser json → parsed field", "json",
			map[string]bool{"app": true},
			[]tc.Filter{flt("level", tc.OpEq, "error")},
			"", nil,
			`{app=~".+"} | json | level="error"`,
		},
		{
			"detected_level by name needs no parser", "json", testLabels,
			[]tc.Filter{flt("detected_level", tc.OpNe, "debug")},
			"", nil,
			`{app=~".+"} | detected_level!="debug" | json`,
		},
		{
			"message filters are line filters", "none", testLabels,
			[]tc.Filter{flt("message", tc.OpNotContains, "health"), flt("message", tc.OpRegex, `time=\d+`)},
			"", nil,
			`{app=~".+"} != "health" |~ "time=\\d+"`,
		},
	}
	for _, c := range cases {
		spec := testSpec(c.parser)
		q := &tc.LogQuery{Filters: c.filters, Keyword: c.keyword}
		src, err := newSource(spec, c.labels, q)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if got := src.logExpr(plan{matchers: c.scope}, true); got != c.want {
			t.Fatalf("%s:\n got %s\nwant %s", c.name, got, c.want)
		}
		// 生成的文本必须能过本包自己的原生查询校验（同一套词法）：等于验证了转义没有破口。
		if _, err := compileNative(c.want); err != nil {
			t.Fatalf("%s: generated query does not scan: %v", c.name, err)
		}
	}

	bad := []struct {
		parser string
		f      tc.Filter
		reason string
	}{
		{"none", flt("user", tc.OpEq, "u1"), tc.ReasonUnsupported},         // 没有解析器，又不是标签
		{"none", flt("http.status", tc.OpEq, "500"), tc.ReasonUnsupported}, // 同上（名字还不是合法标签名）
		{"json", flt("app", tc.OpRegex, "a("), tc.ReasonQueryInvalid},      // 正则编译不过
		{"json", flt("host", tc.OpEq, "h1"), tc.ReasonQueryInvalid},        // 标准字段没有映射
		{"json", flt("time", tc.OpEq, "1"), tc.ReasonQueryInvalid},
		{"json", flt("message", tc.OpEq, "x"), tc.ReasonUnsupported},
	}
	for _, c := range bad {
		if _, err := buildQuery(testSpec(c.parser), testLabels, []tc.Filter{c.f}, ""); tc.ReasonOf(err) != c.reason {
			t.Fatalf("filter %+v (parser %s) = %v, want %s", c.f, c.parser, err, c.reason)
		}
	}
}

func grant(kv ...string) tc.Grant {
	var g tc.Grant
	for i := 0; i+1 < len(kv); i += 2 {
		g.Conds = append(g.Conds, tc.Cond{Field: kv[i], Values: strings.Split(kv[i+1], ",")})
	}
	return g
}

func TestScopePlans(t *testing.T) {
	t.Parallel()
	scopes := func(plans []plan) []string {
		out := make([]string, len(plans))
		for i, p := range plans {
			out[i] = p.scope()
		}
		return out
	}
	single := testSpec("none")
	single.Mapping.Cluster = ""
	single.K8sCluster = "c1"
	dotted := testSpec("none")
	dotted.Mapping.Namespace = "k8s.namespace.name"

	cases := []struct {
		name   string
		spec   *tc.DatasourceSpec
		grants []tc.Grant
		want   []string
	}{
		{"single grant", testSpec("none"), []tc.Grant{grant("cluster", "c1", "namespace", "a,b")}, []string{`cluster="c1", namespace=~"a|b"`}},
		{"values are regex-escaped", testSpec("none"), []tc.Grant{grant("namespace", "a.b,c|d")}, []string{`namespace=~"a\\.b|c\\|d"`}},
		{
			"mergeable grants become one query", testSpec("none"),
			[]tc.Grant{grant("cluster", "c1", "namespace", "a"), grant("cluster", "c1", "namespace", "b")},
			[]string{`cluster="c1", namespace=~"a|b"`},
		},
		{
			"unmergeable grants stay separate", testSpec("none"),
			[]tc.Grant{grant("cluster", "c1", "namespace", "a"), grant("cluster", "c2", "namespace", "b"), grant("service", "api")},
			[]string{`app="api"`, `cluster="c1", namespace="a"`, `cluster="c2", namespace="b"`},
		},
		{"unmapped field: the grant matches nothing", testSpec("none"), []tc.Grant{grant("host", "h1"), grant("namespace", "a")}, []string{`namespace="a"`}},
		{"only unenforceable grants: no plan at all", testSpec("none"), []tc.Grant{grant("host", "h1")}, []string{}},
		{"mapping is not a valid label name", dotted, []tc.Grant{grant("namespace", "a")}, []string{}},
		// 单集群数据源（k8s_cluster）省去 cluster 条件是 core 的事，下发的范围里不会有；万一有，适配器不自行换算：
		// 没有映射的 cluster 条件无法强制，那个 Grant 匹配不到任何行（即使取值正是配置的集群）。
		{"single-cluster datasource: scope as core sends it", single, []tc.Grant{grant("namespace", "a")}, []string{`namespace="a"`}},
		{"single-cluster datasource: a cluster condition is not interpreted here", single, []tc.Grant{grant("cluster", "c1", "namespace", "a")}, []string{}},
	}
	for _, c := range cases {
		// 适配器收到的是用例层规整过的范围（biz.Request.Scope）：测试同样先规整。
		scope, err := tc.NormalizeScope(c.grants)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		plans, err := scopePlans(c.spec, scope)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if got := scopes(plans); strings.Join(got, " ;; ") != strings.Join(c.want, " ;; ") || len(got) != len(c.want) {
			t.Fatalf("%s:\n got %q\nwant %q", c.name, got, c.want)
		}
	}
	if plans, err := scopePlans(testSpec("none"), tc.Unrestricted()); err != nil || len(plans) != 1 || plans[0].scope() != "" {
		t.Fatalf("unrestricted = %+v, %v", plans, err)
	}
	var many []tc.Grant
	for _, n := range []string{"1", "2", "3", "4", "5", "6", "7", "8", "9"} {
		many = append(many, grant("cluster", "c"+n, "namespace", "n"+n))
	}
	if _, err := scopePlans(testSpec("none"), tc.Scope{Grants: many}); tc.ReasonOf(err) != tc.ReasonScopeTooComplex {
		t.Fatalf("9 unmergeable grants = %v", err)
	}
}

func TestMakeRow(t *testing.T) {
	t.Parallel()
	labels := map[string]string{"app": "api", "namespace": "prod", "job": "j"}
	meta := entryMeta{
		StructuredMetadata: map[string]string{"detected_level": "error"},
		Parsed:             map[string]string{"cluster": "spoofed", "pod": "p1", "trace_id": "abc", "user": "u1", "__error__": "x"},
	}
	spec := testSpec("json")
	spec.Mapping.Level = "lvl"

	// 不受限：标准字段可以来自解析出的字段。
	r := (&rowMaker{spec: spec}).makeRow(labels, meta, 42, "line")
	if r.log.Std["cluster"] != "spoofed" || r.log.Std["pod"] != "p1" || r.log.Std["trace_id"] != "abc" || r.log.Level != "error" || r.log.TsNs != "42" {
		t.Fatalf("unrestricted row = %+v", r.log)
	}
	if len(r.log.Fields) != 3 || r.log.Fields["user"] != "u1" || r.log.Fields["job"] != "j" || r.log.Fields["detected_level"] != "error" {
		t.Fatalf("fields = %+v", r.log.Fields)
	}
	// 受限：范围字段只认流标签——解析出来的（可被 label_format 伪造的）cluster / pod 不进 Std；trace_id 不是范围字段，照常。
	r = (&rowMaker{spec: spec, restricted: true}).makeRow(labels, meta, 42, "line")
	if _, ok := r.log.Std["cluster"]; ok || r.log.Std["pod"] != "" || r.log.Std["namespace"] != "prod" || r.log.Std["service"] != "api" || r.log.Std["trace_id"] != "abc" {
		t.Fatalf("restricted row std = %+v", r.log.Std)
	}
	// 单集群数据源：适配器不给行补 cluster（范围里本来就没有 cluster 条件，换算只在 core 做）。
	one := testSpec("none")
	one.Mapping.Cluster, one.K8sCluster = "", "c1"
	if r = (&rowMaker{spec: one, restricted: true}).makeRow(labels, meta, 42, "line"); r.log.Std["cluster"] != "" || r.log.Std["namespace"] != "prod" {
		t.Fatalf("single-cluster row std = %+v", r.log.Std)
	}
	// 行标识：同一行稳定，流、时间、内容任一不同就不同。
	fp := fingerprint(labels)
	id := rowID(fp, 42, "line")
	if id != rowID(fingerprint(map[string]string{"job": "j", "namespace": "prod", "app": "api"}), 42, "line") ||
		id == rowID(fp, 43, "line") || id == rowID(fp, 42, "line2") || id == rowID(fingerprint(map[string]string{"app": "api"}), 42, "line") {
		t.Fatal("row id is not a stable function of (stream, ts, line)")
	}
	// 上下文定位键往返；伪造的键被拒绝。
	if got, err := decodeContextKey(contextKey(labels)); err != nil || len(got) != 3 || got["namespace"] != "prod" {
		t.Fatalf("context key round trip = %v, %v", got, err)
	}
	for _, bad := range []string{"", "!!", "e30", "eyJhLWIiOiJ4In0", "WyJhIl0"} { // 空、非 base64、{}、{"a-b":"x"}、["a"]
		if _, err := decodeContextKey(bad); tc.ReasonOf(err) != tc.ReasonQueryInvalid {
			t.Fatalf("decodeContextKey(%q) = %v", bad, err)
		}
	}
}
