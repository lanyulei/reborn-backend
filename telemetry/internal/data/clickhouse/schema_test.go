package clickhouse

import (
	"strings"
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

func TestIdentifiers(t *testing.T) {
	t.Parallel()
	for _, s := range []string{"otel", "otel_logs", "_t1", "A9"} {
		if q, ok := quoteName(s); !ok || q != "`"+s+"`" {
			t.Errorf("quoteName(%q) = %q, %v", s, q, ok)
		}
	}
	for _, s := range []string{"", "1abc", "a.b", "a-b", "a b", "a`b", "a;b", `a\b`, "a'b", "库", strings.Repeat("a", 129)} {
		if _, ok := quoteName(s); ok {
			t.Errorf("quoteName(%q) accepted", s)
		}
	}
	for _, s := range []string{"Body", "k8s.pod.name", "@timestamp", "a-b/c"} {
		if q, ok := quoteColumn(s); !ok || q != "`"+s+"`" {
			t.Errorf("quoteColumn(%q) = %q, %v", s, q, ok)
		}
	}
	for _, s := range []string{"", "a`b", `a\b`, "a b", "a'b", `a"b`, "a\nb", "a)b", "a]b", "列"} {
		if _, ok := quoteColumn(s); ok {
			t.Errorf("quoteColumn(%q) accepted", s)
		}
	}
}

func TestClassifyType(t *testing.T) {
	t.Parallel()
	cases := []struct {
		typ   string
		kind  colKind
		scale int
	}{
		{"String", colString, -1},
		{"LowCardinality(String)", colString, -1},
		{"Nullable(String)", colOther, -1},
		{"Map(String, String)", colMap, -1},
		{"Map(LowCardinality(String), String)", colMap, -1},
		{"Map(String, Int64)", colOther, -1},
		{"Map(String, Array(String))", colOther, -1},
		{"DateTime", colOther, 0},
		{"DateTime('Asia/Shanghai')", colOther, 0},
		{"DateTime64(3)", colOther, 3},
		{"DateTime64(9, 'UTC')", colOther, 9},
		{"Nullable(DateTime64(3))", colOther, -1},
		{"Int64", colOther, -1},
	}
	for _, c := range cases {
		if k, s := classifyType(c.typ); k != c.kind || s != c.scale {
			t.Errorf("classifyType(%q) = %v, %d; want %v, %d", c.typ, k, s, c.kind, c.scale)
		}
	}
}

func TestBuildTable(t *testing.T) {
	t.Parallel()
	otel := otelTable(t)
	if otel.from != "`otel`.`otel_logs`" || otel.time.name != "Timestamp" || otel.partTime == nil ||
		otel.attrs.name != "LogAttributes" || otel.resource.name != "ResourceAttributes" {
		t.Fatalf("otel table = %+v", otel)
	}
	// 名字不合字符集的列与 ALIAS 列不可见，也不进次序键。
	if otel.byName["bad`name"] != nil || otel.byName["Computed"] != nil || strings.Contains(otel.hash, "bad") {
		t.Fatalf("invisible columns leaked: %s", otel.hash)
	}
	want := map[string]string{
		tc.StdLevel: "SeverityText", tc.StdMessage: "Body", tc.StdService: "ServiceName", tc.StdTraceID: "TraceId",
		tc.StdCluster: "ResourceAttributes.k8s.cluster.name", tc.StdNamespace: "ResourceAttributes.k8s.namespace.name",
		tc.StdPod: "ResourceAttributes.k8s.pod.name", tc.StdHost: "ResourceAttributes.host.name",
	}
	for k, name := range want {
		if ref, ok := otel.std[k]; !ok || ref.name() != name {
			t.Errorf("otel std[%s] = %q, %v; want %q", k, ref.name(), ok, name)
		}
	}
	if otel.stdOf("ResourceAttributes.k8s.pod.name") != tc.StdPod || otel.stdOf("Timestamp") != tc.StdTime || otel.stdOf("SpanId") != "" {
		t.Error("stdOf mismatch")
	}

	custom := customTable(t)
	if ns := custom.std[tc.StdNamespace]; !ns.isKey || ns.col.name != "attrs" || ns.key != "k8s.ns" || custom.partTime != nil {
		t.Fatalf("custom namespace = %+v", ns)
	}
	// 标准字段键只认映射：没映射 host 时，同名的列不顶替。
	bare, _, err := buildTable(&tc.ClickHouseSpec{Database: "d", Table: "t", Schema: tc.CHSchemaCustom}, tc.Mapping{Time: "ts"},
		[]colInfo{{Name: "ts", Type: "DateTime"}, {Name: "host", Type: "String"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := bare.resolve(tc.StdHost); ok {
		t.Error("unmapped std key resolved to a same-named column")
	}
	if _, ok := bare.resolve("no_such"); ok {
		t.Error("unknown field resolved without any Map column")
	}

	// 配置对不上的各种情况。
	bad := []struct {
		spec *tc.ClickHouseSpec
		m    tc.Mapping
		cols []colInfo
	}{
		{nil, tc.Mapping{}, otelColumns()},
		{&tc.ClickHouseSpec{Database: "a`; DROP TABLE x; --", Table: "t"}, tc.Mapping{}, otelColumns()},
		{&tc.ClickHouseSpec{Database: "d", Table: "system.columns"}, tc.Mapping{}, otelColumns()},
		{&tc.ClickHouseSpec{Database: "d", Table: "t", Schema: "weird"}, tc.Mapping{}, otelColumns()},
		{&tc.ClickHouseSpec{Database: "d", Table: "t"}, tc.Mapping{}, nil},
		{&tc.ClickHouseSpec{Database: "d", Table: "t", Schema: tc.CHSchemaCustom}, tc.Mapping{}, otelColumns()},
		{&tc.ClickHouseSpec{Database: "d", Table: "t", Schema: tc.CHSchemaCustom}, tc.Mapping{Time: "Body"}, otelColumns()},
		{&tc.ClickHouseSpec{Database: "d", Table: "t", Schema: tc.CHSchemaCustom, AttrsColumn: "Body"}, tc.Mapping{Time: "Timestamp"}, otelColumns()},
	}
	for i, c := range bad {
		if _, _, err := buildTable(c.spec, c.m, c.cols); tc.ReasonOf(err) != tc.ReasonDatasourceUnreachable {
			t.Errorf("bad config #%d: err = %v", i, err)
		}
	}
	// 映射填了但找不到落点：报给连接测试，查询时按未映射处理。
	_, unresolved, err := buildTable(&tc.ClickHouseSpec{Database: "d", Table: "t", Schema: tc.CHSchemaCustom},
		tc.Mapping{Time: "ts", Pod: "podname"}, []colInfo{{Name: "ts", Type: "DateTime"}})
	if err != nil || len(unresolved) != 1 || unresolved[0] != tc.StdPod {
		t.Errorf("unresolved = %v, %v", unresolved, err)
	}
}
