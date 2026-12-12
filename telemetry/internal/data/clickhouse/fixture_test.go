package clickhouse

import (
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// otelColumns OpenTelemetry Collector clickhouse exporter 的 otel_logs 表的列。
func otelColumns() []colInfo {
	return []colInfo{
		{Name: "Timestamp", Type: "DateTime64(9)"},
		{Name: "TimestampTime", Type: "DateTime", DefaultKind: "DEFAULT"},
		{Name: "TraceId", Type: "String"},
		{Name: "SpanId", Type: "String"},
		{Name: "TraceFlags", Type: "UInt8"},
		{Name: "SeverityText", Type: "LowCardinality(String)"},
		{Name: "SeverityNumber", Type: "UInt8"},
		{Name: "ServiceName", Type: "LowCardinality(String)"},
		{Name: "Body", Type: "String"},
		{Name: "ResourceAttributes", Type: "Map(LowCardinality(String), String)"},
		{Name: "LogAttributes", Type: "Map(LowCardinality(String), String)"},
		{Name: "bad`name", Type: "String"},
		{Name: "Computed", Type: "String", DefaultKind: "ALIAS"},
	}
}

func otelTable(t *testing.T) *table {
	t.Helper()
	tbl, unresolved, err := buildTable(&tc.ClickHouseSpec{Database: "otel", Table: "otel_logs", Schema: tc.CHSchemaOTel}, tc.Mapping{}, otelColumns())
	if err != nil || len(unresolved) != 0 {
		t.Fatalf("buildTable(otel) = %v, unresolved %v", err, unresolved)
	}
	return tbl
}

// customTable 自建表：namespace 映射到属性 Map 里的键，时间列是毫秒精度。
func customTable(t *testing.T) *table {
	t.Helper()
	spec := &tc.ClickHouseSpec{Database: "logs", Table: "app_logs", Schema: tc.CHSchemaCustom, AttrsColumn: "attrs"}
	m := tc.Mapping{Time: "ts", Level: "lvl", Message: "msg", Service: "app", Cluster: "cluster", Namespace: "k8s.ns", Pod: "pod", Host: "node", TraceID: "trace"}
	cols := []colInfo{
		{Name: "ts", Type: "DateTime64(3, 'UTC')"},
		{Name: "lvl", Type: "LowCardinality(String)"},
		{Name: "msg", Type: "String"},
		{Name: "app", Type: "String"},
		{Name: "cluster", Type: "String"},
		{Name: "pod", Type: "String"},
		{Name: "node", Type: "String"},
		{Name: "trace", Type: "String"},
		{Name: "code", Type: "Int32"},
		{Name: "note", Type: "Nullable(String)"},
		{Name: "attrs", Type: "Map(String, String)"},
	}
	tbl, unresolved, err := buildTable(spec, m, cols)
	if err != nil || len(unresolved) != 0 {
		t.Fatalf("buildTable(custom) = %v, unresolved %v", err, unresolved)
	}
	return tbl
}
