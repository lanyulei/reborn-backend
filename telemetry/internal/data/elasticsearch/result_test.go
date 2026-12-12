package elasticsearch

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

func decodeHit(t *testing.T, s string) hit {
	t.Helper()
	var h hit
	dec := json.NewDecoder(bytes.NewReader([]byte(s)))
	dec.UseNumber()
	if err := dec.Decode(&h); err != nil {
		t.Fatal(err)
	}
	return h
}

func TestBuildRow(t *testing.T) {
	t.Parallel()
	h := decodeHit(t, `{"_index":"logs-1","_id":"abc/1","sort":[1797069600123,"logs-1",42],"_source":{
		"@timestamp":"2026-12-12T10:00:00.123456789Z","level":"error","message":"boom","cluster":"prod",
		"kubernetes":{"namespace":"pay","labels":{"app":"api"},"empty":{}},"pod":"api-0","trace_id":"abcd",
		"tags":["a",1,{"k":true}],"status":503,"big":12345678901234567890,"ratio":0.25,"ok":false,"gone":null,
		"dotted.key":"v"}}`)
	k, err := keyOf(h)
	if err != nil || k != (sortKey{T: "1797069600123", I: "logs-1", Q: 42}) {
		t.Fatalf("keyOf = %+v, %v", k, err)
	}
	row := buildRow(testMapping, h, k, false)
	wantStd := map[string]string{tc.StdLevel: "error", tc.StdCluster: "prod", tc.StdNamespace: "pay", tc.StdPod: "api-0", tc.StdTraceID: "abcd"}
	// 消息与时间不进 Fields / Std；嵌套对象摊平成点号路径，数组转 JSON 字符串，大整数不丢精度，null 与空对象不出现。
	wantFields := map[string]string{
		"level": "error", "cluster": "prod", "kubernetes.namespace": "pay", "kubernetes.labels.app": "api", "pod": "api-0",
		"trace_id": "abcd", "tags": `["a",1,{"k":true}]`, "status": "503", "big": "12345678901234567890", "ratio": "0.25",
		"ok": "false", "dotted.key": "v",
	}
	if row.ID != "logs-1/abc/1" || row.TsNs != "1797069600123456789" || row.Level != "error" || row.Message != "boom" {
		t.Errorf("row = %+v", row)
	}
	if !reflect.DeepEqual(row.Std, wantStd) {
		t.Errorf("std = %v", row.Std)
	}
	if !reflect.DeepEqual(row.Fields, wantFields) {
		t.Errorf("fields = %v", row.Fields)
	}
	ck, err := decodeContextKey(row.ContextKey)
	if err != nil || ck.sortKey != k || len(ck.Source) != 3 {
		t.Errorf("context key = %+v, %v", ck, err)
	}
	// 排序值形态不对：按后端异常处理。
	for _, s := range []string{
		`{"sort":[1,"i"]}`, `{"sort":["x","i",1]}`, `{"sort":[1,2,3]}`, `{"sort":[1.5,"i",1]}`, `{"sort":[1,"i",-2]}`, `{}`,
	} {
		if _, err := keyOf(decodeHit(t, s)); tc.ReasonOf(err) != tc.ReasonDatasourceUnreachable {
			t.Errorf("keyOf(%s) = %v", s, err)
		}
	}
}

func TestTsNanos(t *testing.T) {
	t.Parallel()
	cases := []struct {
		raw, sortT string
		nanos      bool
		want       string
	}{
		{"2026-12-12T10:00:00Z", "0", false, "1797069600000000000"},
		{"2026-12-12T10:00:00.123456789Z", "0", false, "1797069600123456789"},
		{"2026-12-12T18:00:00.5+08:00", "0", false, "1797069600500000000"},
		{"2026-12-12T18:00:00.500+0800", "0", false, "1797069600500000000"},
		{"2026-12-12T10:00:00.25", "0", false, "1797069600250000000"},
		{"2026-12-12 10:00:00", "0", false, "1797069600000000000"},
		{"1797069600", "0", false, "1797069600000000000"},          // epoch 秒
		{"1797069600123", "0", false, "1797069600123000000"},       // epoch 毫秒
		{"1797069600123456", "0", false, "1797069600123456000"},    // epoch 微秒
		{"1797069600123456789", "0", false, "1797069600123456789"}, // epoch 纳秒
		// 解析不了的原值：用排序值（date 是毫秒，date_nanos 是纳秒）。
		{"12/Dec/2026:10:00:00 +0000", "1797069600123", false, "1797069600123000000"},
		{"", "1797069600123456789", true, "1797069600123456789"},
		{`["a"]`, "x", false, "0"},
	}
	for _, c := range cases {
		if got := tsNanos(c.raw, c.sortT, c.nanos); got != c.want {
			t.Errorf("tsNanos(%q, %q, %v) = %s, want %s", c.raw, c.sortT, c.nanos, got, c.want)
		}
	}
}

func TestErrorReason(t *testing.T) {
	t.Parallel()
	body := []byte(`{"error":{"root_cause":[{"type":"query_shard_exception","reason":"Failed to parse query [(a OR]"}],"type":"search_phase_execution_exception","reason":"all shards failed"},"status":400}`)
	err := statusError(400, body)
	if tc.ReasonOf(err) != tc.ReasonQueryInvalid || err.Error() != "TELEMETRY_QUERY_INVALID: datasource rejected the query: Failed to parse query [(a OR]" {
		t.Errorf("400 = %v", err)
	}
	long := bytes.Repeat([]byte("错"), 400)
	if got := errorReason([]byte(`{"error":{"reason":"` + string(long) + `"}}`)); len(got) > clipBytes+len("…") || got[len(got)-len("…"):] != "…" {
		t.Errorf("long reason not clipped: %d bytes", len(got))
	}
	for status, want := range map[int]string{
		400: tc.ReasonQueryInvalid, 401: tc.ReasonDatasourceUnreachable, 404: tc.ReasonDatasourceUnreachable,
		429: tc.ReasonBusy, 504: tc.ReasonQueryTimeout, 500: tc.ReasonDatasourceUnreachable,
	} {
		if got := tc.ReasonOf(statusError(status, []byte(`<html>proxy</html>`))); got != want {
			t.Errorf("status %d = %s, want %s", status, got, want)
		}
	}
}
