package elasticsearch

import (
	"encoding/json"
	"reflect"
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

func TestHistogramBuckets(t *testing.T) {
	t.Parallel()
	raw := `{"buckets":[
		{"key":60000,"doc_count":5,"lv":{"buckets":[{"key":"error","doc_count":2},{"key":"info","doc_count":3}]}},
		{"key":180000,"doc_count":1,"lv":{"buckets":[{"key":3,"doc_count":1}]}}]}`
	buckets, err := histogramBuckets(json.RawMessage(raw))
	if err != nil {
		t.Fatal(err)
	}
	// 桶起点对齐到桶宽的整数倍（第一个桶早于 from），空桶补 0，[from, to) 的最后一个桶包含 to-1。
	got := fillBuckets(70000, 240000, 60000, buckets)
	want := []tc.HistogramBucket{
		{TsMs: 60000, Total: 5, ByLevel: map[string]int64{"error": 2, "info": 3}},
		{TsMs: 120000},
		{TsMs: 180000, Total: 1, ByLevel: map[string]int64{"3": 1}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("buckets = %+v", got)
	}
	if got := fillBuckets(60000, 240001, 60000, nil); len(got) != 4 || got[0].TsMs != 60000 || got[3].TsMs != 240000 {
		t.Errorf("aligned from / ragged to = %+v", got)
	}
	// 没有聚合结果（索引模式匹配不到索引）：全是空桶。
	if empty, err := histogramBuckets(nil); err != nil || len(fillBuckets(0, 3000, 1000, empty)) != 3 {
		t.Errorf("empty agg: %v", err)
	}
	ps := &parts{filter: []any{timeRange("@timestamp", 1000, 2000)}}
	wantJSON(t, "body", histogramBody(ps, "@timestamp", 30000, "level.keyword"), `{"size":0,"track_total_hits":false,
		"query":{"bool":{"filter":[`+rangeJSON+`]}},
		"aggs":{"h":{"date_histogram":{"field":"@timestamp","fixed_interval":"30000ms","min_doc_count":1},
			"aggs":{"lv":{"terms":{"field":"level.keyword","size":20}}}}}}`)
	// terms 桶的键：字符串、数字，或带 key_as_string 的日期。
	var agg termsAgg
	if err := decodeAgg(json.RawMessage(`{"buckets":[{"key":"a","doc_count":3},{"key":404,"doc_count":2},{"key":1700000000000,"key_as_string":"2023-11-14","doc_count":1}]}`), &agg); err != nil {
		t.Fatal(err)
	}
	if want := []tc.FieldValue{{Value: "a", Count: 3}, {Value: "404", Count: 2}, {Value: "2023-11-14", Count: 1}}; !reflect.DeepEqual(agg.values(), want) {
		t.Errorf("terms values = %+v", agg.values())
	}
}

func TestListFields(t *testing.T) {
	t.Parallel()
	var resp capsResponse
	raw := `{"fields":{
		"_id":{"_id":{"type":"_id","metadata_field":true}},
		"_custom":{"keyword":{"type":"keyword"}},
		"@timestamp":{"date":{"type":"date"}},
		"kubernetes":{"object":{"type":"object"}},
		"kubernetes.namespace":{"text":{"type":"text"}},
		"kubernetes.namespace.keyword":{"keyword":{"type":"keyword"}},
		"message":{"text":{"type":"text"}},
		"status":{"long":{"type":"long","indices":["a"]},"keyword":{"type":"keyword","indices":["b"]}},
		"app":{"keyword":{"type":"keyword"}}}}`
	if err := json.Unmarshal([]byte(raw), &resp); err != nil {
		t.Fatal(err)
	}
	got := listFields(&resp, testMapping)
	want := []tc.FieldInfo{
		{Name: "@timestamp", Type: "date", Std: tc.StdTime},
		{Name: "kubernetes.namespace", Type: "text", Std: tc.StdNamespace},
		{Name: "message", Type: "text", Std: tc.StdMessage},
		{Name: "app", Type: "keyword"},
		{Name: "status", Type: "keyword,long"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("fields = %+v", got)
	}
	// 字段类型的落点判定。
	v := resp.view()
	if f, ok := v.aggField("kubernetes.namespace"); !ok || f != "kubernetes.namespace.keyword" {
		t.Errorf("aggField(text+keyword) = %q, %v", f, ok)
	}
	if _, ok := v.aggField("message"); ok {
		t.Error("aggField(text only) should be unsupported")
	}
	if _, ok := testCaps.aggField("mixed"); ok {
		t.Error("aggField(text in some indices, keyword in others) should be unsupported")
	}
	if got := v.exact("status"); !reflect.DeepEqual(got, []target{{field: "status"}}) {
		t.Errorf("exact(status) = %+v", got)
	}
	if got := v.exact("message"); len(got) != 0 {
		t.Errorf("exact(text only) = %+v", got)
	}
}
