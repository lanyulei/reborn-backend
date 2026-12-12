package tempo

import (
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data/tracekit"
)

func TestNormalizeID(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		"":                                 "",
		"7a6a9b8a248323fa":                 "7a6a9b8a248323fa",                 // 十六进制 span id
		"7A6A9B8A248323FA":                 "7a6a9b8a248323fa",                 // 大写
		"1a151a5538ff969f4f844c6af0321302": "1a151a5538ff969f4f844c6af0321302", // 十六进制 trace id
		"emqbiiSDI/o=":                     "7a6a9b8a248323fa",                 // base64 span id
		"GhUaVTj/lp9PhExq8DITAg==":         "1a151a5538ff969f4f844c6af0321302", // base64 trace id
		"AAAAAAAAAAA=":                     "",                                 // 全零 = 没有父 span
		"0000000000000000":                 "",
		"abc":                              "abc", // 不是合法 base64 的短十六进制
		"not an id!":                       "",
	} {
		if got := normalizeID(in); got != want {
			t.Errorf("normalizeID(%q) = %q, want %q", in, got, want)
		}
	}
	for in, want := range map[string]string{
		"1a151a5538ff969f4f844c6af0321302":  "1a151a5538ff969f4f844c6af0321302",
		"A151a5538ff969f4f844c6af0321302":   "0a151a5538ff969f4f844c6af0321302", // Tempo 省掉了前导零
		"abc":                               "00000000000000000000000000000abc",
		"":                                  "",
		"xyz":                               "",
		"1a151a5538ff969f4f844c6af03213020": "",
	} {
		if got := normalizeTraceID(in); got != want {
			t.Errorf("normalizeTraceID(%q) = %q, want %q", in, got, want)
		}
	}
}

// testdata/trace_v1.json、trace_v2.json 是 Tempo 2.6.1 对同一条链路的真实响应（/api/traces/{id} 的 batches 形态
// 与 /api/v2/traces/{id} 的 trace.resourceSpans 形态；ID 是 base64）。
func TestDecodeTraceFixtures(t *testing.T) {
	t.Parallel()
	var decoded [][]tc.Span
	for _, name := range []string{"testdata/trace_v1.json", "testdata/trace_v2.json"} {
		raw, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		spans, _, err := decodeTrace(raw)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if len(spans) != 7 {
			t.Fatalf("%s: %d spans, want 7", name, len(spans))
		}
		decoded = append(decoded, spans)
	}
	if !reflect.DeepEqual(decoded[0], decoded[1]) {
		t.Fatal("the two envelope shapes decode differently")
	}
	byID := map[string]tc.Span{}
	for _, sp := range decoded[0] {
		byID[sp.SpanID] = sp
	}
	pay := byID["7a6a9b8a248323fa"]
	want := tc.Span{
		SpanID: "7a6a9b8a248323fa", ParentSpanID: "8a70aff628f4be82", Service: "payment", Operation: "Charge",
		StartNs: "1797064889037482000", DurationNs: "90000000", Error: true, Kind: "server",
		Attributes: map[string]string{"rpc.system": "grpc", "payment.amount": "108", "otel.status_description": "card declined"},
		Resource: map[string]string{
			"service.name": "payment", "host.name": "node-prod-a-1", "k8s.cluster.name": "prod-a",
			"k8s.namespace.name": "pay", "k8s.pod.name": "payment-7d9f8-x2k4q",
		},
		Events: []tc.SpanEvent{{
			TsNs: "1797064889102482000", Name: "exception",
			Attributes: map[string]string{"exception.type": "CardDeclined", "exception.message": "card declined by issuer"},
		}},
	}
	if !reflect.DeepEqual(pay, want) {
		t.Fatalf("payment span =\n%+v\nwant\n%+v", pay, want)
	}
	root := byID["fa9381b2aa5e44fc"]
	if root.ParentSpanID != "" || root.Service != "frontend" || root.Operation != "GET /checkout" || root.Error ||
		root.DurationNs != "300000000" || root.Attributes["http.status_code"] != "500" {
		t.Fatalf("root span = %+v", root)
	}
	sum := tracekit.Summarize("1a151a5538ff969f4f844c6af0321302", decoded[0])
	if sum.RootService != "frontend" || sum.SpanCount != 7 || sum.ErrorCount != 2 || sum.DurationNs != "300000000" {
		t.Fatalf("summary = %+v", sum)
	}
}

// OTLP 规范的 JSON 形态：十六进制 ID、数字枚举、数字形态的时间戳与整数、旧的 instrumentationLibrarySpans，
// resource 排在 span 之后，各种属性值类型。
func TestDecodeTraceSpecShape(t *testing.T) {
	t.Parallel()
	raw := `{"resourceSpans":[{
	  "instrumentationLibrarySpans":[{"spans":[{
	    "traceId":"1A151A5538FF969F4F844C6AF0321302","spanId":"7A6A9B8A248323FA","parentSpanId":"",
	    "name":"op","kind":3,"startTimeUnixNano":1797064889037482001,"endTimeUnixNano":"1797064889037482011",
	    "attributes":[
	      {"key":"s","value":{"stringValue":""}},
	      {"key":"i","value":{"intValue":9007199254740993}},
	      {"key":"d","value":{"doubleValue":1.5}},
	      {"key":"b","value":{"boolValue":false}},
	      {"key":"arr","value":{"arrayValue":{"values":[{"stringValue":"x"},{"intValue":"2"},{"boolValue":true}]}}},
	      {"key":"kv","value":{"kvlistValue":{"values":[{"key":"k","value":{"stringValue":"v"}}]}}},
	      {"key":"none","value":{}}
	    ],
	    "status":{"code":2}
	  }]}],
	  "resource":{"attributes":[{"key":"service.name","value":{"stringValue":"late"}}]}
	}]}`
	spans, _, err := decodeTrace([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	want := []tc.Span{{
		SpanID: "7a6a9b8a248323fa", Service: "late", Operation: "op",
		StartNs: "1797064889037482001", DurationNs: "10", Error: true, Kind: "client",
		Attributes: map[string]string{"s": "", "i": "9007199254740993", "d": "1.5", "b": "false", "arr": `["x",2,true]`, "kv": `{"k":"v"}`, "none": ""},
		Resource:   map[string]string{"service.name": "late"},
	}}
	if !reflect.DeepEqual(spans, want) {
		t.Fatalf("spans =\n%+v\nwant\n%+v", spans, want)
	}
}

func TestDecodeTraceCapsSpansAndEmpty(t *testing.T) {
	t.Parallel()
	var b strings.Builder
	b.WriteString(`{"trace":{"resourceSpans":[`)
	// 两个批次，合起来超过上限：上限按整条链路算，后面批次的 span 被跳过。
	for batch := range 2 {
		if batch > 0 {
			b.WriteByte(',')
		}
		b.WriteString(`{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"svc` + strconv.Itoa(batch) + `"}}]},"scopeSpans":[{"spans":[`)
		for i := range tracekit.MaxDecodeSpans - 10 {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(`{"spanId":"emqbiiSDI/o=","name":"op","startTimeUnixNano":"1","endTimeUnixNano":"2"}`)
		}
		b.WriteString(`]}]}`)
	}
	b.WriteString(`]},"status":"COMPLETE"}`)
	spans, truncated, err := decodeTrace([]byte(b.String()))
	if err != nil {
		t.Fatal(err)
	}
	if len(spans) != tc.MaxTraceSpans || spans[0].Service != "svc0" || spans[len(spans)-1].Service != "svc1" {
		t.Fatalf("%d spans, first %q, last %q", len(spans), spans[0].Service, spans[len(spans)-1].Service)
	}
	if !truncated {
		t.Fatal("skipped spans must be reported as truncated")
	}

	// v2 接口对不存在的链路返回空的 trace；没超上限的不算截断。
	if spans, truncated, err := decodeTrace([]byte(`{"trace":{}}`)); err != nil || len(spans) != 0 || truncated {
		t.Fatalf("empty trace: %v, %v, %v", spans, truncated, err)
	}
	for _, raw := range []string{``, `[]`, `{"batches":{}}`, `{"batches":[{"scopeSpans":[{"spans":[{"name":1}]}]}]}`} {
		if _, _, err := decodeTrace([]byte(raw)); tc.ReasonOf(err) != tc.ReasonDatasourceUnreachable {
			t.Errorf("decodeTrace(%q) error = %v", raw, err)
		}
	}
}

// testdata/search.json 是 Tempo 2.6.1 的 /api/search 真实响应（带 select(…) 的一条命中）。
func TestDecodeSearch(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile("testdata/search.json")
	if err != nil {
		t.Fatal(err)
	}
	m := tc.Mapping{Namespace: "k8s.namespace.name", Cluster: "k8s.cluster.name"}

	hits, err := decodeSearch(raw, tc.Unrestricted(), m)
	if err != nil || len(hits) != 1 {
		t.Fatalf("hits = %v, %v", hits, err)
	}
	wantSum := tc.TraceSummary{
		TraceID: "1a151a5538ff969f4f844c6af0321302", RootService: "frontend", RootOperation: "GET /checkout",
		StartNs: "1797064889012482000", DurationNs: "300000000", SpanCount: 7, ErrorCount: 2,
		Services: []tc.ServiceCount{
			{Name: "checkout", SpanCount: 3},
			{Name: "frontend", SpanCount: 2},
			{Name: "inventory", SpanCount: 1},
			{Name: "payment", SpanCount: 1},
		},
	}
	if !reflect.DeepEqual(hits[0].Summary, wantSum) || hits[0].SpanStd != nil {
		t.Fatalf("hit = %+v, want summary %+v and no SpanStd", hits[0], wantSum)
	}

	// 范围受限：命中 span 的标准字段取自 select(…) 带回的属性。
	scope := tc.Scope{Grants: []tc.Grant{{Conds: []tc.Cond{{Field: tc.StdNamespace, Values: []string{"pay"}}}}}}
	hits, err = decodeSearch(raw, scope, m)
	if err != nil {
		t.Fatal(err)
	}
	wantStd := []map[string]string{{tc.StdService: "payment", tc.StdNamespace: "pay", tc.StdCluster: "prod-a"}}
	if !reflect.DeepEqual(hits[0].SpanStd, wantStd) {
		t.Fatalf("SpanStd = %v, want %v", hits[0].SpanStd, wantStd)
	}
}

func TestConvertHitEdges(t *testing.T) {
	t.Parallel()
	str := func(s string) anyValue { return anyValue{StringValue: &s} }
	m := tc.Mapping{Namespace: "k8s.namespace.name"}
	scope := tc.Scope{Grants: []tc.Grant{{Conds: []tc.Cond{{Field: tc.StdNamespace, Values: []string{"shop"}}}}}}

	// 旧版本：只有 spanSet、没有 serviceStats；根 span 未到；trace id 省了前导零。
	st := &searchTrace{
		TraceID: "abc", RootServiceName: rootPending, RootTraceName: "x", Start: "5", DurationMs: "2",
		SpanSet: &searchSpanSet{Matched: 4, Spans: []searchSpan{{Attributes: []keyValue{
			{Key: "service.name", Value: str("cart")},
			// 同一个键两个不同的值：无法确定哪个是资源属性，按缺失处理。
			{Key: "k8s.namespace.name", Value: str("shop")},
			{Key: "k8s.namespace.name", Value: str("pay")},
		}}}},
	}
	hit, ok := convertHit(st, scope, m)
	want := tc.TraceSummary{TraceID: "00000000000000000000000000000abc", StartNs: "5", DurationNs: "2000000", SpanCount: 4}
	if !ok || !reflect.DeepEqual(hit.Summary, want) {
		t.Fatalf("summary = %+v, %v", hit.Summary, ok)
	}
	if !reflect.DeepEqual(hit.SpanStd, []map[string]string{{tc.StdService: "cart"}}) || scope.Allows(hit.SpanStd[0]) {
		t.Fatalf("conflicting attribute must not satisfy the scope: %v", hit.SpanStd)
	}
	if _, ok := convertHit(&searchTrace{TraceID: "not-hex"}, scope, m); ok {
		t.Fatal("a hit without a usable trace id should be dropped")
	}
}
