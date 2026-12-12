package jaeger

import (
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data/tracekit"
)

// testdata/traces.json 是 Jaeger 1.64 的 /api/traces 真实响应（一条下单链路：7 个 span、4 个服务）。
func decodeFixture(t *testing.T) (string, []tc.Span) {
	t.Helper()
	raw, err := os.ReadFile("testdata/traces.json")
	if err != nil {
		t.Fatal(err)
	}
	var (
		id    string
		spans []tc.Span
		n     int
	)
	if err := decodeTraces(raw, func(traceID string, s []tc.Span, _ bool) { id, spans, n = traceID, s, n+1 }); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("decoded %d traces, want 1", n)
	}
	return id, spans
}

func TestDecodeTraces(t *testing.T) {
	t.Parallel()
	id, spans := decodeFixture(t)
	if id != "2d3199714fc28599707d99b7e6b9d540" || len(spans) != 7 {
		t.Fatalf("trace %s with %d spans", id, len(spans))
	}
	byID := map[string]tc.Span{}
	for _, sp := range spans {
		byID[sp.SpanID] = sp
	}

	// 出错的 payment span：父子关系、微秒 → 纳秒、错误标记、类型、进程标签 → resource、日志 → 事件。
	pay := byID["69ac98896a31fccb"]
	want := tc.Span{
		SpanID: "69ac98896a31fccb", ParentSpanID: "827bb155c7547f01", Service: "payment", Operation: "Charge",
		StartNs: "1797065249037482000", DurationNs: "90000000", Error: true, Kind: "server",
		Attributes: map[string]string{
			"error": "true", "internal.span.format": "otlp", "otel.scope.name": "seed_traces.py",
			"otel.status_code": "ERROR", "otel.status_description": "card declined",
			"payment.amount": "132", "rpc.system": "grpc", "span.kind": "server",
		},
		Resource: map[string]string{
			"service.name": "payment", "host.name": "node-prod-a-1", "k8s.cluster.name": "prod-a",
			"k8s.namespace.name": "pay", "k8s.pod.name": "payment-7d9f8-x2k4q",
		},
		Events: []tc.SpanEvent{{
			TsNs: "1797065249102482000", Name: "exception",
			Attributes: map[string]string{"exception.message": "card declined by issuer", "exception.type": "CardDeclined"},
		}},
	}
	if !reflect.DeepEqual(pay, want) {
		t.Fatalf("payment span =\n%+v\nwant\n%+v", pay, want)
	}

	root := byID["1d93eff464a1454d"]
	if root.ParentSpanID != "" || root.Service != "frontend" || root.Error || root.Resource["k8s.namespace.name"] != "shop" {
		t.Fatalf("root span = %+v", root)
	}

	// 摘要与各 span 的标准字段由完整 span 算出。
	scope := tc.Scope{Grants: []tc.Grant{{Conds: []tc.Cond{{Field: tc.StdNamespace, Values: []string{"pay"}}}}}}
	hit := tracekit.Hit(id, spans, scope, tc.Mapping{Namespace: "k8s.namespace.name", Cluster: "k8s.cluster.name"})
	wantSum := tc.TraceSummary{
		TraceID: id, RootService: "frontend", RootOperation: "GET /checkout",
		StartNs: "1797065249012482000", DurationNs: "300000000", SpanCount: 7, ErrorCount: 2,
		Services: []tc.ServiceCount{
			{Name: "checkout", SpanCount: 3},
			{Name: "frontend", SpanCount: 2},
			{Name: "inventory", SpanCount: 1},
			{Name: "payment", SpanCount: 1},
		},
	}
	if !reflect.DeepEqual(hit.Summary, wantSum) {
		t.Fatalf("summary = %+v, want %+v", hit.Summary, wantSum)
	}
	inScope := 0
	for _, std := range hit.SpanStd {
		if scope.Allows(std) {
			inScope++
			if std[tc.StdService] != "payment" || std[tc.StdCluster] != "prod-a" {
				t.Fatalf("unexpected in-scope span std %v", std)
			}
		}
	}
	if len(hit.SpanStd) != 7 || inScope != 1 {
		t.Fatalf("SpanStd has %d entries, %d in scope; want 7 and 1", len(hit.SpanStd), inScope)
	}
}

func TestDecodeTracesCapsSpans(t *testing.T) {
	t.Parallel()
	var b strings.Builder
	b.WriteString(`{"data":[{"traceID":"AB12","spans":[`)
	total := tracekit.MaxDecodeSpans + 50
	for i := range total {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(`{"spanID":"` + strconv.Itoa(i) + `","operationName":"op","startTime":1,"duration":1,"tags":[{"key":"k","type":"int64","value":9007199254740993}],"processID":"p1"}`)
	}
	b.WriteString(`],"processes":{"p1":{"serviceName":"svc","tags":[]}}},{"traceID":"cd","spans":null,"processes":null}],"errors":null}`)
	var got [][]tc.Span
	var ids []string
	var cut []bool
	if err := decodeTraces([]byte(b.String()), func(id string, s []tc.Span, truncated bool) {
		ids, got, cut = append(ids, id), append(got, s), append(cut, truncated)
	}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(ids, []string{"ab12", "cd"}) || len(got[0]) != tc.MaxTraceSpans || len(got[1]) != 0 {
		t.Fatalf("ids %v, span counts %d / %d", ids, len(got[0]), len(got[1]))
	}
	// 截断由解码显式报告：超出上限的那条为 true，没超的为 false。
	if !reflect.DeepEqual(cut, []bool{true, false}) {
		t.Fatalf("truncated flags = %v, want [true false]", cut)
	}
	// 进程信息排在 span 之后也要补上；大整数不丢精度。
	last := got[0][len(got[0])-1]
	if last.Service != "svc" || last.Attributes["k"] != "9007199254740993" {
		t.Fatalf("last span = %+v", last)
	}
}

func TestDecodeTracesMalformed(t *testing.T) {
	t.Parallel()
	for _, raw := range []string{``, `[]`, `{"data":{}}`, `{"data":[{"spans":[{"startTime":"x"}]}]}`, `<html>`} {
		err := decodeTraces([]byte(raw), func(string, []tc.Span, bool) {})
		if tc.ReasonOf(err) != tc.ReasonDatasourceUnreachable {
			t.Errorf("decodeTraces(%q) error = %v", raw, err)
		}
	}
}

func TestParentOf(t *testing.T) {
	t.Parallel()
	type ref = struct {
		RefType string `json:"refType"`
		SpanID  string `json:"spanID"`
	}
	rs := &rawSpan{References: []ref{{RefType: refFollowsFrom, SpanID: "f"}, {RefType: refChildOf, SpanID: "c"}}}
	if got := parentOf(rs); got != "c" {
		t.Fatalf("CHILD_OF should win, got %q", got)
	}
	rs.References = rs.References[:1]
	if got := parentOf(rs); got != "f" {
		t.Fatalf("FOLLOWS_FROM fallback, got %q", got)
	}
}
