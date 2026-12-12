package tracekit

import (
	"reflect"
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
)

func TestSummarize(t *testing.T) {
	t.Parallel()
	spans := []tc.Span{
		{SpanID: "b", ParentSpanID: "a", Service: "checkout", Operation: "POST /checkout", StartNs: "1010", DurationNs: "500", Error: true},
		{SpanID: "a", Service: "frontend", Operation: "GET /checkout", StartNs: "1000", DurationNs: "300"},
		{SpanID: "c", ParentSpanID: "b", Service: "checkout", Operation: "db", StartNs: "1020", DurationNs: "10"},
		// 父 span 不在这批 span 里：也算根的候选，但开始得比 a 晚。
		{SpanID: "d", ParentSpanID: "missing", Service: "payment", Operation: "Charge", StartNs: "1005", DurationNs: "20"},
	}
	got := Summarize("t1", spans)
	want := tc.TraceSummary{
		TraceID: "t1", RootService: "frontend", RootOperation: "GET /checkout",
		StartNs: "1000", DurationNs: "510", SpanCount: 4, ErrorCount: 1,
		Services: []tc.ServiceCount{{Name: "checkout", SpanCount: 2}, {Name: "frontend", SpanCount: 1}, {Name: "payment", SpanCount: 1}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Summarize = %+v, want %+v", got, want)
	}
	if empty := Summarize("t2", nil); empty.TraceID != "t2" || empty.SpanCount != 0 || empty.StartNs != "0" {
		t.Fatalf("Summarize(nil) = %+v", empty)
	}
}

func TestHitSpanStdOnlyWhenRestricted(t *testing.T) {
	t.Parallel()
	spans := []tc.Span{{SpanID: "a", Service: "cart", Resource: map[string]string{"k8s.namespace.name": "shop"}}}
	m := tc.Mapping{Namespace: "k8s.namespace.name"}
	if hit := Hit("t", spans, tc.Unrestricted(), m); hit.SpanStd != nil {
		t.Fatalf("unrestricted scope should not compute SpanStd: %v", hit.SpanStd)
	}
	scope := tc.Scope{Grants: []tc.Grant{{Conds: []tc.Cond{{Field: tc.StdNamespace, Values: []string{"shop"}}}}}}
	hit := Hit("t", spans, scope, m)
	want := []map[string]string{{tc.StdService: "cart", tc.StdNamespace: "shop"}}
	if !reflect.DeepEqual(hit.SpanStd, want) {
		t.Fatalf("SpanStd = %v, want %v", hit.SpanStd, want)
	}
}

func TestSortHits(t *testing.T) {
	t.Parallel()
	hit := func(id, start string) biz.TraceHit {
		return biz.TraceHit{Summary: tc.TraceSummary{TraceID: id, StartNs: start}}
	}
	got := SortHits([]biz.TraceHit{hit("a", "100"), hit("b", "300"), hit("a", "100"), hit("c", "200")})
	var ids []string
	for _, h := range got {
		ids = append(ids, h.Summary.TraceID)
	}
	if !reflect.DeepEqual(ids, []string{"b", "c", "a"}) {
		t.Fatalf("SortHits order = %v", ids)
	}
}

func TestKind(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		"server": "server", "SPAN_KIND_CLIENT": "client", "4": "producer", "Consumer": "consumer",
		"SPAN_KIND_INTERNAL": "internal", "SPAN_KIND_UNSPECIFIED": "", "0": "", "": "",
	} {
		if got := Kind(in); got != want {
			t.Errorf("Kind(%q) = %q, want %q", in, got, want)
		}
	}
}
