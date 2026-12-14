package tempo

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/netguard"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data"
)

func request(url string) *biz.Request {
	return &biz.Request{
		Target: &biz.Target{
			ID: "11111111-1111-4111-8111-111111111111", Kind: tc.KindTempo, Signal: tc.SignalTrace, Enabled: true,
			Spec: tc.DatasourceSpec{Connection: tc.Connection{URL: url, AuthType: tc.AuthNone}, Tempo: &tc.TempoSpec{Tenant: "team-a"}},
		},
		Scope: tc.Unrestricted(), Limits: tc.Limits{}.WithDefaults(), Timeout: 5 * time.Second,
	}
}

// 链路详情：v2 接口 404 时退到 v1；两次都 404 = 不存在；每个响应体都关掉、出站额度归还。
func TestGetFallsBackToV1(t *testing.T) {
	t.Parallel()
	v1, err := os.ReadFile("testdata/trace_v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var v2Calls, v1Calls atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Scope-OrgID") != "team-a" || r.Header.Get("Accept") != "application/json" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch {
		case strings.HasPrefix(r.URL.Path, "/api/v2/traces/"):
			v2Calls.Add(1)
			http.Error(w, "trace not found", http.StatusNotFound)
		case strings.HasSuffix(r.URL.Path, "/1a151a5538ff969f4f844c6af0321302"):
			v1Calls.Add(1)
			_, _ = w.Write(v1)
		default:
			v1Calls.Add(1)
			http.Error(w, "trace not found", http.StatusNotFound)
		}
	}))
	defer ts.Close()
	c := data.NewClient(netguard.Policy{}, nil)
	a := New(c)
	spans, cut, err := a.Get(context.Background(), request(ts.URL), &tc.GetTraceQuery{TraceID: "1a151a5538ff969f4f844c6af0321302", FromMs: 1000, ToMs: 2000})
	if err != nil || cut || len(spans) != 7 {
		t.Fatalf("get = %d spans, cut=%v, err=%v", len(spans), cut, err)
	}
	if v2Calls.Load() != 1 || v1Calls.Load() != 1 {
		t.Fatalf("v2 calls = %d, v1 calls = %d", v2Calls.Load(), v1Calls.Load())
	}
	if c.InFlight() != 0 {
		t.Fatalf("in flight after Get = %d (the v2 body must be closed before the v1 request)", c.InFlight())
	}
	spans, cut, err = a.Get(context.Background(), request(ts.URL), &tc.GetTraceQuery{TraceID: "abc"})
	if err != nil || cut || len(spans) != 0 || c.InFlight() != 0 {
		t.Fatalf("missing on both = %v, %v, %v, in flight %d", spans, cut, err, c.InFlight())
	}
	// 非 200 / 404：契约错误，额度照常归还。
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer bad.Close()
	if _, _, err := a.Get(context.Background(), request(bad.URL), &tc.GetTraceQuery{TraceID: "abc"}); tc.ReasonOf(err) != tc.ReasonDatasourceUnreachable || c.InFlight() != 0 {
		t.Fatalf("500 = %v, in flight %d", err, c.InFlight())
	}
}

// v2 接口的 status=PARTIAL（Tempo 按 max_bytes_per_trace 截掉了一部分）报告为截断；COMPLETE 不算。
func TestDecodeTracePartialStatus(t *testing.T) {
	t.Parallel()
	body := func(status string) string {
		return `{"trace":{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"svc"}}]},
		  "scopeSpans":[{"spans":[{"spanId":"emqbiiSDI/o=","name":"op","startTimeUnixNano":"1","endTimeUnixNano":"2"}]}]}]},
		  "status":"` + status + `","message":"trace exceeds max size"}`
	}
	spans, truncated, err := decodeTrace([]byte(body("PARTIAL")))
	if err != nil || len(spans) != 1 || !truncated {
		t.Fatalf("partial: %d spans, truncated=%v, err=%v", len(spans), truncated, err)
	}
	if _, truncated, err := decodeTrace([]byte(body("COMPLETE"))); err != nil || truncated {
		t.Fatalf("complete: truncated=%v, err=%v", truncated, err)
	}
	// status 排在 trace 之前也一样。
	if _, truncated, err := decodeTrace([]byte(`{"status":"PARTIAL","trace":{}}`)); err != nil || !truncated {
		t.Fatalf("status first: truncated=%v, err=%v", truncated, err)
	}
}
