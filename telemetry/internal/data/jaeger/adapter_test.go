package jaeger

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/netguard"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data"
)

func request(url string, scope tc.Scope) *biz.Request {
	return &biz.Request{
		Target: &biz.Target{
			ID: "11111111-1111-4111-8111-111111111111", Kind: tc.KindJaeger, Signal: tc.SignalTrace, Enabled: true,
			Spec: tc.DatasourceSpec{Connection: tc.Connection{URL: url, AuthType: tc.AuthNone}},
		},
		Scope: scope, Limits: tc.Limits{}.WithDefaults(), Timeout: 5 * time.Second,
	}
}

const traceJSON = `{"data":[{"traceID":"1a151a5538ff969f4f844c6af0321302","spans":[
  {"traceID":"1a151a5538ff969f4f844c6af0321302","spanID":"7a6a9b8a248323fa","operationName":"GET /x","startTime":1797064889037482,"duration":90000,"tags":[],"processID":"p1"}],
  "processes":{"p1":{"serviceName":"cart","tags":[{"key":"k8s.namespace.name","type":"string","value":"shop"}]}}}]}`

// 逐服务扇出：一个服务的检索失败就取消其余的并返回那个错误；调用方取消时在途的请求也跟着取消。
func TestSearchFanOutPropagatesErrorsAndCancellation(t *testing.T) {
	t.Parallel()
	var hung atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("service") {
		case "broken":
			http.Error(w, `{"errors":[{"code":500,"msg":"storage unavailable"}]}`, http.StatusInternalServerError)
		default:
			// 挂住直到请求被取消。
			<-r.Context().Done()
			hung.Add(1)
		}
	}))
	defer ts.Close()
	a := New(newClient())
	scope := scopeOf([]tc.Cond{cond(tc.StdService, "broken", "slow-1", "slow-2")})
	q := &tc.TraceQuery{FromMs: 1000, ToMs: 2000, Limit: 10}

	start := time.Now()
	_, err := a.Search(context.Background(), request(ts.URL, scope), q)
	if tc.ReasonOf(err) != tc.ReasonDatasourceUnreachable || !strings.Contains(err.Error(), "HTTP 500") {
		t.Fatalf("search = %v", err)
	}
	if time.Since(start) > 3*time.Second {
		t.Fatal("the failing service must cancel the hung ones promptly")
	}
	waitFor(t, func() bool { return hung.Load() == 2 })

	// 调用方取消。
	hung.Store(0)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := a.Search(ctx, request(ts.URL, scopeOf([]tc.Cond{cond(tc.StdService, "slow-1", "slow-2")})), q)
		done <- err
	}()
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a canceled search must not succeed")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("search did not return after cancellation")
	}
	waitFor(t, func() bool { return hung.Load() == 2 })
	// 正常路径：两个服务的命中合并、去重。
	ok := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(traceJSON)) }))
	defer ok.Close()
	hits, err := a.Search(context.Background(), request(ok.URL, scopeOf([]tc.Cond{cond(tc.StdService, "cart", "checkout")})), q)
	if err != nil || len(hits) != 1 || hits[0].Summary.TraceID != "1a151a5538ff969f4f844c6af0321302" || len(hits[0].SpanStd) != 1 {
		t.Fatalf("hits = %+v, %v", hits, err)
	}
	if a.client.InFlight() != 0 {
		t.Fatalf("in flight after search = %d", a.client.InFlight())
	}
}

// 链路详情：404 = 不存在（空结果，不是错误）；其它非 200 换成契约错误；响应体用完即关。
func TestGetStatuses(t *testing.T) {
	t.Parallel()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/missing"):
			http.Error(w, `{"errors":[{"code":404,"msg":"trace not found"}]}`, http.StatusNotFound)
		case strings.HasSuffix(r.URL.Path, "/broken"):
			http.Error(w, `{"errors":[{"code":500,"msg":"storage unavailable"}]}`, http.StatusInternalServerError)
		case strings.HasSuffix(r.URL.Path, "/denied"):
			w.WriteHeader(http.StatusForbidden)
		default:
			_, _ = w.Write([]byte(traceJSON))
		}
	}))
	defer ts.Close()
	a := New(newClient())
	req := request(ts.URL, tc.Unrestricted())
	get := func(id string) ([]tc.Span, bool, error) {
		return a.Get(context.Background(), req, &tc.GetTraceQuery{TraceID: id})
	}
	if spans, cut, err := get("missing"); err != nil || len(spans) != 0 || cut {
		t.Fatalf("404 = %v, %v, %v", spans, cut, err)
	}
	if _, _, err := get("broken"); tc.ReasonOf(err) != tc.ReasonDatasourceUnreachable {
		t.Fatalf("500 = %v", err)
	}
	if _, _, err := get("denied"); tc.ReasonOf(err) != tc.ReasonDatasourceUnreachable || !strings.Contains(err.Error(), "403") {
		t.Fatalf("403 = %v", err)
	}
	spans, cut, err := get("1a151a5538ff969f4f844c6af0321302")
	if err != nil || cut || len(spans) != 1 || spans[0].Service != "cart" || spans[0].Resource["k8s.namespace.name"] != "shop" {
		t.Fatalf("200 = %+v, %v, %v", spans, cut, err)
	}
	if a.client.InFlight() != 0 {
		t.Fatalf("in flight after Get = %d", a.client.InFlight())
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func newClient() *data.Client { return data.NewClient(netguard.Policy{}, nil) }
