package biz

import (
	"context"
	"log/slog"
	"reflect"
	"testing"
	"time"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// 实时追踪的时间窗滞后 tailLag：ToMs 超过「现在 − 滞后」就夹到那里；窗口被夹空时这一轮不查。
func TestPrepareTail(t *testing.T) {
	t.Parallel()
	now := time.UnixMilli(100_000)
	edge := now.Add(-tailLag).UnixMilli()

	q := &tc.LogQuery{FromMs: 1000, ToMs: now.UnixMilli()}
	if !prepareTail(q, now) || q.ToMs != now.UnixMilli() {
		t.Fatalf("a non-tail query must not be touched: to=%d", q.ToMs)
	}
	q = &tc.LogQuery{Tail: true, FromMs: 1000, ToMs: now.UnixMilli()}
	if !prepareTail(q, now) || q.ToMs != edge {
		t.Fatalf("tail clamp: ok=%v to=%d edge=%d", true, q.ToMs, edge)
	}
	q = &tc.LogQuery{Tail: true, FromMs: 1000, ToMs: edge - 10}
	if !prepareTail(q, now) || q.ToMs != edge-10 {
		t.Fatalf("tail already behind the edge must be kept: to=%d", q.ToMs)
	}
	q = &tc.LogQuery{Tail: true, FromMs: edge - 1, ToMs: now.UnixMilli()}
	if !prepareTail(q, now) || q.ToMs != edge {
		t.Fatalf("one-millisecond window must still run: to=%d", q.ToMs)
	}
	q = &tc.LogQuery{Tail: true, FromMs: edge, ToMs: now.UnixMilli()}
	if prepareTail(q, now) {
		t.Fatal("a window clamped to nothing must be skipped")
	}
}

// 不支持耗时条件的后端由用例层后置过滤：只按 min / max 丢，解析不了耗时的保留。
func TestFilterHitsByDuration(t *testing.T) {
	t.Parallel()
	hit := func(id, ns string) TraceHit {
		return TraceHit{Summary: tc.TraceSummary{TraceID: id, DurationNs: ns}}
	}
	hits := func() []TraceHit {
		return []TraceHit{hit("a", "1000000"), hit("b", "50000000"), hit("c", "2000000000"), hit("d", "")}
	}
	ids := func(hs []TraceHit) []string {
		out := make([]string, 0, len(hs))
		for _, h := range hs {
			out = append(out, h.Summary.TraceID)
		}
		return out
	}
	if got := ids(filterHitsByDuration(hits(), 0, 0)); !reflect.DeepEqual(got, []string{"a", "b", "c", "d"}) {
		t.Fatalf("no bounds: %v", got)
	}
	if got := ids(filterHitsByDuration(hits(), 50, 0)); !reflect.DeepEqual(got, []string{"b", "c", "d"}) {
		t.Fatalf("min: %v", got)
	}
	if got := ids(filterHitsByDuration(hits(), 0, 50)); !reflect.DeepEqual(got, []string{"a", "b", "d"}) {
		t.Fatalf("max: %v", got)
	}
	if got := ids(filterHitsByDuration(hits(), 2, 100)); !reflect.DeepEqual(got, []string{"b", "d"}) {
		t.Fatalf("both: %v", got)
	}
}

// 只有「整条授权都只按服务圈定」的范围才能证明一个服务整体可见。
func TestServiceAllowedStrict(t *testing.T) {
	t.Parallel()
	if !ServiceAllowedStrict(tc.Unrestricted(), "pay-api") {
		t.Fatal("unrestricted must allow")
	}
	serviceOnly := scopeOf(t, grant(cond(tc.StdService, "pay-api", "ledger")))
	if !ServiceAllowedStrict(serviceOnly, "pay-api") || ServiceAllowedStrict(serviceOnly, "other") {
		t.Fatal("service-only grant must allow exactly its services")
	}
	mixed := scopeOf(t, grant(cond(tc.StdService, "pay-api"), cond(tc.StdNamespace, "pay")))
	if ServiceAllowedStrict(mixed, "pay-api") {
		t.Fatal("a grant that also narrows by namespace cannot prove the whole service is visible")
	}
	if !ServiceAllowed(mixed, "pay-api") {
		t.Fatal("the loose check must still allow the service")
	}
	nsOnly := scopeOf(t, grant(cond(tc.StdNamespace, "pay")))
	if ServiceAllowedStrict(nsOnly, "pay-api") {
		t.Fatal("a namespace-only grant says nothing about services")
	}
	both := scopeOf(t, grant(cond(tc.StdNamespace, "pay")), grant(cond(tc.StdService, "pay-api")))
	if !ServiceAllowedStrict(both, "pay-api") {
		t.Fatal("any service-only grant suffices")
	}
}

type fakeTraceOps struct {
	fakeTrace
	ops []string
}

func (f *fakeTraceOps) Operations(context.Context, *Request, *tc.TraceOperationsQuery) ([]string, error) {
	return f.ops, nil
}

// Jaeger 的操作列表没法按范围过滤：范围只是「命名空间 pay」时返回空列表而不是整个服务的操作；
// 按服务圈定的范围照常返回，且操作名也脱敏。
func TestTraceOperations_JaegerCatalogIsScopeGated(t *testing.T) {
	t.Parallel()
	traces := &fakeTraceOps{ops: []string{"POST /tx", "GET /u/13812345678"}}
	logger := slog.New(slog.DiscardHandler)
	reg := NewRegistry()
	reg.RegisterLog(tc.KindLoki, &fakeLog{})
	reg.RegisterTrace(tc.KindJaeger, traces)
	ds := fakeDS{traceDS: {ID: traceDS, Kind: tc.KindJaeger, Signal: tc.SignalTrace, Enabled: true}}
	rules := fakeRules{{ID: "phone", Pattern: `1[3-9]\d{9}`, Mode: tc.MaskModeKeep, KeepHead: 3, KeepTail: 4, Enabled: true}}
	uc := NewQueryUsecase(ds, NewMaskCache(rules, logger), reg, &fakeObs{}, logger)
	q := func() *tc.TraceOperationsQuery { return &tc.TraceOperationsQuery{Service: "pay-api"} }

	env := &tc.Envelope{DatasourceID: traceDS, Scope: scopeOf(t, grant(cond(tc.StdNamespace, "pay")))}
	res, err := uc.TraceOperations(context.Background(), env, q())
	must(t, err)
	if len(res.Operations) != 0 || res.Operations == nil {
		t.Fatalf("namespace-only scope must get an empty (non-nil) list: %#v", res.Operations)
	}

	env = &tc.Envelope{DatasourceID: traceDS, Scope: scopeOf(t, grant(cond(tc.StdService, "pay-api")))}
	res, err = uc.TraceOperations(context.Background(), env, q())
	must(t, err)
	if want := []string{"GET /u/138****5678", "POST /tx"}; !reflect.DeepEqual(res.Operations, want) {
		t.Fatalf("service-only scope: %v", res.Operations)
	}

	env = &tc.Envelope{DatasourceID: traceDS, Scope: scopeOf(t, grant(cond(tc.StdService, "ledger")))}
	if _, err := uc.TraceOperations(context.Background(), env, q()); err == nil {
		t.Fatal("a service outside the scope must be denied")
	}
}

// 一页的响应超过上限：页大小减半重试，直到成功或小到不值得；其它错误不重试。
func TestSearchLogs_ShrinksPageOnOversizeResponse(t *testing.T) {
	t.Parallel()
	logs := &fakeLog{}
	logs.search = func(context.Context) (*tc.SearchLogsResult, error) {
		if logs.limits[len(logs.limits)-1] > 100 {
			return nil, ErrResponseTooLarge
		}
		return &tc.SearchLogsResult{Rows: []tc.LogRow{}}, nil
	}
	uc, _, _ := newUsecase(logs, &fakeTrace{})
	q := &tc.LogQuery{FromMs: 1000, ToMs: 2000, Limit: 400}
	_, err := uc.SearchLogs(context.Background(), logEnv(tc.Unrestricted()), q)
	must(t, err)
	if !reflect.DeepEqual(logs.limits, []int32{400, 200, 100}) || q.Limit != 100 {
		t.Fatalf("limits tried = %v, final = %d", logs.limits, q.Limit)
	}

	logs.limits = nil
	logs.search = func(context.Context) (*tc.SearchLogsResult, error) { return nil, ErrResponseTooLarge }
	_, err = uc.SearchLogs(context.Background(), logEnv(tc.Unrestricted()), &tc.LogQuery{FromMs: 1000, ToMs: 2000, Limit: 400})
	if tc.ReasonOf(err) != tc.ReasonQueryInvalid || !reflect.DeepEqual(logs.limits, []int32{400, 200, 100, 50}) {
		t.Fatalf("never fits: err=%v limits=%v", err, logs.limits)
	}

	logs.limits = nil
	logs.search = func(context.Context) (*tc.SearchLogsResult, error) {
		return nil, tc.Errorf(tc.ReasonQueryInvalid, "bad query")
	}
	_, err = uc.SearchLogs(context.Background(), logEnv(tc.Unrestricted()), &tc.LogQuery{FromMs: 1000, ToMs: 2000, Limit: 400})
	if tc.ReasonOf(err) != tc.ReasonQueryInvalid || len(logs.limits) != 1 {
		t.Fatalf("other errors must not be retried: err=%v calls=%d", err, len(logs.limits))
	}
}
