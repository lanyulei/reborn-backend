package biz

import (
	"context"
	"log/slog"
	"reflect"
	"sync"
	"testing"
	"time"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// 用例层的几条守卫：熔断只认连接层面的失败、链路检索的缩页重试与「先复核再截断」、范围在入口规整一次、上下文时间窗。

// countingLog 记每次调用并按序返回预设错误的日志适配器。
type countingLog struct {
	LogAdapter
	mu    sync.Mutex
	calls int
	err   error
}

func (f *countingLog) Search(context.Context, *Request, *tc.LogQuery) (*tc.SearchLogsResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	return nil, f.err
}

// 后端活着时的失败（HTTP 5xx、后端自己停掉的慢查询、响应过大）都不计入熔断：连续多少次都照常放行。
func TestBreaker_IgnoresNonConnectivityFailures(t *testing.T) {
	t.Parallel()
	for name, err := range map[string]error{
		"http 5xx":           tc.Errorf(tc.ReasonDatasourceUnreachable, "datasource returned HTTP 503"),
		"slow query":         tc.SlowQueryf("datasource stopped the query"),
		"response too large": ErrResponseTooLarge,
	} {
		logs := &countingLog{err: err}
		logger := slog.New(slog.DiscardHandler)
		reg := NewRegistry()
		reg.RegisterLog(tc.KindLoki, logs)
		reg.RegisterTrace(tc.KindJaeger, &fakeTrace{})
		ds := fakeDS{logDS: {ID: logDS, Kind: tc.KindLoki, Signal: tc.SignalLog, Enabled: true}}
		uc := NewQueryUsecase(ds, NewMaskCache(fakeRules{}, logger), reg, &fakeObs{}, logger)
		for i := range 12 {
			// Limit 50：响应过大时不再缩页重试，每次调用恰好一次。
			_, got := uc.SearchLogs(context.Background(), logEnv(tc.Unrestricted()), &tc.LogQuery{FromMs: 1000, ToMs: 2000, Limit: 50})
			if tc.ReasonOf(got) != tc.ReasonOf(err) {
				t.Fatalf("%s: call %d = %v, want %v", name, i, got, err)
			}
		}
		if logs.calls != 12 {
			t.Fatalf("%s: breaker must stay closed, adapter was called %d times", name, logs.calls)
		}
	}
}

// limitedTrace 记每次收到的 q.Limit，并按它决定是否报「响应过大」。
type limitedTrace struct {
	TraceAdapter
	limits []int32
	fits   int32
	hits   []TraceHit
}

func (f *limitedTrace) Search(_ context.Context, _ *Request, q *tc.TraceQuery) ([]TraceHit, error) {
	f.limits = append(f.limits, q.Limit)
	if q.Limit > f.fits {
		return nil, ErrTraceSearchTooLarge
	}
	return f.hits, nil
}

func traceUsecase(a TraceAdapter) *QueryUsecase {
	logger := slog.New(slog.DiscardHandler)
	reg := NewRegistry()
	reg.RegisterLog(tc.KindLoki, &fakeLog{})
	reg.RegisterTrace(tc.KindJaeger, a)
	ds := fakeDS{traceDS: {ID: traceDS, Kind: tc.KindJaeger, Signal: tc.SignalTrace, Enabled: true}}
	return NewQueryUsecase(ds, NewMaskCache(fakeRules{}, logger), reg, &fakeObs{}, logger)
}

// 链路检索的响应超过上限：条数减半重试到 5 为止；其它错误不重试。
func TestSearchTraces_ShrinksLimitOnOversizeResponse(t *testing.T) {
	t.Parallel()
	traces := &limitedTrace{fits: 10, hits: []TraceHit{{Summary: tc.TraceSummary{TraceID: "a"}}}}
	uc := traceUsecase(traces)
	env := &tc.Envelope{DatasourceID: traceDS, Scope: tc.Unrestricted()}
	q := &tc.TraceQuery{FromMs: 1000, ToMs: 2000, Limit: 80}
	res, err := uc.SearchTraces(context.Background(), env, q)
	must(t, err)
	if !reflect.DeepEqual(traces.limits, []int32{80, 40, 20, 10}) || q.Limit != 10 || len(res.Traces) != 1 {
		t.Fatalf("limits tried = %v, final = %d, traces = %d", traces.limits, q.Limit, len(res.Traces))
	}

	traces.limits, traces.fits = nil, 0
	_, err = uc.SearchTraces(context.Background(), env, &tc.TraceQuery{FromMs: 1000, ToMs: 2000, Limit: 80})
	if tc.ReasonOf(err) != tc.ReasonQueryInvalid || !reflect.DeepEqual(traces.limits, []int32{80, 40, 20, 10, 5}) {
		t.Fatalf("never fits: err=%v limits=%v", err, traces.limits)
	}
	// 普通响应上限的错误同样触发缩页。
	traces.limits = nil
	other := &fakeTraceErr{err: ErrResponseTooLarge}
	uc2 := traceUsecase(other)
	_, err = uc2.SearchTraces(context.Background(), env, &tc.TraceQuery{FromMs: 1000, ToMs: 2000, Limit: 20})
	if tc.ReasonOf(err) != tc.ReasonQueryInvalid || other.calls != 3 {
		t.Fatalf("ErrResponseTooLarge: err=%v calls=%d (want 20 → 10 → 5)", err, other.calls)
	}
	bad := &fakeTraceErr{err: tc.Errorf(tc.ReasonQueryInvalid, "bad")}
	_, err = traceUsecase(bad).SearchTraces(context.Background(), env, &tc.TraceQuery{FromMs: 1000, ToMs: 2000, Limit: 20})
	if tc.ReasonOf(err) != tc.ReasonQueryInvalid || bad.calls != 1 {
		t.Fatalf("other errors must not be retried: err=%v calls=%d", err, bad.calls)
	}
}

type fakeTraceErr struct {
	TraceAdapter
	calls int
	err   error
}

func (f *fakeTraceErr) Search(context.Context, *Request, *tc.TraceQuery) ([]TraceHit, error) {
	f.calls++
	return nil, f.err
}

// 范围只靠复核的后端（Jaeger）会把范围外的链路也返回：先复核再截到 limit，受限用户的一页才填得满。
func TestSearchTraces_RecheckBeforeLimit(t *testing.T) {
	t.Parallel()
	in := map[string]string{tc.StdService: "pay-api", tc.StdNamespace: "pay"}
	out := map[string]string{tc.StdService: "ledger", tc.StdNamespace: "finance"}
	traces := &fakeTrace{hits: []TraceHit{
		{Summary: tc.TraceSummary{TraceID: "x1"}, SpanStd: []map[string]string{out}},
		{Summary: tc.TraceSummary{TraceID: "x2"}, SpanStd: []map[string]string{out}},
		{Summary: tc.TraceSummary{TraceID: "a"}, SpanStd: []map[string]string{in}},
		{Summary: tc.TraceSummary{TraceID: "b"}, SpanStd: []map[string]string{in}},
		{Summary: tc.TraceSummary{TraceID: "c"}, SpanStd: []map[string]string{in}},
	}}
	uc, _, _ := newUsecase(&fakeLog{}, traces)
	env := &tc.Envelope{DatasourceID: traceDS, Scope: scopeOf(t, grant(cond(tc.StdNamespace, "pay")))}
	res, err := uc.SearchTraces(context.Background(), env, &tc.TraceQuery{FromMs: 1000, ToMs: 2000, Limit: 2})
	must(t, err)
	ids := []string{}
	for _, tr := range res.Traces {
		ids = append(ids, tr.TraceID)
	}
	if !reflect.DeepEqual(ids, []string{"a", "b"}) || res.Dropped != 2 {
		t.Fatalf("traces = %v dropped = %d; want [a b] / 2", ids, res.Dropped)
	}
}

// scopeSpy 记下适配器收到的范围。
type scopeSpy struct {
	LogAdapter
	scope tc.Scope
}

func (s *scopeSpy) Search(_ context.Context, req *Request, _ *tc.LogQuery) (*tc.SearchLogsResult, error) {
	s.scope = req.Scope
	return &tc.SearchLogsResult{}, nil
}

// 范围在入口规整一次：取值去重排序、被包含的 Grant 去掉、空条件的 Grant = 不受限；规整后一个 Grant 都不剩仍是无权。
func TestPrepare_NormalizesScope(t *testing.T) {
	t.Parallel()
	spy := &scopeSpy{}
	logger := slog.New(slog.DiscardHandler)
	reg := NewRegistry()
	reg.RegisterLog(tc.KindLoki, spy)
	reg.RegisterTrace(tc.KindJaeger, &fakeTrace{})
	ds := fakeDS{logDS: {ID: logDS, Kind: tc.KindLoki, Signal: tc.SignalLog, Enabled: true}}
	uc := NewQueryUsecase(ds, NewMaskCache(fakeRules{}, logger), reg, &fakeObs{}, logger)
	run := func(scope tc.Scope) error {
		_, err := uc.SearchLogs(context.Background(), logEnv(scope), logQuery())
		return err
	}

	raw := tc.Scope{Grants: []tc.Grant{
		{Conds: []tc.Cond{{Field: tc.StdNamespace, Values: []string{"pay", "order", "pay"}}, {Field: tc.StdCluster, Values: []string{"prod"}}}},
		{Conds: []tc.Cond{{Field: tc.StdCluster, Values: []string{"prod"}}, {Field: tc.StdNamespace, Values: []string{"pay"}}}},
	}}
	must(t, run(raw))
	want := scopeOf(t, grant(cond(tc.StdCluster, "prod"), cond(tc.StdNamespace, "order", "pay")))
	if !reflect.DeepEqual(spy.scope, want) {
		t.Fatalf("adapter saw %+v, want %+v", spy.scope, want)
	}
	must(t, run(tc.Scope{Grants: []tc.Grant{{Conds: []tc.Cond{{Field: tc.StdNamespace, Values: []string{"pay"}}}}, {}}}))
	if !spy.scope.Unrestricted {
		t.Fatalf("a grant without conditions means unrestricted, adapter saw %+v", spy.scope)
	}
	// 条件的取值全是空串 / 字段不是范围字段：规整后什么都不剩，仍按无权拒绝，不能变成不受限。
	for _, s := range []tc.Scope{
		{},
		{Grants: []tc.Grant{{Conds: []tc.Cond{{Field: tc.StdNamespace, Values: []string{""}}}}}},
		{Grants: []tc.Grant{{Conds: []tc.Cond{{Field: tc.StdLevel, Values: []string{"error"}}}}}},
	} {
		if err := run(s); tc.ReasonOf(err) != tc.ReasonScopeDenied {
			t.Fatalf("scope %+v: err = %v, want TELEMETRY_SCOPE_DENIED", s, err)
		}
	}
}

func TestContextWindow(t *testing.T) {
	t.Parallel()
	req := func(hours int32) *Request { return &Request{Limits: tc.Limits{MaxRangeHours: hours}} }
	if got := ContextWindow(req(0)); got != 2*time.Hour {
		t.Errorf("no limit = %v", got)
	}
	if got := ContextWindow(req(168)); got != 2*time.Hour {
		t.Errorf("wide limit = %v", got)
	}
	if got := ContextWindow(req(1)); got != time.Hour {
		t.Errorf("narrow limit = %v", got)
	}
}

// 规整后超过 Grant 数上限：400 TELEMETRY_SCOPE_TOO_COMPLEX。
func TestNormalizeScope_TooComplex(t *testing.T) {
	t.Parallel()
	var many []tc.Grant
	for i := range tc.MaxGrants + 1 {
		many = append(many, grant(cond(tc.StdNamespace, string(rune('a'+i%26))+string(rune('a'+i/26)))))
	}
	if _, err := normalizeScope(tc.Scope{Grants: many}); tc.ReasonOf(err) != tc.ReasonScopeTooComplex {
		t.Fatalf("err = %v", err)
	}
}
