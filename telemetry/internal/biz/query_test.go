package biz

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

const (
	logDS   = "11111111-1111-4111-8111-111111111111"
	traceDS = "22222222-2222-4222-8222-222222222222"
)

// fakeLog 内存里的日志适配器：只实现 Search / Test，其余方法调到会 panic（内嵌的接口为 nil）。
type fakeLog struct {
	LogAdapter
	search func(ctx context.Context) (*tc.SearchLogsResult, error)
	// values FieldValues 返回的取值个数；top 记下适配器收到的 q.Top()。
	values int
	top    int
	// tested 连接测试收到的 Target。
	tested *Target
	// limits Search 每次收到的 q.Limit。
	limits []int32
}

func (f *fakeLog) FieldValues(_ context.Context, _ *Request, q *tc.LogFieldValuesQuery) (*tc.FieldValuesResult, error) {
	f.top = q.Top()
	res := &tc.FieldValuesResult{}
	for i := range f.values {
		res.Values = append(res.Values, tc.FieldValue{Value: "v" + strconv.Itoa(i), Count: int64(f.values - i)})
	}
	return res, nil
}

func (f *fakeLog) Test(_ context.Context, req *Request) error {
	f.tested = req.Target
	return nil
}

func (f *fakeLog) Search(ctx context.Context, _ *Request, q *tc.LogQuery) (*tc.SearchLogsResult, error) {
	f.limits = append(f.limits, q.Limit)
	return f.search(ctx)
}

type fakeTrace struct {
	TraceAdapter
	hits  []TraceHit
	spans []tc.Span
	// cut Get 报告的「后端的链路超过上限、已截断」。
	cut bool
}

func (f *fakeTrace) Search(context.Context, *Request, *tc.TraceQuery) ([]TraceHit, error) {
	return f.hits, nil
}

func (f *fakeTrace) Get(context.Context, *Request, *tc.GetTraceQuery) ([]tc.Span, bool, error) {
	return slices.Clone(f.spans), f.cut, nil
}

type fakeDS map[string]*Target

func (f fakeDS) Get(_ context.Context, id string) (*Target, error) {
	if t, ok := f[id]; ok {
		return t, nil
	}
	return nil, ErrDatasourceNotFound
}

type fakeRules []tc.MaskRule

func (f fakeRules) ListEnabled(context.Context) ([]tc.MaskRule, error) { return f, nil }

type fakeObs struct{ dropped, hidden int }

func (*fakeObs) Query(context.Context, string, string)        {}
func (o *fakeObs) Dropped(_ context.Context, _ string, n int) { o.dropped += n }
func (o *fakeObs) Hidden(_ context.Context, _ string, n int)  { o.hidden += n }
func scopeOf(t *testing.T, grants ...tc.Grant) tc.Scope {
	t.Helper()
	s, err := tc.NormalizeScope(grants)
	must(t, err)
	return s
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func cond(field string, values ...string) tc.Cond { return tc.Cond{Field: field, Values: values} }
func grant(conds ...tc.Cond) tc.Grant             { return tc.Grant{Conds: conds} }
func logEnv(scope tc.Scope) *tc.Envelope          { return &tc.Envelope{DatasourceID: logDS, Scope: scope} }

func logQuery() *tc.LogQuery { return &tc.LogQuery{FromMs: 1000, ToMs: 2000} }

func rowsOf(rows ...tc.LogRow) func(context.Context) (*tc.SearchLogsResult, error) {
	return func(context.Context) (*tc.SearchLogsResult, error) {
		// 每次给一份新的（用例层就地修改结果）。
		out := make([]tc.LogRow, len(rows))
		for i, r := range rows {
			r.Fields = map[string]string{"note": r.Fields["note"]}
			out[i] = r
		}
		return &tc.SearchLogsResult{Rows: out}, nil
	}
}

func newUsecase(logs *fakeLog, traces *fakeTrace) (*QueryUsecase, fakeDS, *fakeObs) {
	logger := slog.New(slog.DiscardHandler)
	reg := NewRegistry()
	reg.RegisterLog(tc.KindLoki, logs)
	reg.RegisterTrace(tc.KindJaeger, traces)
	ds := fakeDS{
		logDS:   {ID: logDS, Kind: tc.KindLoki, Signal: tc.SignalLog, Enabled: true, Spec: tc.DatasourceSpec{Limits: tc.Limits{Concurrency: 1}}},
		traceDS: {ID: traceDS, Kind: tc.KindJaeger, Signal: tc.SignalTrace, Enabled: true, Spec: tc.DatasourceSpec{Mapping: tc.Mapping{Namespace: "k8s.namespace.name"}}},
	}
	rules := fakeRules{{ID: "phone", Pattern: `1[3-9]\d{9}`, Mode: tc.MaskModeKeep, KeepHead: 3, KeepTail: 4, Enabled: true}}
	obs := &fakeObs{}
	return NewQueryUsecase(ds, NewMaskCache(rules, logger), reg, obs, logger), ds, obs
}

// 复核丢掉范围外与缺标准字段的行并计数；脱敏与截断作用在留下的行上；Unmask 跳过脱敏。
func TestSearchLogs_RecheckMaskTruncate(t *testing.T) {
	t.Parallel()
	logs := &fakeLog{search: rowsOf(
		tc.LogRow{ID: "1", Message: "call 13812345678 " + strings.Repeat("x", tc.MaxFieldValueBytes), Std: map[string]string{tc.StdNamespace: "pay"}, Fields: map[string]string{"note": "13900001111"}},
		tc.LogRow{ID: "2", Message: "leak", Std: map[string]string{tc.StdNamespace: "kube-system"}},
		tc.LogRow{ID: "3", Message: "no std"},
	)}
	uc, _, obs := newUsecase(logs, &fakeTrace{})
	scope := scopeOf(t, grant(cond(tc.StdNamespace, "pay")))

	res, err := uc.SearchLogs(context.Background(), logEnv(scope), logQuery())
	must(t, err)
	if len(res.Rows) != 1 || res.Rows[0].ID != "1" || res.Dropped != 2 || obs.dropped != 2 {
		t.Fatalf("recheck: rows=%d dropped=%d observed=%d", len(res.Rows), res.Dropped, obs.dropped)
	}
	row := res.Rows[0]
	if !strings.HasPrefix(row.Message, "call 138****5678 ") || row.Fields["note"] != "139****1111" {
		t.Fatalf("mask: %.30q / %v", row.Message, row.Fields)
	}
	if !res.Truncated || len(row.Message) != tc.MaxFieldValueBytes {
		t.Fatalf("truncate: %v, %d bytes", res.Truncated, len(row.Message))
	}

	env := logEnv(tc.Unrestricted())
	env.Unmask = true
	res, err = uc.SearchLogs(context.Background(), env, logQuery())
	must(t, err)
	if len(res.Rows) != 3 || res.Dropped != 0 || !strings.Contains(res.Rows[0].Message, "13812345678") {
		t.Fatalf("unrestricted + unmask: rows=%d dropped=%d", len(res.Rows), res.Dropped)
	}
}

func TestSearchLogs_Gatekeeping(t *testing.T) {
	t.Parallel()
	uc, ds, _ := newUsecase(&fakeLog{search: rowsOf()}, &fakeTrace{})
	ctx := context.Background()
	reason := func(env *tc.Envelope, q *tc.LogQuery) string {
		_, err := uc.SearchLogs(ctx, env, q)
		return tc.ReasonOf(err)
	}
	if got := reason(logEnv(tc.Scope{}), logQuery()); got != tc.ReasonScopeDenied {
		t.Errorf("denied scope = %q", got)
	}
	if got := reason(logEnv(tc.Unrestricted()), &tc.LogQuery{FromMs: 1, ToMs: 1 + 169*3600*1000}); got != tc.ReasonRangeTooLarge {
		t.Errorf("range = %q", got)
	}
	if got := reason(&tc.Envelope{DatasourceID: traceDS, Scope: tc.Unrestricted()}, logQuery()); got != tc.ReasonUnsupported {
		t.Errorf("trace datasource on a log op = %q", got)
	}
	if got := reason(&tc.Envelope{DatasourceID: "33333333-3333-4333-8333-333333333333", Scope: tc.Unrestricted()}, logQuery()); got != tc.ReasonDatasourceNotFound {
		t.Errorf("missing = %q", got)
	}
	ds[logDS].Enabled = false
	if got := reason(logEnv(tc.Unrestricted()), logQuery()); got != tc.ReasonDatasourceDisabled {
		t.Errorf("disabled = %q", got)
	}
	// Do 把契约错误换成带状态码的 kratos 错误。
	_, err := uc.Do(ctx, tc.OpLogSearch, logEnv(tc.Unrestricted()))
	if ke := kerrors.FromError(err); ke.Code != http.StatusBadRequest || ke.Reason != tc.ReasonQueryInvalid {
		t.Errorf("Do without a query = %v", err)
	}
}

// 并发闸满了立即 429；后端连续不可达打开熔断，而查询不合法不计入。
func TestSearchLogs_GateAndBreaker(t *testing.T) {
	t.Parallel()
	entered, release := make(chan struct{}), make(chan struct{})
	logs := &fakeLog{search: func(context.Context) (*tc.SearchLogsResult, error) {
		close(entered)
		<-release
		return &tc.SearchLogsResult{}, nil
	}}
	uc, _, _ := newUsecase(logs, &fakeTrace{})
	ctx := context.Background()
	done := make(chan error, 1)
	go func() {
		_, err := uc.SearchLogs(ctx, logEnv(tc.Unrestricted()), logQuery())
		done <- err
	}()
	<-entered
	if _, err := uc.SearchLogs(ctx, logEnv(tc.Unrestricted()), logQuery()); tc.ReasonOf(err) != tc.ReasonBusy {
		t.Fatalf("second concurrent query = %v", err)
	}
	close(release)
	must(t, <-done)

	calls := 0
	fail := error(tc.Errorf(tc.ReasonQueryInvalid, "bad query"))
	logs.search = func(context.Context) (*tc.SearchLogsResult, error) {
		calls++
		return nil, fail
	}
	for range 8 {
		if _, err := uc.SearchLogs(ctx, logEnv(tc.Unrestricted()), logQuery()); tc.ReasonOf(err) != tc.ReasonQueryInvalid {
			t.Fatalf("invalid query = %v", err)
		}
	}
	if calls != 8 {
		t.Fatalf("invalid queries must not open the breaker: %d calls", calls)
	}
	calls, fail = 0, errors.New("dial tcp 10.0.0.1:3100: connection refused")
	for range 8 {
		_, err := uc.SearchLogs(ctx, logEnv(tc.Unrestricted()), logQuery())
		if tc.ReasonOf(err) != tc.ReasonDatasourceUnreachable || strings.Contains(err.Error(), "10.0.0.1") {
			t.Fatalf("unreachable = %v", err)
		}
	}
	if calls != 5 {
		t.Fatalf("breaker must open after 5 consecutive failures: %d calls", calls)
	}
}

func TestTraces_Recheck(t *testing.T) {
	t.Parallel()
	in := map[string]string{tc.StdService: "pay-api", tc.StdNamespace: "pay"}
	out := map[string]string{tc.StdService: "ledger", tc.StdNamespace: "finance"}
	traces := &fakeTrace{
		hits: []TraceHit{
			{Summary: tc.TraceSummary{TraceID: "a", RootService: "ledger", RootOperation: "POST /tx", Services: []tc.ServiceCount{{Name: "ledger"}, {Name: "pay-api"}}}, SpanStd: []map[string]string{out, in}},
			{Summary: tc.TraceSummary{TraceID: "b", RootService: "ledger"}, SpanStd: []map[string]string{out}},
			{Summary: tc.TraceSummary{TraceID: "c", RootService: "pay-api"}},
		},
		spans: []tc.Span{
			{SpanID: "1", Service: "pay-api", Resource: map[string]string{"k8s.namespace.name": "pay"}, Attributes: map[string]string{"tel": "13812345678"}},
			{SpanID: "2", Service: "ledger", Resource: map[string]string{"k8s.namespace.name": "finance"}},
		},
	}
	uc, _, obs := newUsecase(&fakeLog{}, traces)
	env := &tc.Envelope{DatasourceID: traceDS, Scope: scopeOf(t, grant(cond(tc.StdNamespace, "pay")))}

	res, err := uc.SearchTraces(context.Background(), env, &tc.TraceQuery{FromMs: 1000, ToMs: 2000})
	must(t, err)
	want := []tc.TraceSummary{{TraceID: "a", Services: []tc.ServiceCount{{Name: "pay-api"}}}}
	if !reflect.DeepEqual(res.Traces, want) || res.Dropped != 2 {
		t.Fatalf("search = %+v dropped=%d", res.Traces, res.Dropped)
	}
	got, err := uc.GetTrace(context.Background(), env, &tc.GetTraceQuery{TraceID: "4bf92f3577b34da6a3ce929d0e0e4736"})
	must(t, err)
	if len(got.Spans) != 1 || got.Spans[0].SpanID != "1" || got.HiddenSpans != 1 || got.Spans[0].Attributes["tel"] != "138****5678" {
		t.Fatalf("get = %+v", got)
	}
	// Jaeger 检索与链路详情的范围都只靠复核：隐藏是正常现象，计 hidden 不计 dropped。
	if obs.dropped != 0 || obs.hidden != 3 {
		t.Fatalf("observed dropped = %d hidden = %d", obs.dropped, obs.hidden)
	}
}

// 超大链路的截断标记：适配器在复核之前就丢了 span，范围再隐藏掉一些之后剩下的数量看不出截断过——
// 标记必须来自适配器的显式返回值。
func TestGetTrace_TruncatedSurvivesHiddenSpans(t *testing.T) {
	t.Parallel()
	traces := &fakeTrace{cut: true, spans: []tc.Span{
		{SpanID: "1", Service: "pay-api", Resource: map[string]string{"k8s.namespace.name": "pay"}},
		{SpanID: "2", Service: "ledger", Resource: map[string]string{"k8s.namespace.name": "finance"}},
	}}
	uc, _, _ := newUsecase(&fakeLog{}, traces)
	env := &tc.Envelope{DatasourceID: traceDS, Scope: scopeOf(t, grant(cond(tc.StdNamespace, "pay")))}
	q := func() *tc.GetTraceQuery { return &tc.GetTraceQuery{TraceID: "4bf92f3577b34da6a3ce929d0e0e4736"} }
	got, err := uc.GetTrace(context.Background(), env, q())
	must(t, err)
	if len(got.Spans) != 1 || got.HiddenSpans != 1 || !got.Truncated {
		t.Fatalf("get = %d spans, hidden=%d truncated=%v; want 1 / 1 / true", len(got.Spans), got.HiddenSpans, got.Truncated)
	}
	traces.cut = false
	got, err = uc.GetTrace(context.Background(), env, q())
	must(t, err)
	if got.Truncated {
		t.Fatal("a trace the adapter returned in full must not be marked truncated")
	}
}

// 字段取值的个数：缺省 20，可调到 500；适配器收到的与结果的截断都按它。
func TestLogFieldValues_Limit(t *testing.T) {
	t.Parallel()
	logs := &fakeLog{values: 600}
	uc, ds, _ := newUsecase(logs, &fakeTrace{})
	ds[logDS].Spec.Mapping.Service = "app"
	run := func(limit int32) (int, error) {
		q := &tc.LogFieldValuesQuery{LogQuery: *logQuery(), Field: tc.StdService}
		q.Limit = limit
		res, err := uc.LogFieldValues(context.Background(), logEnv(tc.Unrestricted()), q)
		if err != nil {
			return 0, err
		}
		return len(res.Values), nil
	}
	for limit, want := range map[int32]int{0: tc.FieldValuesTop, 7: 7, tc.MaxFieldValues: tc.MaxFieldValues} {
		if n, err := run(limit); err != nil || n != want || logs.top != want {
			t.Errorf("limit %d: %d values, adapter saw top=%d, err=%v; want %d", limit, n, logs.top, err, want)
		}
	}
	if _, err := run(tc.MaxFieldValues + 1); tc.ReasonOf(err) != tc.ReasonQueryInvalid {
		t.Errorf("limit above the cap = %v", err)
	}
}

// 测试未保存的配置时沿用已保存的凭据：数据面读出已保存的数据源并合并；地址、类型、认证方式对不上，或请求头
// 没保存过，一律拒绝且不发请求——core 已经判过，这里是独立的第二道。
func TestTestDatasource_ReuseSavedCredentials(t *testing.T) {
	t.Parallel()
	logs := &fakeLog{}
	uc, ds, _ := newUsecase(logs, &fakeTrace{})
	ds[logDS].Spec.Connection = tc.Connection{URL: "https://loki.example.com:3100", AuthType: tc.AuthBasic, Username: "u"}
	ds[logDS].Secret = "saved-pass"
	ds[logDS].Headers = map[string]string{"X-Key": "saved-key", "X-Org": "saved-org"}
	inline := func(mutate func(*tc.InlineDatasource)) *tc.Envelope {
		in := &tc.InlineDatasource{
			Kind: tc.KindLoki, ReuseFrom: logDS, ReuseSecret: true, ReuseHeaders: []string{"X-Key"},
			Headers: map[string]string{"X-Org": "new-org"},
			Spec:    tc.DatasourceSpec{Connection: tc.Connection{URL: "https://loki.example.com:3100/prefix", AuthType: tc.AuthBasic, Username: "u2"}},
		}
		if mutate != nil {
			mutate(in)
		}
		return &tc.Envelope{Inline: in, Scope: tc.Unrestricted()}
	}
	res, err := uc.TestDatasource(context.Background(), inline(nil))
	must(t, err)
	got := logs.tested
	if !res.OK || got == nil || got.Secret != "saved-pass" || !reflect.DeepEqual(got.Headers, map[string]string{"X-Key": "saved-key", "X-Org": "new-org"}) ||
		got.Spec.Connection.Username != "u2" || !got.Inline {
		t.Fatalf("merged target = %+v, result = %+v", got, res)
	}
	// 缓存里共享的已保存数据源不得被改动。
	if ds[logDS].Headers["X-Org"] != "saved-org" {
		t.Fatal("the saved target was modified")
	}

	refused := map[string]func(*tc.InlineDatasource){
		"another host":            func(in *tc.InlineDatasource) { in.Spec.Connection.URL = "https://attacker.example.com:3100" },
		"another port":            func(in *tc.InlineDatasource) { in.Spec.Connection.URL = "https://loki.example.com:3101" },
		"another scheme":          func(in *tc.InlineDatasource) { in.Spec.Connection.URL = "http://loki.example.com:3100" },
		"another kind":            func(in *tc.InlineDatasource) { in.Kind = tc.KindElasticsearch },
		"another auth type":       func(in *tc.InlineDatasource) { in.Spec.Connection.AuthType = tc.AuthBearer },
		"header never saved":      func(in *tc.InlineDatasource) { in.ReuseHeaders = []string{"X-Other"} },
		"header given twice":      func(in *tc.InlineDatasource) { in.ReuseHeaders = []string{"X-Org"} },
		"secret given and reused": func(in *tc.InlineDatasource) { in.Secret = "x" },
		"reuse without a source":  func(in *tc.InlineDatasource) { in.ReuseFrom = "" },
	}
	for name, mutate := range refused {
		logs.tested = nil
		if _, err := uc.TestDatasource(context.Background(), inline(mutate)); tc.ReasonOf(err) != tc.ReasonQueryInvalid || logs.tested != nil {
			t.Errorf("%s: err = %v, probed = %v; want TELEMETRY_QUERY_INVALID and no request", name, err, logs.tested != nil)
		}
	}
	// 已保存的数据源不存在：404，同样不发请求。
	logs.tested = nil
	_, err = uc.TestDatasource(context.Background(), inline(func(in *tc.InlineDatasource) { in.ReuseFrom = "33333333-3333-4333-8333-333333333333" }))
	if tc.ReasonOf(err) != tc.ReasonDatasourceNotFound || logs.tested != nil {
		t.Errorf("missing saved datasource: err = %v", err)
	}
}

func TestMergeLokiGrants(t *testing.T) {
	t.Parallel()
	// 只差 namespace 取值的两个 Grant 并成一个；字段集合不同的留着。
	s := scopeOf(t,
		grant(cond(tc.StdCluster, "prod"), cond(tc.StdNamespace, "pay")),
		grant(cond(tc.StdCluster, "prod"), cond(tc.StdNamespace, "order")),
		grant(cond(tc.StdService, "gateway")),
	)
	got, err := MergeLokiGrants(s)
	must(t, err)
	want := []tc.Grant{grant(cond(tc.StdService, "gateway")), grant(cond(tc.StdCluster, "prod"), cond(tc.StdNamespace, "order", "pay"))}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("merged = %+v", got)
	}
	if got, err := MergeLokiGrants(tc.Unrestricted()); err != nil || got != nil {
		t.Fatalf("unrestricted = %v, %v", got, err)
	}
	// 两个字段都不同的 Grant 并不了：超过上限报范围太复杂。
	var many []tc.Grant
	for i := range tc.LokiMaxGrants + 1 {
		v := strings.Repeat("x", i+1)
		many = append(many, grant(cond(tc.StdCluster, v), cond(tc.StdNamespace, v)))
	}
	if _, err := MergeLokiGrants(scopeOf(t, many...)); tc.ReasonOf(err) != tc.ReasonScopeTooComplex {
		t.Fatalf("want TELEMETRY_SCOPE_TOO_COMPLEX, got %v", err)
	}
}
