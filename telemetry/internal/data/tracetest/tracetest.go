//go:build integration

package tracetest

import (
	"context"
	"log/slog"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/netguard"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data"
)

const datasourceID = "33333333-3333-4333-8333-333333333333"

// Mapping 测试数据源的字段映射（OTel 的资源属性键）。
var Mapping = tc.Mapping{Cluster: "k8s.cluster.name", Namespace: "k8s.namespace.name", Pod: "k8s.pod.name", Host: "host.name"}

type repo struct{ target *biz.Target }

func (r repo) Get(context.Context, string) (*biz.Target, error) { return r.target, nil }
func (repo) ListEnabled(context.Context) ([]tc.MaskRule, error) { return nil, nil }
func (repo) Query(context.Context, string, string)              {}
func (repo) Dropped(context.Context, string, int)               {}
func (repo) Hidden(context.Context, string, int)                {}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// must 取 (值, 错误) 里的值，出错即失败：must(f())(t)。
func must[T any](v T, err error) func(*testing.T) T {
	return func(t *testing.T) T {
		t.Helper()
		check(t, err)
		return v
	}
}

func ms(d time.Duration) uint64 { return uint64(d.Nanoseconds()) } //nolint:gosec // 测试里都是正的时长

func num(t *testing.T, s string) uint64 {
	t.Helper()
	return must(strconv.ParseUint(s, 10, 64))(t)
}

// Names 摘要里的服务名（按名字排序）。
func Names(services []tc.ServiceCount) []string {
	out := make([]string, 0, len(services))
	for _, s := range services {
		out = append(out, s.Name)
	}
	slices.Sort(out)
	return out
}

// Subset 报告 got 是否都在 allowed 之内。
func Subset(got []string, allowed ...string) bool {
	return !slices.ContainsFunc(got, func(s string) bool { return !slices.Contains(allowed, s) })
}

// Cond / Conds / Scope 拼数据范围（Scope 的结果经过规整，与 core 下发的形态一致）。
func Cond(field string, values ...string) tc.Cond { return tc.Cond{Field: field, Values: values} }

func Conds(conds ...tc.Cond) []tc.Cond { return conds }

func Scope(grants ...[]tc.Cond) tc.Scope {
	in := make([]tc.Grant, len(grants))
	for i, g := range grants {
		in[i] = tc.Grant{Conds: g}
	}
	s, err := tc.NormalizeScope(in)
	if err != nil {
		panic(err)
	}
	return s
}

// Reason 用例方法返回的错误 reason。
func Reason(err error) string { return tc.ReasonOf(err) }

// Harness 装着一个真实后端的查询用例。
type Harness struct {
	UC     *biz.QueryUsecase
	Target *biz.Target
	// FromMs / ToMs 检索的时间窗（最近 6 小时）。
	FromMs, ToMs int64
}

// New 以数据源类型、后端地址与适配器构造 Harness。
func New(kind, url string, register func(*biz.Registry, *data.Client)) *Harness {
	target := &biz.Target{
		ID: datasourceID, Name: "it-" + kind, Kind: kind, Signal: tc.SignalTrace, Enabled: true,
		Spec: tc.DatasourceSpec{Connection: tc.Connection{URL: url, AuthType: tc.AuthNone}, Mapping: Mapping},
	}
	reg := biz.NewRegistry()
	// 测试后端在回环地址上：策略显式放行。
	register(reg, data.NewClient(netguard.Policy{}, nil))
	logger := slog.New(slog.DiscardHandler)
	r := repo{target: target}
	now := time.Now()
	return &Harness{
		UC:     biz.NewQueryUsecase(r, biz.NewMaskCache(r, logger), reg, r, logger),
		Target: target,
		FromMs: now.Add(-6 * time.Hour).UnixMilli(),
		ToMs:   now.Add(time.Minute).UnixMilli(),
	}
}

func (h *Harness) env(scope tc.Scope) *tc.Envelope {
	return &tc.Envelope{DatasourceID: datasourceID, Scope: scope}
}

// Query 带好时间窗的检索条件。
func (h *Harness) Query(service string) *tc.TraceQuery {
	return &tc.TraceQuery{FromMs: h.FromMs, ToMs: h.ToMs, Service: service, Limit: 100}
}

// Search 经用例检索。
func (h *Harness) Search(scope tc.Scope, q *tc.TraceQuery) (*tc.SearchTracesResult, error) {
	return h.UC.SearchTraces(context.Background(), h.env(scope), q)
}

// MustSearch 检索，出错即失败；nonEmpty 为真时结果不得为空。
func (h *Harness) MustSearch(t *testing.T, scope tc.Scope, q *tc.TraceQuery, nonEmpty bool) *tc.SearchTracesResult {
	t.Helper()
	res, err := h.Search(scope, q)
	check(t, err)
	if nonEmpty && len(res.Traces) == 0 {
		t.Fatalf("search %+v returned nothing (seed data first: python3 /tmp/telemetry/seed_traces.py)", q)
	}
	return res
}

// Get 经用例取链路详情。
func (h *Harness) Get(t *testing.T, scope tc.Scope, traceID string) *tc.GetTraceResult {
	t.Helper()
	return must(h.UC.GetTrace(context.Background(), h.env(scope), &tc.GetTraceQuery{TraceID: traceID, FromMs: h.FromMs, ToMs: h.ToMs}))(t)
}

// Services 经用例取服务列表。
func (h *Harness) Services(t *testing.T, scope tc.Scope) []string {
	t.Helper()
	return must(h.UC.TraceServices(context.Background(), h.env(scope), &tc.TraceServicesQuery{FromMs: h.FromMs, ToMs: h.ToMs}))(t).Services
}

// Operations 经用例取操作列表。
func (h *Harness) Operations(scope tc.Scope, service string) ([]string, error) {
	res, err := h.UC.TraceOperations(context.Background(), h.env(scope), &tc.TraceOperationsQuery{Service: service})
	if err != nil {
		return nil, err
	}
	return res.Operations, nil
}

// RunCommon 两个后端都要通过的场景（数据形态见 seed_traces.py 的说明）。
func RunCommon(t *testing.T, h *Harness) {
	all := tc.Unrestricted()

	t.Run("连接测试", func(t *testing.T) {
		res := must(h.UC.TestDatasource(context.Background(), h.env(all)))(t)
		if !res.OK {
			t.Fatalf("test failed: %s", res.Error)
		}
		spec := h.Target.Spec
		spec.Connection.URL = "http://127.0.0.1:1"
		res = must(h.UC.TestDatasource(context.Background(), &tc.Envelope{Inline: &tc.InlineDatasource{Kind: h.Target.Kind, Spec: spec}}))(t)
		if res.OK || res.Error == "" {
			t.Fatalf("unreachable backend: %+v", res)
		}
		t.Logf("unreachable backend reports: %s", res.Error)
	})

	t.Run("服务与操作列表", func(t *testing.T) {
		services := h.Services(t, all)
		for _, s := range []string{"cart", "checkout", "frontend", "inventory", "payment"} {
			if !slices.Contains(services, s) {
				t.Errorf("service %s missing from %v", s, services)
			}
		}
		ops := must(h.Operations(all, "checkout"))(t)
		for _, op := range []string{"POST /checkout", "inventory.Reserve", "payment.Charge"} {
			if !slices.Contains(ops, op) {
				t.Errorf("operation %s missing from %v", op, ops)
			}
		}
	})

	t.Run("按服务与操作检索", func(t *testing.T) {
		for _, tr := range h.MustSearch(t, all, h.Query("checkout"), true).Traces {
			if tr.RootService != "frontend" || tr.RootOperation != "GET /checkout" || tr.SpanCount != 7 ||
				!slices.Equal(Names(tr.Services), []string{"checkout", "frontend", "inventory", "payment"}) {
				t.Fatalf("checkout trace summary = %+v", tr)
			}
		}
		q := h.Query("frontend")
		q.Operation = "GET /cart"
		for _, tr := range h.MustSearch(t, all, q, true).Traces {
			if tr.RootOperation != "GET /cart" || tr.SpanCount != 3 || tr.ErrorCount != 0 || num(t, tr.DurationNs) != ms(80*time.Millisecond) {
				t.Fatalf("cart trace summary = %+v", tr)
			}
		}
		q = h.Query("frontend")
		q.Limit = 3
		if n := len(h.MustSearch(t, all, q, true).Traces); n != 3 {
			t.Fatalf("limit 3 returned %d traces", n)
		}
	})

	t.Run("按耗时检索", func(t *testing.T) {
		q := h.Query("frontend")
		q.MinDurationMs = 1000
		for _, tr := range h.MustSearch(t, all, q, true).Traces {
			if num(t, tr.DurationNs) != ms(1500*time.Millisecond) {
				t.Fatalf("slow trace summary = %+v", tr)
			}
		}
		q = h.Query("frontend")
		q.MaxDurationMs = 100
		for _, tr := range h.MustSearch(t, all, q, true).Traces {
			if tr.RootOperation != "GET /cart" {
				t.Fatalf("a frontend span under 100ms only exists in cart traces: %+v", tr)
			}
		}
	})

	var failedID string
	t.Run("仅错误", func(t *testing.T) {
		q := h.Query("payment")
		q.Status = tc.TraceStatusError
		res := h.MustSearch(t, all, q, true)
		for _, tr := range res.Traces {
			if tr.ErrorCount != 2 {
				t.Fatalf("failed checkout trace has 2 error spans: %+v", tr)
			}
		}
		failedID = res.Traces[0].TraceID
		q = h.Query("cart")
		q.Status = tc.TraceStatusError
		if res := h.MustSearch(t, all, q, false); len(res.Traces) != 0 {
			t.Fatalf("cart has no error spans, got %d traces", len(res.Traces))
		}
	})

	t.Run("按 tag 检索", func(t *testing.T) {
		q := h.Query("checkout")
		q.Tags = map[string]string{"tenant.id": "t-0"}
		res := h.MustSearch(t, all, q, true)
		found := false
		for _, sp := range h.Get(t, all, res.Traces[0].TraceID).Spans {
			found = found || (sp.Service == "checkout" && sp.Attributes["tenant.id"] == "t-0")
		}
		if !found {
			t.Fatal("the matched trace has no checkout span with tenant.id=t-0")
		}
		// 整数属性按字符串给出也要能匹配。
		q = h.Query("frontend")
		q.Tags = map[string]string{"http.status_code": "500"}
		for _, tr := range h.MustSearch(t, all, q, true).Traces {
			if tr.ErrorCount == 0 {
				t.Fatalf("status 500 only occurs on failed checkouts: %+v", tr)
			}
		}
		// 带引号、反斜杠、换行、控制字符、查询语法的值：按字面比较，查不到东西，也不报错。
		q = h.Query("checkout")
		q.Tags = map[string]string{"tenant.id": "t-0\" || true } \\ \n\x01 { .x = \"", "k8s/app-name": "x"}
		if res := h.MustSearch(t, all, q, false); len(res.Traces) != 0 {
			t.Fatalf("hostile tag value matched %d traces", len(res.Traces))
		}
	})

	t.Run("链路详情", func(t *testing.T) {
		res := h.Get(t, all, failedID)
		if len(res.Spans) != 7 || res.HiddenSpans != 0 || res.Truncated {
			t.Fatalf("%d spans, hidden %d, truncated %v", len(res.Spans), res.HiddenSpans, res.Truncated)
		}
		find := func(service, op string) tc.Span {
			for _, sp := range res.Spans {
				if sp.Service == service && sp.Operation == op {
					return sp
				}
			}
			t.Fatalf("span %s / %s not found", service, op)
			return tc.Span{}
		}
		root := find("frontend", "GET /checkout")
		start, total := num(t, root.StartNs), num(t, root.DurationNs)
		if total != ms(300*time.Millisecond) && total != ms(1500*time.Millisecond) {
			t.Fatalf("root duration = %d", total)
		}
		// 服务、操作、父 span、类型、相对根的开始偏移、耗时、是否出错。
		for _, w := range []struct {
			service, op, parentService, parentOp, kind string
			offset, duration                           uint64
			failed                                     bool
		}{
			{"frontend", "GET /checkout", "", "", "server", 0, total, false},
			{"frontend", "POST checkout", "frontend", "GET /checkout", "client", ms(5 * time.Millisecond), total - ms(10*time.Millisecond), false},
			{"checkout", "POST /checkout", "frontend", "POST checkout", "server", ms(10 * time.Millisecond), total - ms(20*time.Millisecond), false},
			{"checkout", "payment.Charge", "checkout", "POST /checkout", "client", ms(20 * time.Millisecond), ms(100 * time.Millisecond), true},
			{"payment", "Charge", "checkout", "payment.Charge", "server", ms(25 * time.Millisecond), ms(90 * time.Millisecond), true},
			{"checkout", "inventory.Reserve", "checkout", "POST /checkout", "client", ms(130 * time.Millisecond), ms(60 * time.Millisecond), false},
			{"inventory", "Reserve", "checkout", "inventory.Reserve", "server", ms(135 * time.Millisecond), ms(50 * time.Millisecond), false},
		} {
			sp := find(w.service, w.op)
			parent := ""
			if w.parentOp != "" {
				parent = find(w.parentService, w.parentOp).SpanID
			}
			if sp.ParentSpanID != parent || sp.Kind != w.kind || num(t, sp.StartNs) != start+w.offset ||
				num(t, sp.DurationNs) != w.duration || sp.Error != w.failed {
				t.Errorf("span %s / %s = %+v, want parent %q kind %s offset %d duration %d error %v",
					w.service, w.op, sp, parent, w.kind, w.offset, w.duration, w.failed)
			}
		}
		pay := find("payment", "Charge")
		if pay.Resource["k8s.namespace.name"] != "pay" || pay.Resource["k8s.cluster.name"] != "prod-a" || pay.Resource["service.name"] != "payment" ||
			pay.Attributes["rpc.system"] != "grpc" || pay.Attributes["otel.status_description"] != "card declined" {
			t.Errorf("payment span attributes = %v, resource = %v", pay.Attributes, pay.Resource)
		}
		if len(pay.Events) != 1 || pay.Events[0].Name != "exception" || num(t, pay.Events[0].TsNs) != start+ms(90*time.Millisecond) ||
			pay.Events[0].Attributes["exception.type"] != "CardDeclined" {
			t.Errorf("payment span events = %+v", pay.Events)
		}
		inv := find("inventory", "Reserve")
		if len(inv.Events) != 1 || inv.Events[0].Name != "stock.checked" || inv.Events[0].Attributes["stock.left"] != "7" {
			t.Errorf("inventory span events = %+v", inv.Events)
		}

		// 不存在的链路：空结果，不是错误。
		if res := h.Get(t, all, "00000000000000000000000000000abc"); len(res.Spans) != 0 {
			t.Fatalf("unknown trace returned %d spans", len(res.Spans))
		}
	})

	t.Run("范围限定 service", func(t *testing.T) {
		scope := Scope(Conds(Cond(tc.StdService, "payment")))
		for _, tr := range h.MustSearch(t, scope, h.Query("payment"), true).Traces {
			// 摘要里只剩范围内的服务；根 span（frontend）在范围外，根服务与根操作被置空。
			if !slices.Equal(Names(tr.Services), []string{"payment"}) || tr.RootService != "" || tr.RootOperation != "" {
				t.Fatalf("summary leaks services outside the scope: %+v", tr)
			}
		}
		if _, err := h.Search(scope, h.Query("cart")); Reason(err) != tc.ReasonScopeDenied {
			t.Fatalf("searching a service outside the scope: %v", err)
		}
		if got := h.Services(t, scope); !slices.Equal(got, []string{"payment"}) {
			t.Fatalf("services = %v", got)
		}
		if _, err := h.Operations(scope, "cart"); Reason(err) != tc.ReasonScopeDenied {
			t.Fatalf("operations of a service outside the scope: %v", err)
		}
		res := h.Get(t, scope, failedID)
		if len(res.Spans) != 1 || res.Spans[0].Service != "payment" || res.HiddenSpans != 6 {
			t.Fatalf("detail under scope: %d spans, hidden %d", len(res.Spans), res.HiddenSpans)
		}
	})

	t.Run("范围限定 namespace", func(t *testing.T) {
		scope := Scope(Conds(Cond(tc.StdNamespace, "pay")))
		for _, tr := range h.MustSearch(t, scope, h.Query("payment"), true).Traces {
			if !slices.Equal(Names(tr.Services), []string{"payment"}) || tr.RootService != "" {
				t.Fatalf("summary leaks services outside the scope: %+v", tr)
			}
		}
		// cart 在 shop 命名空间：服务名本身不受 service 条件限制，但它没有范围内的 span。
		if res := h.MustSearch(t, scope, h.Query("cart"), false); len(res.Traces) != 0 {
			t.Fatalf("cart traces visible under namespace=pay: %d", len(res.Traces))
		}
		res := h.Get(t, scope, failedID)
		if len(res.Spans) != 1 || res.Spans[0].Service != "payment" || res.HiddenSpans != 6 {
			t.Fatalf("detail under scope: %d spans, hidden %d", len(res.Spans), res.HiddenSpans)
		}
		// 多值条件 + 两个 Grant。
		scope = Scope(Conds(Cond(tc.StdNamespace, "pay", "nowhere")), Conds(Cond(tc.StdCluster, "prod-b"), Cond(tc.StdNamespace, "warehouse")))
		for _, tr := range h.MustSearch(t, scope, h.Query("inventory"), true).Traces {
			if got := Names(tr.Services); !slices.Contains(got, "inventory") || !Subset(got, "inventory", "payment") {
				t.Fatalf("summary under a two-grant scope: %+v", tr)
			}
		}
		res = h.Get(t, scope, failedID)
		if len(res.Spans) != 2 || res.HiddenSpans != 5 {
			t.Fatalf("detail under a two-grant scope: %d spans, hidden %d", len(res.Spans), res.HiddenSpans)
		}
	})
}
