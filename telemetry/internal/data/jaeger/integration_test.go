//go:build integration

package jaeger

import (
	"os"
	"slices"
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data/tracetest"
)

// 真机集成测试：需要 tel-jaeger 容器与 seed_traces.py 灌入的数据。
//
//	python3 /tmp/telemetry/seed_traces.py
//	TELEMETRY_JAEGER_URL=http://127.0.0.1:26686 go test -tags integration -run Integration ./internal/data/jaeger/
func TestIntegration(t *testing.T) {
	url := os.Getenv("TELEMETRY_JAEGER_URL")
	if url == "" {
		t.Skip("TELEMETRY_JAEGER_URL is not set")
	}
	h := tracetest.New(tc.KindJaeger, url, func(r *biz.Registry, c *data.Client) { r.RegisterTrace(tc.KindJaeger, New(c)) })
	tracetest.RunCommon(t, h)

	t.Run("不给 service", func(t *testing.T) {
		// 范围不限定 service：没法枚举，要求选服务。
		if _, err := h.Search(tc.Unrestricted(), h.Query("")); tracetest.Reason(err) != tc.ReasonQueryInvalid {
			t.Fatalf("search without a service: %v", err)
		}
		// 范围限定了 service 集合：逐个查并合并，两个服务的链路都在，摘要里只有范围内的服务。
		scope := tracetest.Scope(tracetest.Conds(tracetest.Cond(tc.StdService, "cart", "payment")))
		seen := map[string]bool{}
		res := h.MustSearch(t, scope, h.Query(""), true)
		for i, tr := range res.Traces {
			services := tracetest.Names(tr.Services)
			if len(services) != 1 || !tracetest.Subset(services, "cart", "payment") {
				t.Fatalf("fan-out summary = %+v", tr)
			}
			seen[services[0]] = true
			if i > 0 && res.Traces[i-1].StartNs < tr.StartNs && len(res.Traces[i-1].StartNs) == len(tr.StartNs) {
				t.Fatalf("merged result is not ordered newest first at %d", i)
			}
		}
		if !seen["cart"] || !seen["payment"] {
			t.Fatalf("fan-out covered %v", seen)
		}
	})

	t.Run("范围靠复核的部分", func(t *testing.T) {
		// 多值的 namespace 条件无法下推：frontend 的链路全部返回，由复核丢掉没有范围内 span 的（购物车链路），
		// 留下的（下单链路）摘要里只剩范围内的服务。
		scope := tracetest.Scope(tracetest.Conds(tracetest.Cond(tc.StdNamespace, "pay", "warehouse")))
		res := h.MustSearch(t, scope, h.Query("frontend"), true)
		if res.Dropped == 0 {
			t.Fatal("cart traces should have been dropped by the recheck")
		}
		for _, tr := range res.Traces {
			if !slices.Equal(tracetest.Names(tr.Services), []string{"inventory", "payment"}) || tr.RootService != "" {
				t.Fatalf("summary = %+v", tr)
			}
		}
		// 单值条件下推成 tag：后端直接不返回范围外的链路，复核没有可丢的。
		scope = tracetest.Scope(tracetest.Conds(tracetest.Cond(tc.StdNamespace, "pay")))
		if res := h.MustSearch(t, scope, h.Query("payment"), true); res.Dropped != 0 {
			t.Fatalf("pushdown should leave nothing to drop, dropped %d", res.Dropped)
		}
		if res := h.MustSearch(t, scope, h.Query("frontend"), false); len(res.Traces) != 0 || res.Dropped != 0 {
			t.Fatalf("frontend under namespace=pay: %d traces, %d dropped", len(res.Traces), res.Dropped)
		}
		// 已知局限：服务列表只能按 service 条件筛，namespace 条件对它不起作用。
		if got := h.Services(t, scope); !slices.Contains(got, "cart") {
			t.Fatalf("services under a namespace scope = %v (the documented limitation changed?)", got)
		}
	})
}
