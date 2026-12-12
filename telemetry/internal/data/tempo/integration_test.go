//go:build integration

package tempo

import (
	"os"
	"slices"
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data/tracetest"
)

// 真机集成测试：需要 tel-tempo 容器与 seed_traces.py 灌入的数据（灌完等 10 秒左右才检索得到）。
//
//	python3 /tmp/telemetry/seed_traces.py
//	TELEMETRY_TEMPO_URL=http://127.0.0.1:13200 go test -tags integration -run Integration ./internal/data/tempo/
func TestIntegration(t *testing.T) {
	url := os.Getenv("TELEMETRY_TEMPO_URL")
	if url == "" {
		t.Skip("TELEMETRY_TEMPO_URL is not set")
	}
	h := tracetest.New(tc.KindTempo, url, func(r *biz.Registry, c *data.Client) { r.RegisterTrace(tc.KindTempo, New(c)) })
	tracetest.RunCommon(t, h)

	cond, conds, scopeOf := tracetest.Cond, tracetest.Conds, tracetest.Scope

	t.Run("不给 service", func(t *testing.T) {
		if res := h.MustSearch(t, tc.Unrestricted(), h.Query(""), true); res.Dropped != 0 {
			t.Fatalf("dropped %d", res.Dropped)
		}
		// 两个 Grant（|| 连接）：命中的 span 都在范围内，复核没有可丢的；摘要里只有范围内的服务。
		scope := scopeOf(conds(cond(tc.StdNamespace, "pay")), conds(cond(tc.StdCluster, "prod-b"), cond(tc.StdNamespace, "warehouse", "nowhere")))
		res := h.MustSearch(t, scope, h.Query(""), true)
		if res.Dropped != 0 {
			t.Fatalf("injection should leave nothing to drop, dropped %d", res.Dropped)
		}
		for _, tr := range res.Traces {
			if got := tracetest.Names(tr.Services); len(got) == 0 || !tracetest.Subset(got, "inventory", "payment") || tr.RootService != "" {
				t.Fatalf("summary = %+v", tr)
			}
		}
		// 范围内没有的服务：注入的条件让它查不到东西。
		if res := h.MustSearch(t, scopeOf(conds(cond(tc.StdNamespace, "pay"))), h.Query("frontend"), false); len(res.Traces) != 0 || res.Dropped != 0 {
			t.Fatalf("frontend under namespace=pay: %d traces, %d dropped", len(res.Traces), res.Dropped)
		}
		// 数据源没填映射的字段取 OTel 约定的资源属性键（tc.EffectiveMapping）：范围条件照样生效，不在范围内的查不到。
		h.Target.Spec.Mapping.Host = ""
		defer func() { h.Target.Spec.Mapping.Host = tracetest.Mapping.Host }()
		if res := h.MustSearch(t, scopeOf(conds(cond(tc.StdHost, "node-prod-a-1"))), h.Query(""), false); len(res.Traces) == 0 || res.Dropped != 0 {
			t.Fatalf("default host mapping: %d traces, %d dropped", len(res.Traces), res.Dropped)
		}
		if res := h.MustSearch(t, scopeOf(conds(cond(tc.StdHost, "no-such-node"))), h.Query(""), false); len(res.Traces) != 0 {
			t.Fatalf("host outside the scope matched %d traces", len(res.Traces))
		}
	})

	t.Run("范围内的服务与操作列表", func(t *testing.T) {
		for _, tt := range []struct {
			scope tc.Scope
			want  []string
		}{
			{scopeOf(conds(cond(tc.StdNamespace, "shop"))), []string{"cart", "checkout", "frontend"}},
			{scopeOf(conds(cond(tc.StdNamespace, "pay", "warehouse"))), []string{"inventory", "payment"}},
			{scopeOf(conds(cond(tc.StdCluster, "prod-a"), cond(tc.StdNamespace, "shop"), cond(tc.StdService, "cart", "payment"))), []string{"cart"}},
			// 两个合并不了的 Grant：各查一次取并集（拼成 || 会被 Tempo 整个忽略，返回全部服务）。
			{scopeOf(conds(cond(tc.StdNamespace, "pay")), conds(cond(tc.StdCluster, "prod-b"), cond(tc.StdService, "inventory", "cart"))), []string{"inventory", "payment"}},
			{scopeOf(conds(cond(tc.StdNamespace, "nowhere"))), []string{}},
		} {
			if got := h.Services(t, tt.scope); !slices.Equal(got, tt.want) {
				t.Errorf("services under %+v = %v, want %v", tt.scope, got, tt.want)
			}
		}
		scope := scopeOf(conds(cond(tc.StdNamespace, "pay")))
		if ops, err := h.Operations(scope, "payment"); err != nil || !slices.Equal(ops, []string{"Charge"}) {
			t.Fatalf("operations of payment = %v, %v", ops, err)
		}
		// cart 不受 service 条件限制，但它在范围外的命名空间里：操作列表为空。
		if ops, err := h.Operations(scope, "cart"); err != nil || len(ops) != 0 {
			t.Fatalf("operations of cart under namespace=pay = %v, %v", ops, err)
		}
	})

	t.Run("租户头", func(t *testing.T) {
		// 单租户的 Tempo 忽略 X-Scope-OrgID：这里只确认带上它不影响查询（多租户的拒绝路径没有环境可验）。
		h.Target.Spec.Tempo = &tc.TempoSpec{Tenant: "team-a"}
		defer func() { h.Target.Spec.Tempo = nil }()
		h.MustSearch(t, tc.Unrestricted(), h.Query("cart"), true)
	})
}
