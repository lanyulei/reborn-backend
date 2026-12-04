package obs

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/workq"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// 指标名带服务名前缀；loop / workq 两组计数器与自定义指标都能从 /metrics 抓到；nil 接收者不 panic。
func TestNewMeter(t *testing.T) {
	m, cleanup, err := NewMeter("probe")
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	ctx := context.Background()
	m.Record(ctx, "sweep", 3, nil)
	m.Record(ctx, "purge", 0, errors.New("boom"))
	m.RecordOutcome(ctx, "q", workq.OutcomeDone)
	extra, err := m.Meter().Int64Counter("probe_custom_total")
	if err != nil {
		t.Fatal(err)
	}
	extra.Add(ctx, 1)
	var none *Meter
	none.Record(ctx, "x", 1, nil)
	none.RecordOutcome(ctx, "x", workq.OutcomeDone)

	rec := httptest.NewRecorder()
	promhttp.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		`probe_loop_runs_total{loop="sweep",`, `probe_loop_items_total{loop="sweep",`, `result="error"`,
		"probe_queue_outcomes_total{", `outcome="done"`, `queue="q"`, "probe_custom_total",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics output lacks %q:\n%s", want, body)
		}
	}
}
