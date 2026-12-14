package server

import (
	"context"

	"github.com/lanyulei/reborn/backend/kit/loop"
	"github.com/lanyulei/reborn/backend/kit/obs"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Metrics 日志链路数据面可观测指标（OTel → Prometheus /metrics），指标名前缀 telemetry_。标签只有固定枚举值
// （操作名、结果 reason），不含数据源、用户、查询内容。底座 kit/obs.Meter 提供 telemetry_loop_runs_total /
// telemetry_loop_items_total（loop.Recorder）；本结构另实现 biz.Observer。
type Metrics struct {
	*obs.Meter
	queries metric.Int64Counter
	dropped metric.Int64Counter
	hidden  metric.Int64Counter
}

var (
	_ loop.Recorder = (*Metrics)(nil)
	_ biz.Observer  = (*Metrics)(nil)
)

// NewMetrics 构造指标与导出器。
func NewMetrics() (*Metrics, func(), error) {
	base, cleanup, err := obs.NewMeter("telemetry")
	if err != nil {
		return nil, nil, err
	}
	meter := base.Meter()
	m := &Metrics{Meter: base}
	if m.queries, err = meter.Int64Counter("telemetry_queries_total", metric.WithDescription("internal operations by op and outcome (ok or error reason)")); err != nil {
		return nil, nil, err
	}
	if m.dropped, err = meter.Int64Counter("telemetry_recheck_dropped_total",
		metric.WithDescription("rows / traces / spans dropped by the data scope recheck where the adapter injects the scope; non-zero means the injection leaks or the field mapping is off")); err != nil {
		return nil, nil, err
	}
	if m.hidden, err = meter.Int64Counter("telemetry_scope_hidden_total",
		metric.WithDescription("traces / spans hidden by the data scope on paths that filter by recheck only (trace details, Jaeger search); expected for restricted users")); err != nil {
		return nil, nil, err
	}
	return m, cleanup, nil
}

// Query implements biz.Observer.
func (m *Metrics) Query(ctx context.Context, op, outcome string) {
	m.queries.Add(ctx, 1, metric.WithAttributes(attribute.String("op", op), attribute.String("outcome", outcome)))
}

// Dropped implements biz.Observer.
func (m *Metrics) Dropped(ctx context.Context, op string, n int) {
	m.dropped.Add(ctx, int64(n), metric.WithAttributes(attribute.String("op", op)))
}

// Hidden implements biz.Observer.
func (m *Metrics) Hidden(ctx context.Context, op string, n int) {
	m.hidden.Add(ctx, int64(n), metric.WithAttributes(attribute.String("op", op)))
}
