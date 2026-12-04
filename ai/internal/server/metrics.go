package server

import (
	"context"
	"fmt"

	bizcomplete "github.com/lanyulei/reborn/backend/ai/internal/biz/complete"
	"github.com/lanyulei/reborn/backend/kit/loop"
	"github.com/lanyulei/reborn/backend/kit/workq"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/prometheus"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

// Metrics AI 数据面可观测指标（OTel → Prometheus /metrics），指标名前缀 ai_。标签只有固定枚举值，不含用户、会话等
// 高基数或敏感内容。实现 loop.Recorder、bizcomplete.Metrics、workq.Recorder。
type Metrics struct {
	provider *sdkmetric.MeterProvider
	meter    metric.Meter

	loopRuns      metric.Int64Counter
	loopItems     metric.Int64Counter
	modelFailures metric.Int64Counter
	tokens        metric.Int64Counter
	queue         metric.Int64Counter
}

var (
	_ loop.Recorder       = (*Metrics)(nil)
	_ bizcomplete.Metrics = (*Metrics)(nil)
	_ workq.Recorder      = (*Metrics)(nil)
)

// NewMetrics 构造指标与导出器，并把进程级钩子（队列）指向它。
func NewMetrics() (*Metrics, func(), error) {
	exporter, err := prometheus.New()
	if err != nil {
		return nil, nil, fmt.Errorf("init prometheus exporter: %w", err)
	}
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(exporter))
	meter := provider.Meter("reborn/ai")
	m := &Metrics{provider: provider, meter: meter}
	if m.loopRuns, err = meter.Int64Counter("ai_loop_runs_total", metric.WithDescription("worker loop iterations by loop and result")); err != nil {
		return nil, nil, err
	}
	if m.loopItems, err = meter.Int64Counter("ai_loop_items_total", metric.WithDescription("items processed by worker loop")); err != nil {
		return nil, nil, err
	}
	if m.modelFailures, err = meter.Int64Counter("ai_model_failures_total", metric.WithDescription("model-side failures by kind")); err != nil {
		return nil, nil, err
	}
	if m.tokens, err = meter.Int64Counter("ai_tokens_total", metric.WithDescription("token usage by kind (prompt / completion) of one-shot completions")); err != nil {
		return nil, nil, err
	}
	if m.queue, err = meter.Int64Counter("ai_queue_outcomes_total", metric.WithDescription("work queue item outcomes by queue")); err != nil {
		return nil, nil, err
	}
	workq.SetRecorder(m)
	return m, func() {
		workq.SetRecorder(nil)
		_ = provider.Shutdown(context.Background())
	}, nil
}

// Record implements loop.Recorder.
func (m *Metrics) Record(ctx context.Context, name string, items int, err error) {
	result := "ok"
	if err != nil {
		result = "error"
	}
	m.loopRuns.Add(ctx, 1, metric.WithAttributes(attribute.String("loop", name), attribute.String("result", result)))
	if items > 0 {
		m.loopItems.Add(ctx, int64(items), metric.WithAttributes(attribute.String("loop", name)))
	}
}

// ModelFailure implements bizcomplete.Metrics.
func (m *Metrics) ModelFailure(ctx context.Context, kind string) {
	m.modelFailures.Add(ctx, 1, metric.WithAttributes(attribute.String("kind", kind)))
}

// Tokens implements bizcomplete.Metrics.
func (m *Metrics) Tokens(ctx context.Context, prompt, completion int64) {
	if prompt > 0 {
		m.tokens.Add(ctx, prompt, metric.WithAttributes(attribute.String("kind", "prompt")))
	}
	if completion > 0 {
		m.tokens.Add(ctx, completion, metric.WithAttributes(attribute.String("kind", "completion")))
	}
}

// RecordOutcome implements workq.Recorder.
func (m *Metrics) RecordOutcome(ctx context.Context, queue string, outcome workq.Outcome) {
	m.queue.Add(ctx, 1, metric.WithAttributes(attribute.String("queue", queue), attribute.String("outcome", string(outcome))))
}
