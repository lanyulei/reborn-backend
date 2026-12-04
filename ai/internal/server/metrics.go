package server

import (
	"context"

	bizcomplete "github.com/lanyulei/reborn/backend/ai/internal/biz/complete"
	"github.com/lanyulei/reborn/backend/kit/loop"
	"github.com/lanyulei/reborn/backend/kit/obs"
	"github.com/lanyulei/reborn/backend/kit/workq"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Metrics AI 数据面可观测指标（OTel → Prometheus /metrics），指标名前缀 ai_。标签只有固定枚举值，不含用户、会话等
// 高基数或敏感内容。底座 kit/obs.Meter 提供 ai_loop_runs_total / ai_loop_items_total（loop.Recorder）与
// ai_queue_outcomes_total（workq.Recorder，进程级钩子）；本结构另实现 bizcomplete.Metrics。
type Metrics struct {
	*obs.Meter
	modelFailures metric.Int64Counter
	tokens        metric.Int64Counter
}

var (
	_ loop.Recorder       = (*Metrics)(nil)
	_ bizcomplete.Metrics = (*Metrics)(nil)
	_ workq.Recorder      = (*Metrics)(nil)
)

// NewMetrics 构造指标与导出器，并把进程级钩子（队列）指向它。
func NewMetrics() (*Metrics, func(), error) {
	base, cleanup, err := obs.NewMeter("ai")
	if err != nil {
		return nil, nil, err
	}
	meter := base.Meter()
	m := &Metrics{Meter: base}
	if m.modelFailures, err = meter.Int64Counter("ai_model_failures_total", metric.WithDescription("model-side failures by kind")); err != nil {
		return nil, nil, err
	}
	if m.tokens, err = meter.Int64Counter("ai_tokens_total", metric.WithDescription("token usage by kind (prompt / completion) of one-shot completions")); err != nil {
		return nil, nil, err
	}
	return m, cleanup, nil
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
