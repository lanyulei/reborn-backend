package server

import (
	"context"

	bizassistant "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	bizcomplete "github.com/lanyulei/reborn/backend/ai/internal/biz/complete"
	"github.com/lanyulei/reborn/backend/kit/loop"
	"github.com/lanyulei/reborn/backend/kit/obs"
	"github.com/lanyulei/reborn/backend/kit/workq"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Metrics AI 数据面可观测指标（OTel → Prometheus /metrics），指标名前缀 ai_。标签只有固定枚举值，不含用户、会话等
// 高基数或敏感内容。底座 kit/obs.Meter 提供 ai_loop_runs_total / ai_loop_items_total（loop.Recorder）与
// ai_queue_outcomes_total（workq.Recorder，进程级钩子）；本结构另实现 bizcomplete.Metrics 与 bizassistant.Metrics。
type Metrics struct {
	*obs.Meter
	modelFailures metric.Int64Counter
	tokens        metric.Int64Counter
	// 助手运行：模型步数、工具终态（按来源与状态）、上下文压缩结果。
	steps       metric.Int64Counter
	toolResults metric.Int64Counter
	compactions metric.Int64Counter
	guards      metric.Int64Counter
}

var (
	_ loop.Recorder        = (*Metrics)(nil)
	_ bizcomplete.Metrics  = (*Metrics)(nil)
	_ bizassistant.Metrics = (*Metrics)(nil)
	_ workq.Recorder       = (*Metrics)(nil)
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
	if m.tokens, err = meter.Int64Counter("ai_tokens_total", metric.WithDescription("token usage by kind (prompt / completion) and purpose (complete / assistant)")); err != nil {
		return nil, nil, err
	}
	if m.steps, err = meter.Int64Counter("ai_assistant_steps_total", metric.WithDescription("model calls made by assistant runs")); err != nil {
		return nil, nil, err
	}
	if m.toolResults, err = meter.Int64Counter("ai_assistant_tool_results_total", metric.WithDescription("assistant tool call outcomes by source and status")); err != nil {
		return nil, nil, err
	}
	if m.compactions, err = meter.Int64Counter("ai_assistant_compactions_total", metric.WithDescription("context compaction attempts by result")); err != nil {
		return nil, nil, err
	}
	if m.guards, err = meter.Int64Counter("ai_assistant_guards_total",
		metric.WithDescription("kernel guard actions by kind (arg_invalid / repeat_blocked / escalated / auto_approved / verify_passed / verify_failed)")); err != nil {
		return nil, nil, err
	}
	return m, cleanup, nil
}

// Guard implements bizassistant.Metrics.
func (m *Metrics) Guard(ctx context.Context, kind string) {
	m.guards.Add(ctx, 1, metric.WithAttributes(attribute.String("kind", kind)))
}

// ModelStep implements bizassistant.Metrics.
func (m *Metrics) ModelStep(ctx context.Context, prompt, completion int64) {
	m.steps.Add(ctx, 1)
	if prompt > 0 {
		m.tokens.Add(ctx, prompt, metric.WithAttributes(attribute.String("kind", "prompt"), attribute.String("purpose", "assistant")))
	}
	if completion > 0 {
		m.tokens.Add(ctx, completion, metric.WithAttributes(attribute.String("kind", "completion"), attribute.String("purpose", "assistant")))
	}
}

// ToolOutcome implements bizassistant.Metrics.
func (m *Metrics) ToolOutcome(ctx context.Context, source, status string) {
	m.toolResults.Add(ctx, 1, metric.WithAttributes(attribute.String("source", source), attribute.String("status", status)))
}

// Compaction implements bizassistant.Metrics.
func (m *Metrics) Compaction(ctx context.Context, result string) {
	m.compactions.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

// ModelFailure implements bizcomplete.Metrics.
func (m *Metrics) ModelFailure(ctx context.Context, kind string) {
	m.modelFailures.Add(ctx, 1, metric.WithAttributes(attribute.String("kind", kind)))
}

// Tokens implements bizcomplete.Metrics.
func (m *Metrics) Tokens(ctx context.Context, prompt, completion int64) {
	if prompt > 0 {
		m.tokens.Add(ctx, prompt, metric.WithAttributes(attribute.String("kind", "prompt"), attribute.String("purpose", "complete")))
	}
	if completion > 0 {
		m.tokens.Add(ctx, completion, metric.WithAttributes(attribute.String("kind", "completion"), attribute.String("purpose", "complete")))
	}
}
