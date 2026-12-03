package server

import (
	"context"
	"fmt"
	"time"

	bizagent "github.com/lanyulei/reborn/backend/ai/internal/biz/agent"
	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/loop"
	"github.com/lanyulei/reborn/backend/kit/workq"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/prometheus"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

// Metrics AI 数据面可观测指标（OTel → Prometheus /metrics），指标名前缀 ai_。标签只有固定枚举值，不含用户、会话等
// 高基数或敏感内容。实现 loop.Recorder、bizagent.Metrics、eventbus.Recorder、workq.Recorder。
type Metrics struct {
	provider *sdkmetric.MeterProvider
	meter    metric.Meter

	loopRuns    metric.Int64Counter
	loopItems   metric.Int64Counter
	agentTasks  metric.Int64Counter
	agentStage  metric.Float64Histogram
	agentModel  metric.Int64Counter
	agentTokens metric.Int64Counter
	busPub      metric.Int64Counter
	busCons     metric.Int64Counter
	queue       metric.Int64Counter
}

var (
	_ loop.Recorder     = (*Metrics)(nil)
	_ bizagent.Metrics  = (*Metrics)(nil)
	_ eventbus.Recorder = (*Metrics)(nil)
	_ workq.Recorder    = (*Metrics)(nil)
)

// backlogTimeout 抓取时现查积压的时限。
const backlogTimeout = 2 * time.Second

// NewMetrics 构造指标与导出器，并把进程级钩子（总线、队列）指向它。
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
	if m.agentTasks, err = meter.Int64Counter("ai_agent_tasks_total", metric.WithDescription("ops agent tasks reaching a terminal status")); err != nil {
		return nil, nil, err
	}
	if m.agentStage, err = meter.Float64Histogram("ai_agent_stage_seconds", metric.WithDescription("ops agent stage duration by stage and status")); err != nil {
		return nil, nil, err
	}
	if m.agentModel, err = meter.Int64Counter("ai_agent_model_failures_total", metric.WithDescription("model-side failures by kind (rejected / unavailable / complete)")); err != nil {
		return nil, nil, err
	}
	if m.agentTokens, err = meter.Int64Counter("ai_agent_tokens_total", metric.WithDescription("token usage by kind (prompt / completion), agent tasks and one-shot completions")); err != nil {
		return nil, nil, err
	}
	if m.busPub, err = meter.Int64Counter("ai_bus_published_total", metric.WithDescription("events relayed to the bus by producer, topic and result")); err != nil {
		return nil, nil, err
	}
	if m.busCons, err = meter.Int64Counter("ai_bus_consumed_total", metric.WithDescription("bus events settled by consumer and outcome")); err != nil {
		return nil, nil, err
	}
	if m.queue, err = meter.Int64Counter("ai_queue_outcomes_total", metric.WithDescription("work queue item outcomes by queue")); err != nil {
		return nil, nil, err
	}
	eventbus.SetRecorder(m)
	workq.SetRecorder(m)
	return m, func() {
		eventbus.SetRecorder(nil)
		workq.SetRecorder(nil)
		_ = provider.Shutdown(context.Background())
	}, nil
}

// Backlog 积压数据源（worker 提供）：队列名 → 待处理条数与最早一条已等待的秒数。
type Backlog interface {
	Backlogs(ctx context.Context) (counts map[string]int64, oldestSeconds map[string]float64, err error)
}

// observe 登记按需采集的积压指标。
func (m *Metrics) observe(backlog Backlog) error {
	if backlog == nil {
		return nil
	}
	count, err := m.meter.Int64ObservableGauge("ai_loop_backlog", metric.WithDescription("pending items per dequeuing loop"))
	if err != nil {
		return err
	}
	oldest, err := m.meter.Float64ObservableGauge("ai_loop_backlog_oldest_seconds", metric.WithDescription("age of the oldest pending item per dequeuing loop"))
	if err != nil {
		return err
	}
	_, err = m.meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		ctx, cancel := context.WithTimeout(ctx, backlogTimeout)
		defer cancel()
		counts, ages, err := backlog.Backlogs(ctx)
		if err != nil {
			return nil //nolint:nilerr // 抓取不因数据库抖动失败；没有样本即可见。
		}
		for name, n := range counts {
			o.ObserveInt64(count, n, metric.WithAttributes(attribute.String("loop", name)))
			o.ObserveFloat64(oldest, ages[name], metric.WithAttributes(attribute.String("loop", name)))
		}
		return nil
	}, count, oldest)
	return err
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

// TaskFinished implements bizagent.Metrics.
func (m *Metrics) TaskFinished(ctx context.Context, status string) {
	m.agentTasks.Add(ctx, 1, metric.WithAttributes(attribute.String("status", status)))
}

// StageFinished implements bizagent.Metrics.
func (m *Metrics) StageFinished(ctx context.Context, stage, status string, d time.Duration) {
	m.agentStage.Record(ctx, d.Seconds(), metric.WithAttributes(attribute.String("stage", stage), attribute.String("status", status)))
}

// ModelFailure implements bizagent.Metrics.
func (m *Metrics) ModelFailure(ctx context.Context, kind string) {
	m.agentModel.Add(ctx, 1, metric.WithAttributes(attribute.String("kind", kind)))
}

// Tokens implements bizagent.Metrics.
func (m *Metrics) Tokens(ctx context.Context, prompt, completion int64) {
	if prompt > 0 {
		m.agentTokens.Add(ctx, prompt, metric.WithAttributes(attribute.String("kind", "prompt")))
	}
	if completion > 0 {
		m.agentTokens.Add(ctx, completion, metric.WithAttributes(attribute.String("kind", "completion")))
	}
}

// Published implements eventbus.Recorder.
func (m *Metrics) Published(ctx context.Context, producer, topic string, err error) {
	result := "ok"
	if err != nil {
		result = "error"
	}
	m.busPub.Add(ctx, 1, metric.WithAttributes(attribute.String("producer", producer), attribute.String("topic", topic), attribute.String("result", result)))
}

// Consumed implements eventbus.Recorder.
func (m *Metrics) Consumed(ctx context.Context, consumer string, outcome eventbus.Outcome) {
	m.busCons.Add(ctx, 1, metric.WithAttributes(attribute.String("consumer", consumer), attribute.String("outcome", string(outcome))))
}

// RecordOutcome implements workq.Recorder.
func (m *Metrics) RecordOutcome(ctx context.Context, queue string, outcome workq.Outcome) {
	m.queue.Add(ctx, 1, metric.WithAttributes(attribute.String("queue", queue), attribute.String("outcome", string(outcome))))
}
