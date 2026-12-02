package server

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/lanyulei/reborn/backend/kit/eventbus"

	"github.com/lanyulei/reborn/backend/kit/workq"

	bizworkflow "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/prometheus"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

// backlogTimeout 抓取时现查的指标（作业积压、表增长观测）单次查询的时限（抓取不应被数据库拖住）；
// 存活探针同用。
const backlogTimeout = 2 * time.Second

// Pinger 存活探测依赖（由 data 层实现）。
type Pinger interface {
	Ping(ctx context.Context) error
}

// BusHealth 事件总线连通性（Pinger 的实现可选地同时实现它）；未接入总线恒为 nil。
type BusHealth interface {
	BusHealthy() error
}

// TableStats 增长观测数据源（只读）：返回增长观测清单内各表的估算行数（表名 → 估算行数）。
// 清单与查询都在 data 层（core/internal/data/table_stats.go），由 data 层实现、在组合根 wire.Bind
// （同 Pinger）。返回值只用内建类型：server 与 data 互不 import（depguard），实现侧不必引用本包。
type TableStats interface {
	TableRowEstimates(ctx context.Context) (map[string]int64, error)
}

// BacklogStats 后台循环积压数据源（只读）：返回各队列待处理条数与最早一条已等待的秒数（队列名 → 值）。
// 队列清单与查询在 data 层（core/internal/data/backlog_stats.go），同 TableStats 由组合根 wire.Bind。
type BacklogStats interface {
	LoopBacklogs(ctx context.Context) (counts map[string]int64, oldestSeconds map[string]float64, err error)
}

// Metrics 可观测指标（OTel → Prometheus /metrics）：
//   - core_loop_runs_total{loop,result} / core_loop_items_total{loop}：各后台循环的迭代次数与处理条数；
//   - core_workflow_jobs_overdue：到期超过一分钟仍没人处理的流程作业数（worker 角色没起来或处理不过来时上涨）；
//   - core_workflow_jobs_overdue_seconds：其中最早一条已经拖了多久；
//   - core_workflow_jobs_dead：处于死信、等待人工处理的流程作业数；
//   - core_table_rows_estimate{table}：只增不删 / 没有保留期清理的表的估算行数（观察增长趋势用，不是精确计数）；
//   - core_loop_backlog{loop} / core_loop_backlog_oldest_seconds{loop}：各出队循环的待处理条数与最早一条已等待的秒数
//     （loop 取值与 core_loop_runs_total 的 loop 标签一致，便于把"处理了多少"和"还剩多少"对着看）；
//   - core_queue_outcomes_total{queue,outcome}：kit/workq 队列每条的处置结果（done / retried / dropped / released / skipped），
//     放弃率上涨比积压上涨更早说明处理出了问题；
//   - core_bus_published_total{producer,topic,result} / core_bus_consumed_total{consumer,outcome}：事件总线的发布与消费。
type Metrics struct {
	provider *sdkmetric.MeterProvider
	loopRuns metric.Int64Counter
	items    metric.Int64Counter
	outcomes metric.Int64Counter
	// 事件总线：relay 发布与消费端处置。
	busPublished metric.Int64Counter
	busConsumed  metric.Int64Counter
	// 运维 Agent：任务终态、阶段耗时、模型失败、token 用量（bizagent.Metrics）。
	agentTasks  metric.Int64Counter
	agentStage  metric.Float64Histogram
	agentModel  metric.Int64Counter
	agentTokens metric.Int64Counter
}

// NewMetrics 构造指标与导出器。积压指标与表增长观测指标在每次抓取时现查（前者一条走部分索引的聚合，
// 后者一条只读系统目录的估算查询），查询失败则本次不上报该指标（不让抓取整体失败）。
func NewMetrics(stats bizworkflow.JobStats, tables TableStats, backlogs BacklogStats) (*Metrics, func(), error) {
	exporter, err := prometheus.New()
	if err != nil {
		return nil, nil, fmt.Errorf("init prometheus exporter: %w", err)
	}
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(exporter))
	meter := provider.Meter("reborn/core")
	m := &Metrics{provider: provider}
	if m.loopRuns, err = meter.Int64Counter("core_loop_runs_total", metric.WithDescription("worker loop iterations by loop and result")); err != nil {
		return nil, nil, err
	}
	if m.items, err = meter.Int64Counter("core_loop_items_total", metric.WithDescription("items processed by worker loop")); err != nil {
		return nil, nil, err
	}
	if m.outcomes, err = meter.Int64Counter("core_queue_outcomes_total", metric.WithDescription("work queue item outcomes by queue (done / retried / dropped / released / skipped)")); err != nil {
		return nil, nil, err
	}
	workq.SetRecorder(m)
	if m.busPublished, err = meter.Int64Counter("core_bus_published_total", metric.WithDescription("events relayed to the bus by producer, topic and result")); err != nil {
		return nil, nil, err
	}
	if m.busConsumed, err = meter.Int64Counter("core_bus_consumed_total", metric.WithDescription("bus events settled by consumer and outcome (acked / retried / dead)")); err != nil {
		return nil, nil, err
	}
	eventbus.SetRecorder(m)
	if m.agentTasks, err = meter.Int64Counter("core_agent_tasks_total", metric.WithDescription("ops agent tasks reaching a terminal status, by status")); err != nil {
		return nil, nil, err
	}
	if m.agentStage, err = meter.Float64Histogram("core_agent_stage_seconds", metric.WithDescription("ops agent stage duration by stage and status"), metric.WithUnit("s")); err != nil {
		return nil, nil, err
	}
	if m.agentModel, err = meter.Int64Counter("core_agent_model_failures_total", metric.WithDescription("ops agent model-side failures by kind")); err != nil {
		return nil, nil, err
	}
	if m.agentTokens, err = meter.Int64Counter("core_agent_tokens_total", metric.WithDescription("ops agent token usage by kind (prompt / completion)")); err != nil {
		return nil, nil, err
	}
	overdue, err := meter.Int64ObservableGauge("core_workflow_jobs_overdue",
		metric.WithDescription("workflow jobs pending for more than a minute past their due time"))
	if err != nil {
		return nil, nil, err
	}
	oldest, err := meter.Float64ObservableGauge("core_workflow_jobs_overdue_seconds",
		metric.WithDescription("age in seconds of the oldest overdue workflow job"), metric.WithUnit("s"))
	if err != nil {
		return nil, nil, err
	}
	dead, err := meter.Int64ObservableGauge("core_workflow_jobs_dead",
		metric.WithDescription("workflow jobs in the dead-letter state awaiting manual handling"))
	if err != nil {
		return nil, nil, err
	}
	if _, err := meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		ctx, cancel := context.WithTimeout(ctx, backlogTimeout)
		defer cancel()
		b, err := stats.Backlog(ctx)
		if err != nil {
			return nil
		}
		o.ObserveInt64(overdue, b.Overdue)
		o.ObserveFloat64(oldest, b.OldestSeconds)
		o.ObserveInt64(dead, b.Dead)
		return nil
	}, overdue, oldest, dead); err != nil {
		return nil, nil, err
	}
	if err := registerTableRows(meter, tables); err != nil {
		return nil, nil, err
	}
	if err := registerLoopBacklogs(meter, backlogs); err != nil {
		return nil, nil, err
	}
	return m, func() {
		workq.SetRecorder(nil)
		eventbus.SetRecorder(nil)
		_ = provider.Shutdown(context.Background())
	}, nil
}

// Published implements eventbus.Recorder.
func (m *Metrics) Published(ctx context.Context, producer, topic string, err error) {
	if m == nil {
		return
	}
	result := "ok"
	if err != nil {
		result = "error"
	}
	m.busPublished.Add(ctx, 1, metric.WithAttributes(attribute.String("producer", producer), attribute.String("topic", topic), attribute.String("result", result)))
}

// Consumed implements eventbus.Recorder.
func (m *Metrics) Consumed(ctx context.Context, consumer string, outcome eventbus.Outcome) {
	if m == nil {
		return
	}
	m.busConsumed.Add(ctx, 1, metric.WithAttributes(attribute.String("consumer", consumer), attribute.String("outcome", string(outcome))))
}

// RecordOutcome implements workq.Recorder.
func (m *Metrics) RecordOutcome(ctx context.Context, queue string, outcome workq.Outcome) {
	if m == nil {
		return
	}
	m.outcomes.Add(ctx, 1, metric.WithAttributes(attribute.String("queue", queue), attribute.String("outcome", string(outcome))))
}

// tableRowsMetric 表增长观测指标名（标签 table = 表名）。
const tableRowsMetric = "core_table_rows_estimate"

// registerTableRows 注册表增长观测指标与它的抓取回调。这是保留期清理落地的第 (1) 步——只观测，不删任何
// 数据；为什么是估算值而不是精确的「可清理行数」见 core/internal/data/table_stats.go。
// 估值取 pg_class.reltuples（autovacuum / analyze 更新）：是估算值，用于观察增长趋势，不是精确计数。
// 与积压指标一样在抓取回调里现查、沿用 2 秒超时；查询失败则本次不上报、不让抓取失败（下次抓取再试）。
// 多副本各自现查同一份系统目录，读到的估值一致，没有共享状态。
func registerTableRows(meter metric.Meter, tables TableStats) error {
	gauge, err := meter.Int64ObservableGauge(tableRowsMetric,
		metric.WithDescription("estimated rows (pg_class.reltuples) of tables that only grow or whose cleanup is capped; an estimate for watching growth trends, not an exact count"))
	if err != nil {
		return err
	}
	_, err = meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		ctx, cancel := context.WithTimeout(ctx, backlogTimeout)
		defer cancel()
		estimates, err := tables.TableRowEstimates(ctx)
		if err != nil {
			return nil
		}
		for table, rows := range estimates {
			o.ObserveInt64(gauge, rows, metric.WithAttributes(attribute.String("table", table)))
		}
		return nil
	}, gauge)
	return err
}

// registerLoopBacklogs 注册各出队循环的积压指标与抓取回调。一条 UNION ALL 聚合（每段走各表的部分索引）
// 同时给出条数与最早一条的等待秒数：条数持续上涨说明处理不过来（或对应 SERVER_LOOPS 分组没起），等待秒数
// 是用户感受到的延迟。与表增长观测一样现查、沿用 2 秒超时；查询失败则本次不上报、不让抓取失败。
func registerLoopBacklogs(meter metric.Meter, backlogs BacklogStats) error {
	count, err := meter.Int64ObservableGauge("core_loop_backlog",
		metric.WithDescription("pending items waiting for each background loop"))
	if err != nil {
		return err
	}
	oldest, err := meter.Float64ObservableGauge("core_loop_backlog_oldest_seconds",
		metric.WithDescription("age in seconds of the oldest pending item of each background loop (0 when empty)"))
	if err != nil {
		return err
	}
	_, err = meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		ctx, cancel := context.WithTimeout(ctx, backlogTimeout)
		defer cancel()
		counts, ages, err := backlogs.LoopBacklogs(ctx)
		if err != nil {
			return nil
		}
		for name, n := range counts {
			attrs := metric.WithAttributes(attribute.String("loop", name))
			o.ObserveInt64(count, n, attrs)
			o.ObserveFloat64(oldest, ages[name], attrs)
		}
		return nil
	}, count, oldest)
	return err
}

// Record implements loop.Recorder；nil 接收者安全（测试装配可不带指标）。
func (m *Metrics) Record(ctx context.Context, name string, items int, err error) {
	if m == nil {
		return
	}
	result := "ok"
	if err != nil {
		result = "error"
	}
	m.loopRuns.Add(ctx, 1, metric.WithAttributes(attribute.String("loop", name), attribute.String("result", result)))
	if items > 0 {
		m.items.Add(ctx, int64(items), metric.WithAttributes(attribute.String("loop", name)))
	}
}

// TaskFinished implements bizagent.Metrics.
func (m *Metrics) TaskFinished(ctx context.Context, status string) {
	if m == nil {
		return
	}
	m.agentTasks.Add(ctx, 1, metric.WithAttributes(attribute.String("status", status)))
}

// StageFinished implements bizagent.Metrics.
func (m *Metrics) StageFinished(ctx context.Context, stage, status string, d time.Duration) {
	if m == nil {
		return
	}
	m.agentStage.Record(ctx, d.Seconds(), metric.WithAttributes(attribute.String("stage", stage), attribute.String("status", status)))
}

// ModelFailure implements bizagent.Metrics.
func (m *Metrics) ModelFailure(ctx context.Context, kind string) {
	if m == nil {
		return
	}
	m.agentModel.Add(ctx, 1, metric.WithAttributes(attribute.String("kind", kind)))
}

// Tokens implements bizagent.Metrics.
func (m *Metrics) Tokens(ctx context.Context, prompt, completion int64) {
	if m == nil {
		return
	}
	if prompt > 0 {
		m.agentTokens.Add(ctx, prompt, metric.WithAttributes(attribute.String("kind", "prompt")))
	}
	if completion > 0 {
		m.agentTokens.Add(ctx, completion, metric.WithAttributes(attribute.String("kind", "completion")))
	}
}

// probes 注册探活与指标端点（任何角色都有；不经鉴权中间件，不带业务数据）。
// 这两个端点只应对集群内的探针 / 采集器开放，不要经网关暴露到公网。
func probes(srv interface {
	HandleFunc(path string, h http.HandlerFunc)
	Handle(path string, h http.Handler)
}, pinger Pinger, metrics *Metrics,
) {
	srv.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if pinger != nil {
			ctx, cancel := context.WithTimeout(r.Context(), backlogTimeout)
			defer cancel()
			if err := pinger.Ping(ctx); err != nil {
				// 不回显底层错误（可能含连接串细节）；原因看服务日志。
				http.Error(w, "database unreachable", http.StatusServiceUnavailable)
				return
			}
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		// 事件总线断了管理台还能用：单独一个字段报出来，不把探活整体打成 503（设计稿 2.5）。
		if bh, ok := pinger.(BusHealth); ok && bh.BusHealthy() != nil {
			_, _ = w.Write([]byte("ok\nbus: unavailable"))
			return
		}
		_, _ = w.Write([]byte("ok"))
	})
	if metrics != nil {
		srv.Handle("/metrics", promhttp.Handler())
	}
}
