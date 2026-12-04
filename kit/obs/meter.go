// Package obs 是各进程共用的指标底座（OTel → Prometheus 全局注册表，/metrics 由 httpx.NewPlaneServer 暴露）：
// 一个 MeterProvider、后台循环与工作队列的两组通用计数器，以及给服务登记自己指标的 Meter。
// 指标名以服务名为前缀（<svc>_loop_runs_total 等），与各服务此前各写一份时完全一致。仅 server 层 import。
package obs

import (
	"context"
	"fmt"

	"github.com/lanyulei/reborn/backend/kit/loop"
	"github.com/lanyulei/reborn/backend/kit/workq"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/prometheus"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

// Meter 进程级指标底座。实现 loop.Recorder（<svc>_loop_runs_total{loop,result} / <svc>_loop_items_total{loop}）
// 与 workq.Recorder（<svc>_queue_outcomes_total{queue,outcome}）；NewMeter 同时把它装成 workq 的全进程钩子。
// 各服务的 Metrics 嵌入它，用 Meter() 登记自己的指标（名字同样带服务名前缀）。
type Meter struct {
	provider  *sdkmetric.MeterProvider
	meter     metric.Meter
	loopRuns  metric.Int64Counter
	loopItems metric.Int64Counter
	outcomes  metric.Int64Counter
}

var (
	_ loop.Recorder  = (*Meter)(nil)
	_ workq.Recorder = (*Meter)(nil)
)

// NewMeter 构造指标底座；service 是指标名前缀（notify / monitor / job / cmdb / k8s / ai / core）。
// 返回的 cleanup 卸下 workq 钩子并关闭 provider。
func NewMeter(service string) (*Meter, func(), error) {
	exporter, err := prometheus.New()
	if err != nil {
		return nil, nil, fmt.Errorf("init prometheus exporter: %w", err)
	}
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(exporter))
	meter := provider.Meter("reborn/" + service)
	m := &Meter{provider: provider, meter: meter}
	if m.loopRuns, err = meter.Int64Counter(service+"_loop_runs_total", metric.WithDescription("worker loop iterations by loop and result")); err != nil {
		return nil, nil, err
	}
	if m.loopItems, err = meter.Int64Counter(service+"_loop_items_total", metric.WithDescription("items processed by worker loop")); err != nil {
		return nil, nil, err
	}
	if m.outcomes, err = meter.Int64Counter(service+"_queue_outcomes_total", metric.WithDescription("work queue item outcomes by queue (done / retried / dropped / released / skipped)")); err != nil {
		return nil, nil, err
	}
	workq.SetRecorder(m)
	return m, func() {
		workq.SetRecorder(nil)
		_ = provider.Shutdown(context.Background())
	}, nil
}

// Meter 返回服务的 OTel Meter，供登记自己的指标（名称须带服务名前缀）。
func (m *Meter) Meter() metric.Meter { return m.meter }

// Record implements loop.Recorder；nil 接收者安全（测试装配可不带指标）。
func (m *Meter) Record(ctx context.Context, name string, items int, err error) {
	if m == nil {
		return
	}
	result := "ok"
	if err != nil {
		result = "error"
	}
	m.loopRuns.Add(ctx, 1, metric.WithAttributes(attribute.String("loop", name), attribute.String("result", result)))
	if items > 0 {
		m.loopItems.Add(ctx, int64(items), metric.WithAttributes(attribute.String("loop", name)))
	}
}

// RecordOutcome implements workq.Recorder；nil 接收者安全。
func (m *Meter) RecordOutcome(ctx context.Context, queue string, outcome workq.Outcome) {
	if m == nil {
		return
	}
	m.outcomes.Add(ctx, 1, metric.WithAttributes(attribute.String("queue", queue), attribute.String("outcome", string(outcome))))
}
