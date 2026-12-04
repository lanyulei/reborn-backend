package events

import (
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
)

// ---------------------------------------------------------------------------
// monitor 域（biz_id=default）：内容体结构定义在 kit/monitorcontract（引擎与 core 共用）
// ---------------------------------------------------------------------------

// 告警通知事件名（沿用 kit/monitorcontract）。
const (
	MonitorAlertFiringEvent          = mc.EventAlertFiring
	MonitorAlertResolvedEvent        = mc.EventAlertResolved
	MonitorAlertEscalatedEvent       = mc.EventAlertEscalated
	MonitorSubscriptionFiringEvent   = mc.EventSubscriptionFiring
	MonitorSubscriptionResolvedEvent = mc.EventSubscriptionResolved
)

// MonitorAlertEvents 共用 MonitorAlert 载荷的五个事件名。
func MonitorAlertEvents() []string {
	return []string{
		MonitorAlertFiringEvent, MonitorAlertResolvedEvent, MonitorAlertEscalatedEvent,
		MonitorSubscriptionFiringEvent, MonitorSubscriptionResolvedEvent,
	}
}

// MonitorAlert 告警触发 / 恢复 / 升级 / 订阅通知的载荷（kit/monitorcontract.NotifyPayload）。
type MonitorAlert struct {
	// Event 事件名（MonitorAlertEvents 之一），不进载荷。
	Event string `json:"-"`
	mc.NotifyPayload
}

func (p MonitorAlert) EventName() string { return p.Event }

// Validate 事件名须为五个告警事件之一。
func (p MonitorAlert) Validate() error { return checkEventName(p.Event, MonitorAlertEvents()) }

// 平台自监控事件名（沿用 kit/monitorcontract）。
const (
	MonitorEngineDatasourceDownEvent = mc.EventEngineDatasourceDown
	MonitorEngineDatasourceUpEvent   = mc.EventEngineDatasourceUp
	MonitorEngineRuleFailingEvent    = mc.EventEngineRuleFailing
	MonitorEngineRuleRecoveredEvent  = mc.EventEngineRuleRecovered
)

// MonitorEngineEvents 共用 MonitorEngine 载荷的自监控事件名。
func MonitorEngineEvents() []string { return mc.EngineEventTypes() }

// MonitorEngine 平台自监控通知（数据源不可用 / 恢复、规则持续评估失败 / 恢复）的载荷
// （kit/monitorcontract.EngineEventPayload）。
type MonitorEngine struct {
	// Event 事件名（MonitorEngineEvents 之一），不进载荷。
	Event string `json:"-"`
	mc.EngineEventPayload
}

func (p MonitorEngine) EventName() string { return p.Event }

// Validate 事件名须为自监控事件之一。
func (p MonitorEngine) Validate() error { return checkEventName(p.Event, MonitorEngineEvents()) }

// ---------------------------------------------------------------------------
// job 域（biz_id=default）
// ---------------------------------------------------------------------------

// JobExecutionFinishedEvent 作业执行结束（通知执行人）。
const JobExecutionFinishedEvent = "job.execution.finished"

// JobExecutionFinished job.execution.finished 的载荷。
type JobExecutionFinished struct {
	// ExecutionID 执行 ID。
	ExecutionID string `json:"execution_id"`
	// Name 作业名称。
	Name string `json:"name"`
	// Kind 执行种类码（jobcontract.Kind*）。
	Kind int32 `json:"kind"`
	// Status 结束状态码（jobcontract.Status*）；StatusText 中文说明。
	Status     int32  `json:"status"`
	StatusText string `json:"status_text"`
	// Error 失败原因。
	Error string `json:"error"`
	// Trigger 触发方式码（jobcontract.Trigger*）；TriggerText 中文说明。
	Trigger     int32  `json:"trigger"`
	TriggerText string `json:"trigger_text"`
	// HostTotal / HostOK / HostFailed / HostUnreachable 主机计数。
	HostTotal       int32 `json:"host_total"`
	HostOK          int32 `json:"host_ok"`
	HostFailed      int32 `json:"host_failed"`
	HostUnreachable int32 `json:"host_unreachable"`
	// Duration 执行时长文本（未开始过为「—」）。
	Duration string `json:"duration"`
	// URL 执行详情页地址。
	URL string `json:"url"`
}

func (JobExecutionFinished) EventName() string { return JobExecutionFinishedEvent }
