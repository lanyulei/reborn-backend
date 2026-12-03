// Package events 各主题的载荷结构与主题名：发布方与消费方引用同一份（与各 *contract 包一个做法）。
// 只加字段不改字段；改语义就换主题名。
package events

import "encoding/json"

// 生产者名（事件主题的第二段）。
const (
	ProducerCore    = "core"
	ProducerMonitor = "monitor"
	ProducerJob     = "job"
	ProducerAI      = "ai"
)

// 主题名（事件主题的第三段起）。
const (
	// TopicMonitorEngineEvent 监控引擎的平台自监控事件（数据源持续不可用 / 规则持续评估失败及其恢复）。
	TopicMonitorEngineEvent = "engine.event"
	// TopicMonitorAlertAction 监控引擎入队了新的事件动作（只做唤醒：动作本身在 monitor_alert_action 表上）。
	TopicMonitorAlertAction = "alert.action"
	// TopicJobExecutionFinished 作业执行到达终态（含「结果未知」：延后一段宽限期发布）。
	TopicJobExecutionFinished = "execution.finished"
	// TopicIncidentOpened 故障开出来了 / 等级上调（AI 服务据此按 Profile 起诊断任务）；
	// TopicIncidentPostmortem 复盘完成（AI 服务起「经验沉淀」任务，每个版本一次）。载荷都是 IncidentOpened。
	TopicIncidentOpened     = "incident.opened"
	TopicIncidentPostmortem = "incident.postmortem"
	// TopicAIRunnerAlert AI 服务的平台自监控（熔断 / 预算耗尽 / 运行器暂停）。
	TopicAIRunnerAlert = "runner.alert"
)

// MonitorEngineEvent reborn.monitor.engine.event 的载荷：即 monitor_engine_event 的一行。
type MonitorEngineEvent struct {
	ID       string          `json:"id"`
	Type     string          `json:"type"`
	ObjectID string          `json:"objectId"`
	DedupKey string          `json:"dedupKey"`
	Detail   json.RawMessage `json:"detail"`
}

// JobExecutionFinished reborn.job.execution.finished 的载荷。只带标识与发布时的状态：消费方按 ID 回查并以
// 「尚未通知」为门闩，所以重复 / 过期的事件不会多发通知。
type JobExecutionFinished struct {
	ExecutionID string `json:"executionId"`
	Status      int32  `json:"status"`
}

// IncidentOpened reborn.core.incident.opened / incident.postmortem 的载荷。
type IncidentOpened struct {
	IncidentID string `json:"incidentId"`
	Number     string `json:"number"`
	Title      string `json:"title,omitempty"`
	Severity   int32  `json:"severity"`
	BusinessID string `json:"businessId,omitempty"`
	RuleID     string `json:"ruleId,omitempty"`
	IsDrill    bool   `json:"isDrill,omitempty"`
	// Reason 入队原因：opened 故障开启 / escalated 等级上调 / postmortem 复盘完成。
	Reason string `json:"reason,omitempty"`
	// Kind 任务类型：diagnose（缺省）/ postmortem；Version 复盘版本（postmortem）。
	Kind    string `json:"kind,omitempty"`
	Version int32  `json:"version,omitempty"`
}

// AIRunnerAlert reborn.ai.runner.alert 的载荷。
type AIRunnerAlert struct {
	Kind  string `json:"kind"`
	Title string `json:"title"`
	Text  string `json:"text"`
	Dedup string `json:"dedup,omitempty"`
}
