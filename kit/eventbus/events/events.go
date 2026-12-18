// Package events 各主题的载荷结构与主题名：发布方与消费方引用同一份（与各 *contract 包一个做法）。
// 只加字段不改字段；改语义就换主题名。
package events

import (
	"encoding/json"
)

// 生产者名（事件主题的第二段）。
const (
	ProducerCore    = "core"
	ProducerMonitor = "monitor"
	ProducerJob     = "job"
	ProducerCicd    = "cicd"
)

// 主题名（事件主题的第三段起）。
const (
	// TopicMonitorEngineEvent 监控引擎的平台自监控事件（数据源持续不可用 / 规则持续评估失败及其恢复）。
	TopicMonitorEngineEvent = "engine.event"
	// TopicMonitorAlertAction 监控引擎入队了新的事件动作（只做唤醒：动作本身在 monitor_alert_action 表上）。
	TopicMonitorAlertAction = "alert.action"
	// TopicJobExecutionFinished 作业执行到达终态（含「结果未知」：延后一段宽限期发布）。
	TopicJobExecutionFinished = "execution.finished"
	// TopicCicdRunFinished 持续交付的运行到达终态（引擎在最后一个 runner 作业结算时发；core 自己结算的发布运行由 core 发）。
	TopicCicdRunFinished = "run.finished"
	// TopicCmdbCIChanged 资源实例在 core 里发生了变更（新建 / 更新 / 状态流转 / 删除 / 恢复 / 彻底删除 / 关联变化），
	// 与 cmdb_ci_history 同事务发出；只做唤醒（消费方按需回查），同步服务写入的变更不经此主题（消费方保留轮询兜底）。
	TopicCmdbCIChanged = "cmdb.ci.changed"
	// TopicCmdbCISynced 采集对账改了同步资源的属性。资源管理数据面在对账语句里写 cmdb_event_outbox，由 core 的
	// relay 代发（生产者记 core）；只做唤醒，带云上标识与采集源，消费方不必回查。
	TopicCmdbCISynced = "cmdb.ci.synced"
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

// CmdbCIChanged reborn.core.cmdb.ci.changed 的载荷：资源 ID 与动作（cmdb_ci_history.action 的取值）。
type CmdbCIChanged struct {
	CIID   string `json:"ciId"`
	Action string `json:"action"`
}

// CmdbCISynced reborn.core.cmdb.ci.synced 的载荷：被对账改了属性的资源、它在云上的标识与采集它的采集源。
type CmdbCISynced struct {
	CIID       string `json:"ciId"`
	ExternalID string `json:"externalId"`
	SourceID   string `json:"sourceId"`
}

// CicdRunFinished reborn.cicd.run.finished / reborn.core.run.finished 的载荷。只带标识与发布时的状态：消费方按 ID 回查并以
// 「尚未处理」为门闩。
type CicdRunFinished struct {
	RunID     string `json:"runId"`
	Status    int32  `json:"status"`
	ReleaseID string `json:"releaseId,omitempty"`
}
