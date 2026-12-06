package events

// ---------------------------------------------------------------------------
// agent 域（biz_id=default）：智能体运行有写操作待裁决、失败、成功。收件人 = Agent 定义的通知对象 + 手动发起人。
// ---------------------------------------------------------------------------

// 事件名。
const (
	// AgentRunWaitingEvent 运行挂起：有写操作等人裁决。
	AgentRunWaitingEvent = "agent.run.waiting"
	// AgentRunFailedEvent 运行失败。
	AgentRunFailedEvent = "agent.run.failed"
	// AgentRunSucceededEvent 运行成功（带结论）。
	AgentRunSucceededEvent = "agent.run.succeeded"
)

// AgentRun 运行通知的公共内容体。
type AgentRun struct {
	// RunID 运行 ID；AgentName / AgentTitle Agent 的名称与标题。
	RunID      string `json:"run_id"`
	AgentName  string `json:"agent_name"`
	AgentTitle string `json:"agent_title"`
	// TriggerText 触发方式中文（手动 / 定时 / 故障开启 / 告警触发 / 工单创建）。
	TriggerText string `json:"trigger_text"`
	// URL 运行详情页地址。
	URL string `json:"url"`
}

// AgentRunWaiting agent.run.waiting 的载荷。
type AgentRunWaiting struct {
	AgentRun
	// PendingTitle 挂起的写操作（中文名，没有则为工具名）；PendingIntent 模型给出的执行说明（可空）。
	PendingTitle  string `json:"pending_title"`
	PendingIntent string `json:"pending_intent"`
}

func (AgentRunWaiting) EventName() string { return AgentRunWaitingEvent }

// AgentRunFailed agent.run.failed 的载荷。
type AgentRunFailed struct {
	AgentRun
	// Error 失败原因。
	Error string `json:"error"`
}

func (AgentRunFailed) EventName() string { return AgentRunFailedEvent }

// AgentRunSucceeded agent.run.succeeded 的载荷。
type AgentRunSucceeded struct {
	AgentRun
	// Result 结论（截断后的文本）。
	Result string `json:"result"`
	// VerifyText 结论核验的中文说明（没有核验为空）。
	VerifyText string `json:"verify_text"`
}

func (AgentRunSucceeded) EventName() string { return AgentRunSucceededEvent }
