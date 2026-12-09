package events

// ---------------------------------------------------------------------------
// system 域
// ---------------------------------------------------------------------------

// PermissionChangeEvent 角色权限变更（SetGrants 同事务直插，biz_id=core）。
const PermissionChangeEvent = "permission.change"

// PermissionChange permission.change 的载荷。
type PermissionChange struct {
	// RoleID 被变更授权的角色 ID。
	RoleID string `json:"role_id"`
	// Operator 触发变更的用户 ID；内部触发时为空并省略。
	Operator string `json:"operator,omitempty"`
}

func (PermissionChange) EventName() string { return PermissionChangeEvent }

// ---------------------------------------------------------------------------
// knowledge 域（biz_id=knowledge）
// ---------------------------------------------------------------------------

const (
	// KnowledgeReviewPendingEvent 文档提交审核，通知空间负责人。
	KnowledgeReviewPendingEvent = "knowledge.review_pending"
	// KnowledgeReviewDueEvent 文档复审到期（到期前与超期），通知文档负责人。
	KnowledgeReviewDueEvent = "knowledge.review_due"
	// KnowledgeReviewRejectedEvent 待审核的文档被驳回，通知提交人与文档负责人。
	KnowledgeReviewRejectedEvent = "knowledge.review_rejected"
	// KnowledgeReviewApprovedEvent 待审核的文档审核通过并发布，通知提交人与文档负责人。
	KnowledgeReviewApprovedEvent = "knowledge.review_approved"
)

// KnowledgeReviewPending knowledge.review_pending 的载荷。
type KnowledgeReviewPending struct {
	// DocumentID 文档 ID。
	DocumentID string `json:"documentId"`
	// Title 文档标题。
	Title string `json:"title"`
	// Space 所属空间名称。
	Space string `json:"space"`
	// Submitter 提交审核的用户 ID。
	Submitter string `json:"submitter"`
	// Path 站内相对路径（/knowledge/doc/<id>）。
	Path string `json:"path"`
}

func (KnowledgeReviewPending) EventName() string { return KnowledgeReviewPendingEvent }

// KnowledgeReviewDue knowledge.review_due 的载荷。
type KnowledgeReviewDue struct {
	// DocumentID 文档 ID。
	DocumentID string `json:"documentId"`
	// Title 文档标题。
	Title string `json:"title"`
	// Space 所属空间名称。
	Space string `json:"space"`
	// ReviewAt 复审到期时间（RFC 3339，UTC）。
	ReviewAt string `json:"reviewAt"`
	// Overdue 已超期（false = 到期前提醒）。
	Overdue bool `json:"overdue"`
	// Path 站内相对路径（/knowledge/doc/<id>）。
	Path string `json:"path"`
}

func (KnowledgeReviewDue) EventName() string { return KnowledgeReviewDueEvent }

// KnowledgeReviewResult knowledge.review_rejected / knowledge.review_approved 的载荷（事件名由 Approved 决定）。
type KnowledgeReviewResult struct {
	// DocumentID 文档 ID。
	DocumentID string `json:"documentId"`
	// Title 文档标题。
	Title string `json:"title"`
	// Space 所属空间名称。
	Space string `json:"space"`
	// Reviewer 审核人的用户 ID。
	Reviewer string `json:"reviewer"`
	// Approved 审核通过（false = 驳回）。
	Approved bool `json:"approved"`
	// Note 审核意见（驳回必填，通过时可为空）。
	Note string `json:"note"`
	// Path 站内相对路径（/knowledge/doc/<id>）。
	Path string `json:"path"`
}

func (p KnowledgeReviewResult) EventName() string {
	if p.Approved {
		return KnowledgeReviewApprovedEvent
	}
	return KnowledgeReviewRejectedEvent
}

// ---------------------------------------------------------------------------
// workflow 域（biz_id=default）
// ---------------------------------------------------------------------------

const (
	// WorkflowTaskAssignedEvent 有任务待处理。
	WorkflowTaskAssignedEvent = "workflow.task.assigned"
	// WorkflowTaskCCEvent 抄送。
	WorkflowTaskCCEvent = "workflow.task.cc"
	// WorkflowInstanceFinishedEvent 流程结束（通知发起人）。
	WorkflowInstanceFinishedEvent = "workflow.instance.finished"
	// WorkflowTaskRemindEvent 任务催办。
	WorkflowTaskRemindEvent = "workflow.task.remind"
	// WorkflowServiceFailedEvent 服务任务最终失败（通知流程管理员）。
	WorkflowServiceFailedEvent = "workflow.service.failed"
)

// WorkflowInstance 流程通知的公共内容体（五种流程事件同形）。
type WorkflowInstance struct {
	// InstanceID 流程实例 ID。
	InstanceID string `json:"instanceId"`
	// Title 实例标题。
	Title string `json:"title"`
	// DefinitionName 流程定义名称。
	DefinitionName string `json:"definitionName"`
	// NodeName 产生通知的节点名称（实例结束通知为空）。
	NodeName string `json:"nodeName"`
	// TaskID 相关任务 ID（没有任务的通知为空）。
	TaskID string `json:"taskId"`
	// Status 实例状态码（workflow 域 Instance* 常量）。
	Status int32 `json:"status"`
	// Initiator 发起人用户 ID。
	Initiator string `json:"initiator"`
	// BusinessType / BusinessID 顶层流程所挂的业务对象（独立发起为空）。
	BusinessType string `json:"businessType"`
	BusinessID   string `json:"businessId"`
}

// WorkflowTaskAssigned workflow.task.assigned 的载荷。
type WorkflowTaskAssigned struct{ WorkflowInstance }

func (WorkflowTaskAssigned) EventName() string { return WorkflowTaskAssignedEvent }

// WorkflowTaskCC workflow.task.cc 的载荷。
type WorkflowTaskCC struct{ WorkflowInstance }

func (WorkflowTaskCC) EventName() string { return WorkflowTaskCCEvent }

// WorkflowInstanceFinished workflow.instance.finished 的载荷。
type WorkflowInstanceFinished struct{ WorkflowInstance }

func (WorkflowInstanceFinished) EventName() string { return WorkflowInstanceFinishedEvent }

// WorkflowTaskRemind workflow.task.remind 的载荷。
type WorkflowTaskRemind struct{ WorkflowInstance }

func (WorkflowTaskRemind) EventName() string { return WorkflowTaskRemindEvent }

// WorkflowServiceFailed workflow.service.failed 的载荷。
type WorkflowServiceFailed struct{ WorkflowInstance }

func (WorkflowServiceFailed) EventName() string { return WorkflowServiceFailedEvent }

// ---------------------------------------------------------------------------
// ticket 域（biz_id=default）
// ---------------------------------------------------------------------------

const (
	// TicketSLABreachedEvent 工单响应 / 解决超时。
	TicketSLABreachedEvent = "ticket.sla.breached"
	// TicketActionFailedEvent 审批通过后的自动动作最终失败。
	TicketActionFailedEvent = "ticket.action.failed"
)

// TicketSLABreached ticket.sla.breached 的载荷。
type TicketSLABreached struct {
	// TicketID 工单 ID。
	TicketID string `json:"ticketId"`
	// Number 工单编号。
	Number string `json:"number"`
	// Title 工单标题。
	Title string `json:"title"`
	// Kind 超时类型：response（响应超时）/ resolve（解决超时）。
	Kind string `json:"kind"`
	// Creator 提单人用户 ID。
	Creator string `json:"creator"`
}

func (TicketSLABreached) EventName() string { return TicketSLABreachedEvent }

// TicketActionFailed ticket.action.failed 的载荷。
type TicketActionFailed struct {
	// TicketID 工单 ID。
	TicketID string `json:"ticketId"`
	// Number 工单编号。
	Number string `json:"number"`
	// Title 工单标题。
	Title string `json:"title"`
	// Kind 自动动作种类（模板上登记的 ActionHandler 名）。
	Kind string `json:"kind"`
	// Message 失败原因（已截短）。
	Message string `json:"message"`
	// Creator 提单人用户 ID。
	Creator string `json:"creator"`
}

func (TicketActionFailed) EventName() string { return TicketActionFailedEvent }
