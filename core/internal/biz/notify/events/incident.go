package events

// ---------------------------------------------------------------------------
// incident 域（biz_id=default）：event_type = incident.<s1|s2|s3|s4>.<动作>，等级编入第二段，
// 订阅 / 路由可按等级匹配。
// ---------------------------------------------------------------------------

// incidentEventPrefix 故障事件名的第一段（不是业务命名空间：故障事件写在缺省命名空间下）。
const incidentEventPrefix = "incident"

// 动作段。
const (
	IncidentActionOpened          = "opened"
	IncidentActionEscalated       = "escalated"
	IncidentActionStale           = "stale"
	IncidentActionSeverityChanged = "severity_changed"
	IncidentActionStatusChanged   = "status_changed"
	IncidentActionUpdate          = "update"
	IncidentActionAssigned        = "assigned"
	IncidentActionProposal        = "proposal"
	IncidentActionReviewDue       = "review_due"
	IncidentActionMerged          = "merged"
	IncidentActionStorm           = "storm"
	IncidentActionEngine          = "engine"
)

// IncidentSeverityCode 等级 → 事件名第二段（s1-s4；越界按 s4）。
func IncidentSeverityCode(severity int32) string {
	if severity < 1 || severity > 4 {
		return "s4"
	}
	return [...]string{"s1", "s2", "s3", "s4"}[severity-1]
}

// IncidentEventType 故障通知事件名：incident.<s1-s4>.<动作>。
func IncidentEventType(severity int32, action string) string {
	return incidentEventPrefix + "." + IncidentSeverityCode(severity) + "." + action
}

// IncidentBase 故障通知内容体的公共字段（除 IncidentEngine 外每种故障通知都带）。
type IncidentBase struct {
	// IncidentID / Number / Title 故障标识。
	IncidentID string `json:"incident_id"`
	Number     string `json:"number"`
	Title      string `json:"title"`
	// Severity 等级 1-4（S1 最严重）；SeverityLabel 中文名。
	Severity      int32  `json:"severity"`
	SeverityLabel string `json:"severity_label"`
	// Status 状态码；StatusLabel 中文名。
	Status      int32  `json:"status"`
	StatusLabel string `json:"status_label"`
	// BusinessName 所属业务名（无为「—」）。
	BusinessName string `json:"business_name"`
	// CommanderName 指挥显示名（无为「未指定」）。
	CommanderName string `json:"commander_name"`
	// OccurTime 发生时间文本（2006-01-02 15:04:05 -07:00）。
	OccurTime string `json:"occur_time"`
	// AffectedCIs 受影响资源名（顿号分隔，至多 10 个，无为「—」）。
	AffectedCIs string `json:"affected_cis"`
	// AlertCount 关联告警数。
	AlertCount int `json:"alert_count"`
	// URL 故障详情页地址。
	URL string `json:"url"`
	// Drill 演练故障。
	Drill bool `json:"drill"`
	// ReviewDue 复盘截止时间文本（无为空）。
	ReviewDue string `json:"review_due"`
	// Action 动作段（IncidentAction*）。
	Action string `json:"action"`
	// ActorName 操作人显示名（系统触发为「系统」）。
	ActorName string `json:"actor_name"`
}

// Base 返回公共字段（供故障域填充）。
func (b *IncidentBase) Base() *IncidentBase { return b }

// EventName 由等级与动作段推出事件名。
func (b *IncidentBase) EventName() string { return IncidentEventType(b.Severity, b.Action) }

// IncidentPayload 带公共字段的故障通知载荷：各动作的 struct 都嵌入 IncidentBase 并声明自己的动作段。
type IncidentPayload interface {
	Payload
	Base() *IncidentBase
	// NotifyAction 动作段（IncidentAction*）。
	NotifyAction() string
}

// IncidentOpened 开故障。
type IncidentOpened struct{ IncidentBase }

func (*IncidentOpened) NotifyAction() string { return IncidentActionOpened }

// IncidentEscalated 无人响应升级。
type IncidentEscalated struct {
	IncidentBase
	// Level 升级到第几级。
	Level int32 `json:"level"`
	// Elapsed 开启至今的时长文本。
	Elapsed string `json:"elapsed"`
}

func (*IncidentEscalated) NotifyAction() string { return IncidentActionEscalated }

// IncidentStale 长时间无进展提醒；自动处置熔断也复用本动作（Text 说明原因）。
type IncidentStale struct {
	IncidentBase
	// Elapsed 距上次进展的时长文本（熔断提醒为空）。
	Elapsed string `json:"elapsed"`
	// NeedUpdate 是否需要发布进展通报。
	NeedUpdate bool `json:"need_update"`
	// Text 附加说明（仅熔断提醒带）。
	Text string `json:"text,omitempty"`
}

func (*IncidentStale) NotifyAction() string { return IncidentActionStale }

// IncidentSeverityChanged 等级变更。
type IncidentSeverityChanged struct {
	IncidentBase
	// FromLabel 原等级中文名。
	FromLabel string `json:"from_label"`
	// Text 变更说明（可为空）。
	Text string `json:"text"`
}

func (*IncidentSeverityChanged) NotifyAction() string { return IncidentActionSeverityChanged }

// IncidentStatusChanged 状态流转。
type IncidentStatusChanged struct {
	IncidentBase
	// Text 流转说明（可为空）。
	Text string `json:"text"`
}

func (*IncidentStatusChanged) NotifyAction() string { return IncidentActionStatusChanged }

// IncidentUpdate 进展通报。
type IncidentUpdate struct {
	IncidentBase
	// Text 通报正文。
	Text string `json:"text"`
	// UpdateKindLabel 通报类型中文名。
	UpdateKindLabel string `json:"update_kind_label"`
}

func (*IncidentUpdate) NotifyAction() string { return IncidentActionUpdate }

// IncidentAssigned 指派（指挥 / 处理人）。
type IncidentAssigned struct {
	IncidentBase
	// RoleLabel 被指派的角色中文名（指挥 / 处理人）。
	RoleLabel string `json:"role_label"`
}

func (*IncidentAssigned) NotifyAction() string { return IncidentActionAssigned }

// IncidentProposal 待审批的处置建议。
type IncidentProposal struct {
	IncidentBase
	// ProposalTitle 建议标题；RiskLabel 风险等级中文名；Text 建议理由。
	ProposalTitle string `json:"proposal_title"`
	RiskLabel     string `json:"risk_label"`
	Text          string `json:"text"`
}

func (*IncidentProposal) NotifyAction() string { return IncidentActionProposal }

// IncidentReviewDue 复盘到期提醒。
type IncidentReviewDue struct {
	IncidentBase
	// Overdue 已超期。
	Overdue bool `json:"overdue"`
}

func (*IncidentReviewDue) NotifyAction() string { return IncidentActionReviewDue }

// IncidentMerged 被归并到另一故障。
type IncidentMerged struct {
	IncidentBase
	// TargetNumber 目标故障编号；Text 归并说明。
	TargetNumber string `json:"target_number"`
	Text         string `json:"text"`
}

func (*IncidentMerged) NotifyAction() string { return IncidentActionMerged }

// IncidentStorm 告警风暴归并（通知指挥）。
type IncidentStorm struct {
	IncidentBase
	// RuleName 触发风暴的规则名。
	RuleName string `json:"rule_name"`
}

func (*IncidentStorm) NotifyAction() string { return IncidentActionStorm }

// incidentActionPayloads 每个带公共字段的动作一个零值载荷（目录用）。
func incidentActionPayloads() []IncidentPayload {
	return []IncidentPayload{
		&IncidentOpened{}, &IncidentEscalated{}, &IncidentStale{}, &IncidentSeverityChanged{}, &IncidentStatusChanged{},
		&IncidentUpdate{}, &IncidentAssigned{}, &IncidentProposal{}, &IncidentReviewDue{}, &IncidentMerged{}, &IncidentStorm{},
	}
}

// IncidentEngine 故障关联器自监控（落后告警事件）：incident.s3.engine，不带公共字段，不指定收件人交由路由。
type IncidentEngine struct {
	// Text 说明文字。
	Text string `json:"text"`
	// URL 故障列表页地址。
	URL string `json:"url"`
}

// IncidentEngineSeverity 自监控事件固定按 S3 命名。
const IncidentEngineSeverity int32 = 3

func (*IncidentEngine) EventName() string {
	return IncidentEventType(IncidentEngineSeverity, IncidentActionEngine)
}
