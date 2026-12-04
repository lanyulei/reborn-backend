package events

// ---------------------------------------------------------------------------
// oncall 域（biz_id=default；时间文本按值班表时区格式化为 2006-01-02 15:04）
// ---------------------------------------------------------------------------

const (
	// OncallShiftRemindEvent 上班提醒（班次开始前 / 交接时刻，或分组管理员手动补发）。
	OncallShiftRemindEvent = "oncall.shift.remind"
	// OncallShiftChangedEvent 替班或撤销替班。
	OncallShiftChangedEvent = "oncall.shift.changed"
	// OncallDailyDigestEvent 每日播报（收件人交由路由决定）。
	OncallDailyDigestEvent = "oncall.daily.digest"
	// OncallIssueDetectedEvent 巡检发现排班异常（通知分组管理员）。
	OncallIssueDetectedEvent = "oncall.issue.detected"
)

// OncallShiftRemind oncall.shift.remind 的载荷。
type OncallShiftRemind struct {
	// ScheduleID / ScheduleName 值班表。
	ScheduleID   string `json:"schedule_id"`
	ScheduleName string `json:"schedule_name"`
	// GroupID 所属值班分组 ID。
	GroupID string `json:"group_id"`
	// Role 角色中文名（主值班 / 备值班）。
	Role string `json:"role"`
	// UserID 值班人用户 ID。
	UserID string `json:"user_id"`
	// LeadMinutes 提前多少分钟提醒（0 = 交接时刻）。
	LeadMinutes int32 `json:"lead_minutes"`
	// Started 提醒发出时班次是否已经开始。
	Started bool `json:"started"`
	// StartTime / EndTime 班次起止（本地时间文本）；Timezone 值班表时区。
	StartTime string `json:"start_time"`
	EndTime   string `json:"end_time"`
	Timezone  string `json:"timezone"`
	// Manual 分组管理员手动补发（数据层据此做发送间隔限制）；自动提醒省略。
	Manual bool `json:"manual,omitempty"`
}

func (OncallShiftRemind) EventName() string { return OncallShiftRemindEvent }

// OncallShiftChanged oncall.shift.changed 的载荷。
type OncallShiftChanged struct {
	// ScheduleID / ScheduleName 值班表。
	ScheduleID   string `json:"schedule_id"`
	ScheduleName string `json:"schedule_name"`
	// GroupID 所属值班分组 ID。
	GroupID string `json:"group_id"`
	// Role 角色中文名（主值班 / 备值班）。
	Role string `json:"role"`
	// UserID 替班人用户 ID（撤销替班时为被撤销的替班人）。
	UserID string `json:"user_id"`
	// OriginUserIDs 原值班人；DisplacedUserIDs 被改派掉的原替班人（可为 null）。
	OriginUserIDs    []string `json:"origin_user_ids"`
	DisplacedUserIDs []string `json:"displaced_user_ids"`
	// Revoked 撤销替班（false = 新替班）。
	Revoked bool `json:"revoked"`
	// Remark 替班备注。
	Remark string `json:"remark"`
	// StartTime / EndTime 时间段（本地时间文本）；Timezone 值班表时区。
	StartTime string `json:"start_time"`
	EndTime   string `json:"end_time"`
	Timezone  string `json:"timezone"`
}

func (OncallShiftChanged) EventName() string { return OncallShiftChangedEvent }

// OncallDailyDigest oncall.daily.digest 的载荷。
type OncallDailyDigest struct {
	// ScheduleID / ScheduleName 值班表。
	ScheduleID   string `json:"schedule_id"`
	ScheduleName string `json:"schedule_name"`
	// GroupID / GroupName 所属值班分组。
	GroupID   string `json:"group_id"`
	GroupName string `json:"group_name"`
	// Date 播报日期（本地，2006-01-02）。
	Date string `json:"date"`
	// Primary / Backup 当前主班 / 备班显示名（无人值班为空）。
	Primary string `json:"primary"`
	Backup  string `json:"backup"`
	// Timezone 值班表时区。
	Timezone string `json:"timezone"`
	// HandoverTime 下次交接时间（本地时间文本）；无人值班时省略。
	HandoverTime string `json:"handover_time,omitempty"`
	// Manual 分组管理员手动发送；自动播报省略。
	Manual bool `json:"manual,omitempty"`
}

func (OncallDailyDigest) EventName() string { return OncallDailyDigestEvent }

// OncallIssue 一项排班异常（OncallIssueDetected.Issues 的元素）。
type OncallIssue struct {
	// Type 异常类型中文名。
	Type string `json:"type"`
	// ScheduleName 所在值班表。
	ScheduleName string `json:"schedule_name"`
	// UserName 相关值班人显示名（无人值班时为空）。
	UserName string `json:"user_name"`
	// StartTime / EndTime 异常时间段（本地时间文本）；Timezone 所属值班表时区。
	StartTime string `json:"start_time"`
	EndTime   string `json:"end_time"`
	Timezone  string `json:"timezone"`
	// OtherScheduleName 跨表撞班时的对方值班表；OtherScheduleCount 对方表数。
	OtherScheduleName  string `json:"other_schedule_name"`
	OtherScheduleCount int32  `json:"other_schedule_count"`
}

// OncallIssueDetected oncall.issue.detected 的载荷。
type OncallIssueDetected struct {
	// GroupID 值班分组 ID。
	GroupID string `json:"group_id"`
	// Count 异常总数（Issues 至多列出前 20 项）。
	Count int `json:"count"`
	// Issues 异常明细（非 nil：没有也是空数组）。
	Issues []OncallIssue `json:"issues"`
}

func (OncallIssueDetected) EventName() string { return OncallIssueDetectedEvent }
