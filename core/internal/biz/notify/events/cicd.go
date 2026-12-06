package events

// ---------------------------------------------------------------------------
// cicd 域（biz_id=default）：运行失败、发布待审批、发布结束。事件名沿用 kit/cicdcontract。
// ---------------------------------------------------------------------------

// 事件名。
const (
	// CicdRunFailedEvent 运行失败（通知触发人、提交人与订阅者）。
	CicdRunFailedEvent = "cicd.run.failed"
	// CicdReleasePendingApprovalEvent 发布待审批（通知审批人由工单域负责；这里通知发起人工单已建）。
	CicdReleasePendingApprovalEvent = "cicd.release.pending_approval"
	// CicdReleaseFinishedEvent 发布结束（成功 / 失败 / 取消）。
	CicdReleaseFinishedEvent = "cicd.release.finished"
)

// CicdRunFailed cicd.run.failed 的载荷。
type CicdRunFailed struct {
	// RunID 运行 ID；Number 流水线内序号。
	RunID  string `json:"run_id"`
	Number int64  `json:"number"`
	// PipelineName / AppName / ProjectName 名称。
	PipelineName string `json:"pipeline_name"`
	AppName      string `json:"app_name"`
	ProjectName  string `json:"project_name"`
	// Status 状态码；StatusText 中文说明；FailureClass 失败分类（user / config / policy / infra）；FailureText 分类中文。
	Status       int32  `json:"status"`
	StatusText   string `json:"status_text"`
	FailureClass string `json:"failure_class"`
	FailureText  string `json:"failure_text"`
	// Error 失败原因（作业名: 原因）。
	Error string `json:"error"`
	// Branch / Commit 触发的分支与短提交号；TriggerText 触发来源中文。
	Branch      string `json:"branch"`
	Commit      string `json:"commit"`
	TriggerText string `json:"trigger_text"`
	// Duration 耗时文本。
	Duration string `json:"duration"`
	// URL 运行详情页地址。
	URL string `json:"url"`
}

func (CicdRunFailed) EventName() string { return CicdRunFailedEvent }

// CicdRelease 发布通知的公共内容体。
type CicdRelease struct {
	ReleaseID   string `json:"release_id"`
	AppName     string `json:"app_name"`
	EnvName     string `json:"env_name"`
	VersionName string `json:"version_name"`
	Image       string `json:"image"`
	// KindText 发布 / 回滚 / 应用配置。
	KindText string `json:"kind_text"`
	// Status 状态码；StatusText 中文说明。
	Status     int32  `json:"status"`
	StatusText string `json:"status_text"`
	Error      string `json:"error"`
	// ActorName 发起人显示名。
	ActorName string `json:"actor_name"`
	// TicketNumber 审批工单号（无审批为空）。
	TicketNumber string `json:"ticket_number"`
	URL          string `json:"url"`
}

// CicdReleasePendingApproval cicd.release.pending_approval 的载荷。
type CicdReleasePendingApproval struct{ CicdRelease }

func (CicdReleasePendingApproval) EventName() string { return CicdReleasePendingApprovalEvent }

// CicdReleaseFinished cicd.release.finished 的载荷。
type CicdReleaseFinished struct{ CicdRelease }

func (CicdReleaseFinished) EventName() string { return CicdReleaseFinishedEvent }

// P2 事件。
const (
	// CicdBatchWaitingEvent 分批发布一批完成、等待确认继续（通知发起人）。
	CicdBatchWaitingEvent = "cicd.batch.waiting"
	// CicdForkPendingEvent 派生仓库的合并请求等待放行（通知应用负责人）。
	CicdForkPendingEvent = "cicd.fork.pending"
	// CicdTrainPendingApprovalEvent 发布单待审批（通知发起人工单已建）。
	CicdTrainPendingApprovalEvent = "cicd.train.pending_approval"
	// CicdTrainFinishedEvent 发布单结束（成功 / 失败 / 取消 / 审批未通过）。
	CicdTrainFinishedEvent = "cicd.train.finished"
	// CicdDriftDetectedEvent 应用环境发生漂移（集群实际镜像 ≠ 当前发布镜像；通知应用负责人）。
	CicdDriftDetectedEvent = "cicd.drift.detected"
)

// CicdBatchWaiting cicd.batch.waiting 的载荷。
type CicdBatchWaiting struct {
	CicdRelease
	// Batch 已完成的批号；BatchTotal 总批数。
	Batch      int32 `json:"batch"`
	BatchTotal int32 `json:"batch_total"`
}

func (CicdBatchWaiting) EventName() string { return CicdBatchWaitingEvent }

// CicdForkPending cicd.fork.pending 的载荷。
type CicdForkPending struct {
	RequestID    string `json:"request_id"`
	AppName      string `json:"app_name"`
	MRIID        int64  `json:"mr_iid"`
	MRTitle      string `json:"mr_title"`
	Author       string `json:"author"`
	SourceBranch string `json:"source_branch"`
	TargetBranch string `json:"target_branch"`
	URL          string `json:"url"`
}

func (CicdForkPending) EventName() string { return CicdForkPendingEvent }

// CicdTrain 发布单通知的公共内容体。
type CicdTrain struct {
	TrainID      string `json:"train_id"`
	Title        string `json:"title"`
	EnvName      string `json:"env_name"`
	AppCount     int32  `json:"app_count"`
	Status       int32  `json:"status"`
	StatusText   string `json:"status_text"`
	Error        string `json:"error"`
	ActorName    string `json:"actor_name"`
	TicketNumber string `json:"ticket_number"`
	URL          string `json:"url"`
}

// CicdTrainPendingApproval cicd.train.pending_approval 的载荷。
type CicdTrainPendingApproval struct{ CicdTrain }

func (CicdTrainPendingApproval) EventName() string { return CicdTrainPendingApprovalEvent }

// CicdTrainFinished cicd.train.finished 的载荷。
type CicdTrainFinished struct{ CicdTrain }

func (CicdTrainFinished) EventName() string { return CicdTrainFinishedEvent }

// CicdDriftDetected cicd.drift.detected 的载荷。
type CicdDriftDetected struct {
	AppName       string `json:"app_name"`
	EnvName       string `json:"env_name"`
	ExpectedImage string `json:"expected_image"`
	ActualImage   string `json:"actual_image"`
	Message       string `json:"message"`
	URL           string `json:"url"`
}

func (CicdDriftDetected) EventName() string { return CicdDriftDetectedEvent }
