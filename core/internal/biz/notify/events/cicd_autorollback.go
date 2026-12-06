package events

// CicdAutoRollbackEvent 发布后自动回滚：已自动发起回滚，或本该回滚却被拒绝（通知原发布人与应用负责人）。事件名同 kit/cicdcontract.EventAutoRollback。
const CicdAutoRollbackEvent = "cicd.release.auto_rollback"

// CicdAutoRollback cicd.release.auto_rollback 的载荷。
type CicdAutoRollback struct {
	// ReleaseID 被回滚的那次发布；AppName / EnvName / VersionName 它的应用、环境、版本；ActorName 发布人显示名。
	ReleaseID   string `json:"release_id"`
	AppName     string `json:"app_name"`
	EnvName     string `json:"env_name"`
	VersionName string `json:"version_name"`
	ActorName   string `json:"actor_name"`
	// Reason 触发原因（发布失败的原因 / 新触发的告警名）。
	Reason string `json:"reason"`
	// Started 已发起回滚为真；为假 = 回滚被拒绝（Result 里是原因）。
	Started bool `json:"started"`
	// Result 处理结果说明。
	Result string `json:"result"`
	// RollbackReleaseID / RollbackVersionName / RollbackStatusText / RollbackURL 回滚发布（未发起时为空）。
	RollbackReleaseID   string `json:"rollback_release_id"`
	RollbackVersionName string `json:"rollback_version_name"`
	RollbackStatusText  string `json:"rollback_status_text"`
	RollbackURL         string `json:"rollback_url"`
	// URL 原发布详情页地址。
	URL string `json:"url"`
}

func (CicdAutoRollback) EventName() string { return CicdAutoRollbackEvent }
