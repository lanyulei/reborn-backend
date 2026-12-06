package events

// CicdRolloutPausedEvent 灰度 / 蓝绿发布停在暂停步骤（或蓝绿等待切流），等人推进（通知发起人）。事件名同
// kit/cicdcontract.EventRolloutPaused。
const CicdRolloutPausedEvent = "cicd.rollout.paused"

// CicdRolloutPaused cicd.rollout.paused 的载荷。
type CicdRolloutPaused struct {
	CicdRelease
	// StrategyText 灰度 / 蓝绿。
	StrategyText string `json:"strategy_text"`
	// Target 停下的目标（命名空间/Rollout 名）。
	Target string `json:"target"`
	// Step 当前步骤（从 1 起）；StepTotal 总步骤数（蓝绿为 0）。
	Step      int32 `json:"step"`
	StepTotal int32 `json:"step_total"`
	// Weight 新版本当前承接的比例（0-100）。
	Weight int32 `json:"weight"`
}

func (CicdRolloutPaused) EventName() string { return CicdRolloutPausedEvent }
