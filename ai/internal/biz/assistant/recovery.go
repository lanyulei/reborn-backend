package biz

import "context"

// 错误恢复：同一工具连续失败达到上限后，本轮不再把它提供给模型（并告诉模型换思路或结束），避免一个坏掉的接口把
// 步数烧光；成功一次计数清零。
const (
	// toolFailureLimit 同一工具连续失败几次后本轮隐藏。
	toolFailureLimit = 3
	// toolHiddenMessage 达到上限时回灌模型的说明。
	toolHiddenMessage = "该工具已连续失败多次，本轮不再提供：请换一种方式完成，或如实告诉用户当前做不到"
)

// noteToolOutcome 记录一次工具结果，返回是否刚达到连续失败上限。
func (r *run) noteToolOutcome(name, status string) bool {
	r.toolCallCount++
	switch status {
	case ToolStatusSucceeded, ToolStatusRejected, ToolStatusCancelled:
		if status == ToolStatusSucceeded && r.toolFailures != nil {
			delete(r.toolFailures, name)
		}
		return false
	case ToolStatusFailed, ToolStatusDenied:
		r.toolFailureCount++
		if r.toolFailures == nil {
			r.toolFailures = map[string]int{}
		}
		r.toolFailures[name]++
		if r.toolFailures[name] >= toolFailureLimit {
			if r.hiddenTools == nil {
				r.hiddenTools = map[string]bool{}
			}
			if !r.hiddenTools[name] {
				r.hiddenTools[name] = true
				return true
			}
		}
	}
	return false
}

// toolHidden 本轮是否已隐藏该工具。
func (r *run) toolHidden(name string) bool { return r.hiddenTools != nil && r.hiddenTools[name] }

// noteStreak 维护工具连续失败次数（成功清零；拒绝 / 取消不算）：接连失败说明模型在这一步吃力，升级到强档。
func (r *run) noteStreak(ctx context.Context, status string) {
	switch status {
	case ToolStatusSucceeded:
		r.failureStreak = 0
	case ToolStatusFailed, ToolStatusDenied:
		r.failureStreak++
		if r.failureStreak >= escalateFailureStreak {
			r.escalate(ctx, escalateFailure)
		}
	}
}
