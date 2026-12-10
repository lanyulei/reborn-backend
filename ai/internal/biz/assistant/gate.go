package biz

import "github.com/lanyulei/reborn/backend/kit/aicontract"

// Gate：对模型发起的一次工具调用做裁决。规则按顺序判定，任一环否决即止；写操作策略来自 RunSpec，
// 「读过外部数据 / 用户内容之后的写操作强制人工裁决」不受策略影响。裁决只在这里一处，对话与自主运行共用。

// verdict 裁决结果。
type verdict int

const (
	// verdictAllow 直接执行。
	verdictAllow verdict = iota
	// verdictConfirm 挂起等人裁决（交互式 = 当场确认；自主运行 = 提议）。
	verdictConfirm
	// verdictDeny 拒绝执行，原因回灌模型。
	verdictDeny
)

// gateDecision 裁决与说明（Deny / Confirm 时 Reason 非空）。
type gateDecision struct {
	verdict verdict
	reason  string
	// auto 写操作按自动放行清单直接执行（verdictAllow 时有意义）。
	auto bool
}

// 拒绝 / 挂起的文案。
const (
	denyReadOnlyRun  = "本次运行是只读的，不允许执行写操作"
	confirmTainted   = "本次运行读取过外部数据，之后的写操作一律交给人确认"
	confirmWriteTool = "写操作需要用户确认"
	confirmUntrusted = "本次运行读取过用户可写的内容（工单、故障时间线、知识库、对象记忆等）或任务本身由事件触发，写操作不自动放行，交给人确认"
)

// gate 对一个已在可用工具内的调用做裁决（可用性 / 未知工具由调用方先判）。
func (r *run) gate(spec *ToolSpec) gateDecision {
	if !spec.Write {
		return gateDecision{verdict: verdictAllow}
	}
	if r.policy == aicontract.WritePolicyDeny {
		return gateDecision{verdict: verdictDeny, reason: denyReadOnlyRun}
	}
	if r.tainted {
		return gateDecision{verdict: verdictConfirm, reason: confirmTainted}
	}
	if r.untrusted {
		// 读过用户内容 / 输入不可信：只是不自动放行（与没配自动放行清单时一样等人裁决），不是拒绝。
		return gateDecision{verdict: verdictConfirm, reason: confirmUntrusted}
	}
	if r.autoApprovable(spec) {
		return gateDecision{verdict: verdictAllow, auto: true}
	}
	return gateDecision{verdict: verdictConfirm, reason: confirmWriteTool}
}

// autoApprovable 这次写操作是否按自动放行清单直接执行。全部条件都要成立：自主运行（propose 策略、有 Agent）、顶层运行、
// 工具在运行规格的清单里、契约认定它可以自动放行（数据面再判一次，不只信 core 下发的清单）、本轮自动放行的次数没到上限。
// 读过外部数据或用户内容的运行在调用方已先行挡下（之后的写操作一律交给人）。
func (r *run) autoApprovable(spec *ToolSpec) bool {
	if r.policy != aicontract.WritePolicyPropose || r.in.depth != 0 || r.in.Spec == nil || r.in.Spec.AgentID == "" {
		return false
	}
	if _, ok := r.autoApprove[spec.Name]; !ok {
		return false
	}
	return aicontract.AutoApprovable(*spec) && r.autoApproved < aicontract.AutoApproveMaxPerRun
}

// writePolicy 规整 RunSpec 的写操作策略：空与未知值按 confirm（最保守的交互口径）；propose 在交互式宿主里也按 confirm
// 处理（挂起后由用户确认），自主运行宿主另有实现。
func writePolicy(spec *RunSpec) string {
	if spec == nil {
		return aicontract.WritePolicyConfirm
	}
	switch spec.WritePolicy {
	case aicontract.WritePolicyDeny:
		return aicontract.WritePolicyDeny
	case aicontract.WritePolicyPropose:
		return aicontract.WritePolicyPropose
	default:
		return aicontract.WritePolicyConfirm
	}
}
