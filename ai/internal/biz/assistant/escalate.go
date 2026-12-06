package biz

import "context"

// 按难度升级模型档位：不预测问题难不难，而是看本轮有没有吃力的迹象——结构化结论不合格、工具接连出错、步数快用完、
// 结论核验没过。出现迹象后接下来的几步走强档（llm.strong；未配置时数据层回落缺省模型，等于不升级），之后回落缺省档：
// 多数吃力是局部的（一个难填的参数、一次格式错误），用不着把整轮剩下的调用都换成贵的模型。
//
// 成本有三道闸：
//   - 窗口：一次升级只管 escalateWindow 步。太短会频繁换模型（每换一次丢一次前缀缓存），所以不低于 3。
//   - 锁定：回落之后又出现迹象，说明这一轮整体就难——锁定在强档直到本轮结束，不在两个模型之间来回切。
//   - 预算：一轮里强档最多用 budget 步（运行规格或配置给定）；用完即使锁定也回落缺省档。
//
// 只作用于缺省档的运行：子代理等指定了档位的运行不升级。
const (
	// escalateFailureStreak 工具连续失败几次后升级；escalateStepPercent 步数用到上限的百分之几后升级（步数上限太小不适用）。
	escalateFailureStreak = 2
	escalateStepPercent   = 70
	escalateMinMaxSteps   = 8
	// escalateWindow 一次升级覆盖的模型调用步数。
	escalateWindow = 3
	// defaultStrongSteps 一轮里强档步数预算的缺省值。
	defaultStrongSteps = 8
)

// 升级原因（日志用）。
const (
	escalateSchema  = "schema"
	escalateFailure = "tool_failures"
	escalateSteps   = "steps"
	escalateVerify  = "verify"
)

// escalator 一轮运行的档位状态机（零值 = 不升级；用 newEscalator 构造）。只在运行所在的协程里用，不加锁。
type escalator struct {
	// enabled 本轮允许升级；budget 强档步数预算。
	enabled bool
	budget  int
	// remaining 当前窗口还剩几步；locked 已锁定在强档；raises 升级次数；used 已用的强档步数。
	remaining int
	locked    bool
	raises    int
	used      int
}

// newEscalator 按运行输入与配置构造：指定了档位的运行不升级；预算取运行规格（<0 = 不升级，0 = 取配置），再取配置缺省。
func newEscalator(fixedTier string, specBudget, cfgBudget int) escalator {
	budget := cfgBudget
	if specBudget != 0 {
		budget = specBudget
	}
	if fixedTier != "" || budget <= 0 {
		return escalator{}
	}
	return escalator{enabled: true, budget: budget}
}

// raise 报告一次吃力的迹象；返回是否因此开始（或锁定）强档。窗口进行中再来迹象不重复计数。
func (e *escalator) raise() bool {
	if !e.enabled || e.locked || e.remaining > 0 || e.used >= e.budget {
		return false
	}
	e.raises++
	if e.raises > 1 {
		e.locked = true
		return true
	}
	e.remaining = escalateWindow
	return true
}

// next 取下一步的档位并记账：强档返回 TierStrong，否则空串。
func (e *escalator) next() string {
	if !e.enabled || e.used >= e.budget {
		return ""
	}
	switch {
	case e.locked:
	case e.remaining > 0:
		e.remaining--
	default:
		return ""
	}
	e.used++
	return TierStrong
}

// escalate 报告一次吃力的迹象（幂等地并进状态机），开始强档时记指标与日志。
func (r *run) escalate(ctx context.Context, reason string) {
	if !r.esc.raise() {
		return
	}
	r.uc.metrics.Guard(ctx, GuardEscalated)
	r.uc.logger.InfoContext(ctx, "assistant: escalating to the strong tier", "conversation", r.conv.ID, "reason", reason,
		"step", r.steps, "locked", r.esc.locked, "strong_steps_used", r.esc.used)
}

// stepTier 本次模型调用的档位：输入指定的优先；否则问状态机。步数过线在这里判（每步开头）。
func (r *run) stepTier(ctx context.Context, step int) string {
	if r.in.tier != "" {
		return r.in.tier
	}
	if r.maxSteps >= escalateMinMaxSteps && step*100 >= r.maxSteps*escalateStepPercent {
		r.escalate(ctx, escalateSteps)
	}
	return r.esc.next()
}
