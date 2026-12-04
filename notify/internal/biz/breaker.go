package biz

import (
	"time"

	"github.com/lanyulei/reborn/backend/kit/breaker"
)

// 熔断参数（设计 §4.6）：1 分钟滑窗、≥10 样本、失败率 >50% → 打开 60s，半开放 1 条探测。
// 实现在 kit/breaker（进程内 Breaker + 跨实例 Shared），这里只给参数。
const (
	breakerWindow     = time.Minute
	breakerMinSamples = 10
	breakerThreshold  = 0.5
	breakerOpenFor    = 60 * time.Second
)

// breakerConfig 渠道熔断器参数；now 为测试注入的时钟（nil = time.Now）。
func breakerConfig(now func() time.Time) breaker.Config {
	return breaker.Config{
		Window: breakerWindow, MinSamples: breakerMinSamples, FailureRate: breakerThreshold, OpenFor: breakerOpenFor,
		RefreshEvery: healthRefreshEvery, Now: now,
	}
}
