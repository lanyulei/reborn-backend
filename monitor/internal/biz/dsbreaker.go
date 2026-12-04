package biz

import (
	"time"

	"github.com/lanyulei/reborn/backend/kit/breaker"
)

// 数据源熔断：一个连得上却不回话的数据源，每次查询都要等到超时才失败。评估是一批一批领取、整批跑完
// 才领下一批的——批里只要有一个任务落在这样的数据源上，整批就要陪它等满超时，其它数据源上的规则
// 全被拖慢。
//
// 做法：某个数据源连续几轮都是「等了很久才失败」，就在一小段时间内不再向它发查询，落到它上面的评估
// 直接记为查询错误（与等到超时后的结果相同：不改任何状态、绝不判恢复）；到点放一轮过去试探，成了即
// 恢复。很快就失败的（连接被拒、凭据不对）不算——它们不耽误别人。
//
// 状态机在 kit/breaker（连续失败判定：连续 dsBreakerThreshold 次失败打开 dsBreakerCooldown，半开放一轮试探，
// 试探没有结果满一个周期再放一轮；打开期间一次成功即恢复）；这里只加「慢失败」的过滤。
// 进程内状态，各实例各自判定；只影响「等多久才报查询错误」，不承担正确性。
const (
	// dsSlowFailure 一轮查询失败且耗时不少于它，才算一次「慢失败」。
	dsSlowFailure = 2 * time.Second
	// dsBreakerThreshold 连续多少次慢失败后熔断。
	dsBreakerThreshold = 3
	// dsBreakerCooldown 熔断后多久放一轮试探。
	dsBreakerCooldown = 30 * time.Second
)

// dsBreaker 按数据源的熔断器（kit/breaker 之上的慢失败过滤）。并发安全。条目数与出过慢失败的数据源数成正比。
type dsBreaker struct {
	b *breaker.Breaker
}

// newDSBreaker new a dsBreaker；now 为测试注入的时钟（nil = time.Now）。
func newDSBreaker(now func() time.Time) dsBreaker {
	return dsBreaker{b: breaker.New(breaker.Config{ConsecutiveFailures: dsBreakerThreshold, OpenFor: dsBreakerCooldown, Now: now})}
}

// paused 报告此刻是否不该向数据源发查询；熔断期满时放行一轮试探——同一时刻只有这一轮在试探，其余的继续快速失败。
// until 是预计可以再发查询的时刻（仅 paused 为真时有意义）。
func (b dsBreaker) paused(id string) (until time.Time, paused bool) {
	if b.b == nil || b.b.Allow(id) {
		return time.Time{}, false
	}
	s := b.b.Snapshot(id)
	until = s.OpenUntil
	if s.State == breaker.HalfOpen {
		until = s.ProbeDeadline
	}
	return until, true
}

// observe 记一轮查询的结果，返回熔断器是否因此刚刚打开（调用方记一条日志）。failed 指数据源侧的故障
// （规则自身的问题不算）；成功、或很快就失败，都算一次成功：清零并关闭熔断。
func (b dsBreaker) observe(id string, failed bool, took time.Duration) (opened bool) {
	if b.b == nil {
		return false
	}
	return b.b.Report(id, !failed || took < dsSlowFailure)
}

// size 持有状态的数据源数（测试用）。
func (b dsBreaker) size() int {
	if b.b == nil {
		return 0
	}
	return b.b.Len()
}
