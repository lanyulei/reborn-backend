package biz

import (
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/kit/breaker"
)

// ChannelHealthRepo 渠道共享熔断状态仓储（notify_channel_health，多实例同一视图）= kit/breaker.Store：
//   - Record 单语句 upsert：滑窗重置 / 累加、≥10 样本失败率 >50% 打开 60s、探测成功关闭 / 失败重开；返回打开截止；
//   - ClaimProbe 打开到期后领取半开探测名额（集群内仅一副本放 1 条；领取方 30s 无结果视为失联，允许接管）；
//   - CancelProbe 归还本副本领取但未真正发送的探测名额；
//   - ListOpen 打开中（含刚到期待探测）的渠道及其截止时间。
type ChannelHealthRepo = breaker.Store

// healthRefreshEvery 共享视图刷新周期（其他副本打开的熔断在此时限内传播）。
const healthRefreshEvery = 2 * time.Second

// SharedBreaker 跨实例共享熔断（kit/breaker.Shared）：状态落 PG（ChannelHealthRepo），本地只持只读视图
// （Record 返回值 + 周期 ListOpen 刷新）。存储故障时退化为进程内判定（健康表不可用不得阻塞发送），恢复后自然收敛。
type SharedBreaker = breaker.Shared

// NewSharedBreaker new a SharedBreaker（repo 为 nil 时等价于纯进程内熔断）。
func NewSharedBreaker(repo ChannelHealthRepo, logger *slog.Logger) *SharedBreaker {
	return newSharedBreaker(repo, logger, nil)
}

// newSharedBreaker 同 NewSharedBreaker，可注入时钟（测试）。
func newSharedBreaker(repo ChannelHealthRepo, logger *slog.Logger, now func() time.Time) *SharedBreaker {
	return breaker.NewShared(repo, breakerConfig(now), logger)
}

// BreakerView 熔断只读视图（指标）。
type BreakerView interface {
	// OpenKeys 当前打开中的渠道及其截止。
	OpenKeys() map[string]time.Time
}
