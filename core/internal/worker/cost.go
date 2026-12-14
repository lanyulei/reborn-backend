package worker

import (
	"context"
	"log/slog"
	"time"

	bizcost "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	"github.com/lanyulei/reborn/backend/kit/loop"

	"github.com/go-kratos/kratos/v3/transport"
)

const (
	// costScheduleInterval 调度巡检的周期：给到期的账号登记例行拉取任务（账号各自每 6 小时到期一次）。
	costScheduleInterval = time.Minute
	// costSyncInterval 拉取任务的领取周期；有积压时连续处理。
	costSyncInterval = 15 * time.Second
	// costReallocateInterval 检查分摊规则集有没有变化的周期：改完规则最多等这么久开始重算。
	costReallocateInterval = 30 * time.Second
	// costBudgetInterval 预算评估的周期（账单一天只更新几次，不需要更勤）。
	costBudgetInterval = 30 * time.Minute
	// costCheckInterval 月度对账的周期；costPurgeInterval 清理结束任务的周期。
	costCheckInterval = time.Hour
	costPurgeInterval = 6 * time.Hour
	// costCheckLock 月度对账的选主锁：结果是幂等的，但每个实例各调一遍云厂商接口没有意义。
	costCheckLock = "cost-month-check"
	// costAdvisorScanInterval 到期与闲置的扫描周期（CMDB 的云资源几小时才同步一次，不需要更勤）；
	// costAdvisorNotifyInterval 检查要不要发每日提醒的周期（一天至多发一封，由数据库里的日期门闩保证）。
	costAdvisorScanInterval   = time.Hour
	costAdvisorNotifyInterval = 10 * time.Minute
	// costAdvisorLock 到期与闲置的选主锁：扫描本身有会话级建议锁，选主只是避免各实例轮流各扫一遍。
	costAdvisorLock = "cost-advisor"
	// costAnomalyInterval 异常检测的周期（只检账单已齐的日子，一天最多新增一天的工作）；costAnomalyLock 它的选主锁。
	costAnomalyInterval = time.Hour
	costAnomalyLock     = "cost-anomaly"
	// costDigestInterval 检查要不要发定期报告的周期（一个周期一封，由数据库里的条件更新保证）；costDigestLock 选主锁。
	costDigestInterval = 10 * time.Minute
	costDigestLock     = "cost-digest"
	// costMaintainInterval 明细分区维护（预建未来分区、按保留期删过期分区）的周期；costMaintainLock 选主锁。
	costMaintainInterval = time.Hour
	costMaintainLock     = "cost-line-maintain"
)

// CostLoops 成本管理域后台循环。
type CostLoops struct {
	loops []*loop.Loop
}

// Servers 以 transport.Server 形式返回各循环，交给 kratos.App 托管。
func (l *CostLoops) Servers() []transport.Server {
	out := make([]transport.Server, 0, len(l.loops))
	for _, lp := range l.loops {
		out = append(out, lp)
	}
	return out
}

// NewCostLoops 构造成本管理域后台循环。除月度对账选主外都靠数据库保证多实例安全：调度与领取是 SKIP LOCKED，
// 重算归属抢会话级建议锁，预算告警有主键门闩；到期与闲置的扫描与提醒、异常检测、定期报告选主，另有会话级建议锁、
// 唯一键与条件更新兜底。
func NewCostLoops(sync *bizcost.SyncUsecase, alloc *bizcost.AllocUsecase, budgets *bizcost.BudgetUsecase,
	advisor *bizcost.AdvisorUsecase, anomaly *bizcost.AnomalyUsecase, digest *bizcost.DigestUsecase,
	maintain *bizcost.MaintainUsecase, locker loop.Locker, logger *slog.Logger, rec loop.Recorder,
) *CostLoops {
	leader := loop.NewLeader(costCheckLock, locker, logger)
	advisorLeader := loop.NewLeader(costAdvisorLock, locker, logger)
	anomalyLeader := loop.NewLeader(costAnomalyLock, locker, logger)
	digestLeader := loop.NewLeader(costDigestLock, locker, logger)
	maintainLeader := loop.NewLeader(costMaintainLock, locker, logger)
	return &CostLoops{loops: []*loop.Loop{
		loop.New("cost-schedule", costScheduleInterval, logger, rec, sync.Schedule),
		loop.New("cost-sync", costSyncInterval, logger, rec, sync.Run),
		loop.New("cost-reallocate", costReallocateInterval, logger, rec, alloc.Reallocate),
		loop.New("cost-budget", costBudgetInterval, logger, rec, budgets.Evaluate),
		loop.New("cost-month-check", costCheckInterval, logger, rec, func(ctx context.Context) (int, error) {
			return leader.Run(ctx, sync.CheckMonths)
		}),
		loop.New("cost-task-purge", costPurgeInterval, logger, rec, sync.Purge),
		loop.New("cost-advisor-scan", costAdvisorScanInterval, logger, rec, func(ctx context.Context) (int, error) {
			// 扫描每轮都会命中条目：返回 0，免得循环把它当成「还有积压」立刻再扫一遍。
			_, err := advisorLeader.Run(ctx, advisor.Scan)
			return 0, err
		}),
		loop.New("cost-advisor-notify", costAdvisorNotifyInterval, logger, rec, func(ctx context.Context) (int, error) {
			return advisorLeader.Run(ctx, advisor.Notify)
		}),
		loop.New("cost-anomaly-detect", costAnomalyInterval, logger, rec, func(ctx context.Context) (int, error) {
			// 检出的条数不代表积压：返回 0，免得循环立刻再检一遍。
			_, err := anomalyLeader.Run(ctx, anomaly.Detect)
			return 0, err
		}),
		loop.New("cost-digest-send", costDigestInterval, logger, rec, func(ctx context.Context) (int, error) {
			_, err := digestLeader.Run(ctx, digest.Send)
			return 0, err
		}),
		loop.New("cost-line-maintain", costMaintainInterval, logger, rec, func(ctx context.Context) (int, error) {
			// 删掉分区不代表还有活：返回 0，等下一个周期。
			_, err := maintainLeader.Run(ctx, maintain.Maintain)
			return 0, err
		}),
	}}
}
