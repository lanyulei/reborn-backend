package biz

import (
	"context"
	"log/slog"
	"time"
)

// SchedulerOptions 调度器参数。
type SchedulerOptions struct {
	StaleMultiplier  int32
	StagingRetention time.Duration
	// StaleNotifyCycles 陈旧提醒周期数：资源连续这么多个同步周期未被同步到即给负责人发 cmdb.ci.stale；0 = 不发。
	// 小于 StaleMultiplier 时按 StaleMultiplier 计（资源先得是陈旧的）。
	StaleNotifyCycles int32
}

// staleNotifyBatch 一轮至多提醒的资源数（去重门闩挡住已提醒的；剩下的下一轮接着发，不在一轮里堆积）。
const staleNotifyBatch = 200

// SchedulerUsecase 调度器：到期采集源入队、陈旧标记、遗留暂存清理。由选主循环驱动，
// 但每条 SQL 自身幂等（任务唯一约束、stale 条件更新、暂存按运行隔离），选主只是优化。
type SchedulerUsecase struct {
	repo     SchedulerRepo
	notifier Notifier
	opts     SchedulerOptions
	log      *slog.Logger
	last     time.Time
}

// NewSchedulerUsecase new a SchedulerUsecase.
func NewSchedulerUsecase(repo SchedulerRepo, notifier Notifier, log *slog.Logger) *SchedulerUsecase {
	return &SchedulerUsecase{repo: repo, notifier: notifier, log: log, opts: SchedulerOptions{StaleMultiplier: 3, StagingRetention: 24 * time.Hour}}
}

// WithOptions 注入参数（非法值回退缺省）。
func (uc *SchedulerUsecase) WithOptions(o SchedulerOptions) *SchedulerUsecase {
	if o.StaleMultiplier > 0 {
		uc.opts.StaleMultiplier = o.StaleMultiplier
	}
	if o.StagingRetention > 0 {
		uc.opts.StagingRetention = o.StagingRetention
	}
	uc.opts.StaleNotifyCycles = max(o.StaleNotifyCycles, 0)
	return uc
}

// PushPurger SchedulerRepo 的可选能力：清理推送型采集源已消费的旧快照。
type PushPurger interface {
	PurgePushes(ctx context.Context, olderThan time.Duration) (int, error)
}

// pushRetention 已消费快照的保留期（每个源最近一份不删）。
const pushRetention = 7 * 24 * time.Hour

// TickOnce 一轮调度：入队到期源；每分钟顺带做一次陈旧标记、陈旧提醒与暂存清理（低频维护）。
// 返回入队数（>0 表示忙，循环立即再跑一轮）。
func (uc *SchedulerUsecase) TickOnce(ctx context.Context, now time.Time) (int, error) {
	n, err := uc.repo.EnqueueDue(ctx, now)
	if err != nil {
		return 0, err
	}
	if n > 0 {
		uc.log.InfoContext(ctx, "sync tasks enqueued", "count", n)
	}
	if now.Sub(uc.last) >= time.Minute {
		uc.last = now
		if stale, err := uc.repo.MarkStale(ctx, uc.opts.StaleMultiplier); err != nil {
			uc.log.ErrorContext(ctx, "mark stale resources failed", "error", err)
		} else if stale > 0 {
			uc.log.WarnContext(ctx, "resources marked stale", "count", stale)
			if uc.notifier != nil {
				if err := uc.notifier.Notify(ctx, staleEvent(stale)); err != nil {
					uc.log.ErrorContext(ctx, "emit stale event failed", "error", err)
				}
			}
		}
		uc.notifyStale(ctx, now)
		if purged, err := uc.repo.PurgeStaging(ctx, uc.opts.StagingRetention); err != nil {
			uc.log.ErrorContext(ctx, "purge staging failed", "error", err)
		} else if purged > 0 {
			uc.log.WarnContext(ctx, "orphan staging rows purged", "count", purged)
		}
		if p, ok := uc.repo.(PushPurger); ok {
			if purged, err := p.PurgePushes(ctx, pushRetention); err != nil {
				uc.log.ErrorContext(ctx, "purge pushed snapshots failed", "error", err)
			} else if purged > 0 {
				uc.log.InfoContext(ctx, "pushed snapshots purged", "count", purged)
			}
		}
	}
	return n, nil
}

// notifyStale 逐资源的陈旧提醒（发给负责人）。提醒频次由通知去重门闩控制：同一资源在采集源周期 × 周期数内
// 只发一次；资源被同步到后 stale 清零，再次陈旧从头计。一轮至多 staleNotifyBatch 条。
func (uc *SchedulerUsecase) notifyStale(ctx context.Context, now time.Time) {
	cycles := uc.opts.StaleNotifyCycles
	if cycles <= 0 || uc.notifier == nil {
		return
	}
	cycles = max(cycles, uc.opts.StaleMultiplier)
	items, err := uc.repo.ListStaleForNotify(ctx, cycles, staleNotifyBatch)
	if err != nil {
		uc.log.ErrorContext(ctx, "list stale resources for notify failed", "error", err)
		return
	}
	for _, ci := range items {
		if err := uc.notifier.Notify(ctx, ciStaleEvent(ci, cycles, now)); err != nil {
			uc.log.ErrorContext(ctx, "emit ci stale event failed", "ci_id", ci.ID, "error", err)
		}
	}
}
