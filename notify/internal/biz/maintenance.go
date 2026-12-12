package biz

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/kit/loop"
)

// PartitionedTables 三张按月分区运行表。
var PartitionedTables = []string{"notify_event", "notify_dispatch", "notify_delivery_log"}

// Retention 保留期配置。
type Retention struct {
	Event       time.Duration
	Dispatch    time.Duration
	DeliveryLog time.Duration
	Dlq         time.Duration
	Dedup       time.Duration
	AggGroup    time.Duration
}

// RetainForever Retention 字段的取值：不删除（配置里显式写 0）。零值表示「未配置，取缺省」。
const RetainForever time.Duration = -1

// MaintenanceRepo 维护仓储（分区 DDL / 行级清理）。实现须幂等：选主是优化而非
// 正确性依赖（评审 #19）。
type MaintenanceRepo interface {
	// EnsurePartition 确保 table 的 month 月分区存在：独立建表 + CHECK → 单短事务
	// （lock_timeout）迁出 DEFAULT 中该区间行并 ATTACH（评审 #17）。
	EnsurePartition(ctx context.Context, table string, month time.Time) error
	// DropPartitionsBefore 删除上界 ≤ before 的月分区（lock_timeout，失败下轮重试）；返回删除数。
	DropPartitionsBefore(ctx context.Context, table string, before time.Time) (int, error)
	// DeleteExpiredDedup / DeleteOldDlq / DeleteClosedAggGroups 批量行清理；返回删除数。
	DeleteExpiredDedup(ctx context.Context, limit int) (int, error)
	// DeleteExpiredReplay 清理已滑出时间窗的 ingress 防重放登记；返回删除数。
	DeleteExpiredReplay(ctx context.Context, limit int) (int, error)
	DeleteOldDlq(ctx context.Context, before time.Time, limit int) (int, error)
	DeleteClosedAggGroups(ctx context.Context, before time.Time, limit int) (int, error)
	// DeleteStaleChannelHealth 清理已关闭且久未更新的渠道健康行；返回删除数。
	DeleteStaleChannelHealth(ctx context.Context, before time.Time, limit int) (int, error)
	// 短信 / 语音渠道的运行表清理：久未使用的号码门闩、过期的渠道日用量、回执、事件撤回记录；返回删除数。
	DeleteStaleRecipientGates(ctx context.Context, before time.Time, limit int) (int, error)
	DeleteOldChannelUsage(ctx context.Context, before time.Time, limit int) (int, error)
	DeleteOldReceipts(ctx context.Context, before time.Time, limit int) (int, error)
	DeleteOldRecalls(ctx context.Context, before time.Time, limit int) (int, error)
	DeleteOldCallRefs(ctx context.Context, before time.Time, limit int) (int, error)
}

// 短信 / 语音运行表的保留期。号码门闩只需盖住最长的判定窗口（间隔与计数窗口都不超过 1 小时）；日用量留 90 天
// 供对账；回执随投递明细的保留期；撤回记录只在事件还可能有任务待发时有用，留 7 天。
const (
	recipientGateKeep = 24 * time.Hour
	channelUsageKeep  = 90 * 24 * time.Hour
	recallKeep        = 7 * 24 * time.Hour
)

// Locker 分布式互斥（PG advisory lock，专用连接会话级持有）：与各服务后台循环选主用的是
// 同一个接口（kit/loop）。
type Locker = loop.Locker

// 锁名。
const (
	LockMaintenance = "notify_maintenance"
	LockSweeper     = "notify_agg_sweeper"
)

// MaintenanceUsecase 分区维护与保留期清理（设计 §5.4）。
type MaintenanceUsecase struct {
	repo      MaintenanceRepo
	retention Retention
	ahead     int
	log       *slog.Logger
}

// NewMaintenanceUsecase new a MaintenanceUsecase（缺省保留期：event/dispatch 180d、
// delivery_log 90d、dlq 180d、dedup 24h、agg 7d；预建 2 个月）。
func NewMaintenanceUsecase(repo MaintenanceRepo, logger *slog.Logger) *MaintenanceUsecase {
	return &MaintenanceUsecase{
		repo: repo, log: logger, ahead: 2,
		retention: Retention{
			Event: 180 * 24 * time.Hour, Dispatch: 180 * 24 * time.Hour, DeliveryLog: 90 * 24 * time.Hour,
			Dlq: 180 * 24 * time.Hour, Dedup: 24 * time.Hour, AggGroup: 7 * 24 * time.Hour,
		},
	}
}

// WithRetention / WithPartitionsAhead 覆盖参数（零值保留缺省；RetainForever = 不删除）。
func (uc *MaintenanceUsecase) WithRetention(r Retention) *MaintenanceUsecase {
	// 负值（RetainForever）也要落进来：它表示「不删除」，RunOnce 据此跳过对应的清理。
	set := func(dst *time.Duration, v time.Duration) {
		if v != 0 {
			*dst = v
		}
	}
	set(&uc.retention.Event, r.Event)
	set(&uc.retention.Dispatch, r.Dispatch)
	set(&uc.retention.DeliveryLog, r.DeliveryLog)
	set(&uc.retention.Dlq, r.Dlq)
	if r.Dedup > 0 { // 去重门闩按各行自己的 expire_time 清理，没有「不删除」
		uc.retention.Dedup = r.Dedup
	}
	set(&uc.retention.AggGroup, r.AggGroup)
	return uc
}

// WithPartitionsAhead 预建月数。
func (uc *MaintenanceUsecase) WithPartitionsAhead(n int) *MaintenanceUsecase {
	if n > 0 {
		uc.ahead = n
	}
	return uc
}

// RunOnce 执行一轮：预建分区 → 过期分区 DROP → 小表清理。单步失败记日志继续
// 其余步骤（下轮重试），整体返回首个错误。
func (uc *MaintenanceUsecase) RunOnce(ctx context.Context, now time.Time) error {
	var first error
	keep := func(err error) {
		if err != nil && first == nil {
			first = err
		}
	}
	month := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	for _, table := range PartitionedTables {
		for i := 0; i <= uc.ahead; i++ {
			if err := uc.repo.EnsurePartition(ctx, table, month.AddDate(0, i, 0)); err != nil {
				uc.log.ErrorContext(ctx, "ensure partition failed", "table", table, "month", month.AddDate(0, i, 0).Format("2006-01"), "error", err)
				keep(fmt.Errorf("ensure partition %s: %w", table, err))
			}
		}
	}
	for table, ret := range map[string]time.Duration{
		"notify_event": uc.retention.Event, "notify_dispatch": uc.retention.Dispatch, "notify_delivery_log": uc.retention.DeliveryLog,
	} {
		if ret < 0 {
			continue // 显式配置为不删除
		}
		n, err := uc.repo.DropPartitionsBefore(ctx, table, now.Add(-ret))
		if err != nil {
			uc.log.ErrorContext(ctx, "drop expired partitions failed", "table", table, "error", err)
			keep(fmt.Errorf("drop partitions %s: %w", table, err))
		} else if n > 0 {
			uc.log.InfoContext(ctx, "expired partitions dropped", "table", table, "count", n)
		}
	}
	// 行级清理按批循环直到不足一批（单轮上限 cleanupMaxRounds 批）：原先每轮只删
	// 一批 5000 行，风暴期 notify_dedup（主机×规则的 dedup_key）增长远快于 1.4 行/s 的清理。
	sweep := func(name string, del func(limit int) (int, error)) {
		total := 0
		for round := 0; round < cleanupMaxRounds && ctx.Err() == nil; round++ {
			n, err := del(cleanupBatch)
			if err != nil {
				keep(fmt.Errorf("%s: %w", name, err))
				return
			}
			total += n
			if n < cleanupBatch {
				break
			}
		}
		if total > 0 {
			uc.log.InfoContext(ctx, "expired rows cleaned", "step", name, "count", total)
		}
	}
	sweep("delete expired dedup", func(limit int) (int, error) { return uc.repo.DeleteExpiredDedup(ctx, limit) })
	sweep("delete expired ingress replay", func(limit int) (int, error) { return uc.repo.DeleteExpiredReplay(ctx, limit) })
	if uc.retention.Dlq >= 0 {
		sweep("delete old dlq", func(limit int) (int, error) { return uc.repo.DeleteOldDlq(ctx, now.Add(-uc.retention.Dlq), limit) })
	}
	if uc.retention.AggGroup >= 0 {
		sweep("delete closed agg groups", func(limit int) (int, error) {
			return uc.repo.DeleteClosedAggGroups(ctx, now.Add(-uc.retention.AggGroup), limit)
		})
	}
	// 渠道健康行借用聚合组的保留期；聚合组配成不删除时它仍按缺省 7 天清理（只是已关闭的熔断状态）。
	healthKeep := uc.retention.AggGroup
	if healthKeep < 0 {
		healthKeep = 7 * 24 * time.Hour
	}
	sweep("delete stale channel health", func(limit int) (int, error) {
		return uc.repo.DeleteStaleChannelHealth(ctx, now.Add(-healthKeep), limit)
	})
	sweep("delete stale recipient gates", func(limit int) (int, error) {
		return uc.repo.DeleteStaleRecipientGates(ctx, now.Add(-recipientGateKeep), limit)
	})
	sweep("delete old channel usage", func(limit int) (int, error) {
		return uc.repo.DeleteOldChannelUsage(ctx, now.Add(-channelUsageKeep), limit)
	})
	if uc.retention.DeliveryLog >= 0 {
		sweep("delete old receipts", func(limit int) (int, error) {
			return uc.repo.DeleteOldReceipts(ctx, now.Add(-uc.retention.DeliveryLog), limit)
		})
	}
	sweep("delete old recalls", func(limit int) (int, error) { return uc.repo.DeleteOldRecalls(ctx, now.Add(-recallKeep), limit) })
	sweep("delete old call refs", func(limit int) (int, error) { return uc.repo.DeleteOldCallRefs(ctx, now.Add(-recallKeep), limit) })
	return first
}

// 行级清理批大小与单轮批数上限（5000 × 100 = 50 万行/轮）。
const (
	cleanupBatch     = 5000
	cleanupMaxRounds = 100
)

// DedupTTL 门闩有效期（ingress 写 expire_time 用）。
func (uc *MaintenanceUsecase) DedupTTL() time.Duration { return uc.retention.Dedup }

// BacklogCap 积压计数上限：读数达到该值表示"至少这么多"（计数查询有界扫描）。
const BacklogCap = 10001

// Backlog 积压快照（指标观测）。OldestPending / OldestDue 为最早到期时刻（零值 = 无积压）。
type Backlog struct {
	PendingEvents int64
	DueDispatches int64
	OldestPending time.Time
	OldestDue     time.Time
}

// BacklogRepo 积压查询（部分索引上的 count，指标抓取时执行）。
type BacklogRepo interface {
	Backlog(ctx context.Context) (Backlog, error)
}

// Pinger 数据库连通性探测（健康检查）。
type Pinger interface {
	Ping() error
}
