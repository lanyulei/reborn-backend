package data

import (
	"context"
	"fmt"
	"time"

	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/notify/internal/biz"
)

var _ biz.MaintenanceRepo = (*maintenanceRepo)(nil)

// maintenanceRepo 分区维护与行级清理（设计 §5.4；锁策略见评审 #17/#18）。
type maintenanceRepo struct {
	data *Data
}

// NewMaintenanceRepo new a maintenanceRepo.
func NewMaintenanceRepo(data *Data) *maintenanceRepo { return &maintenanceRepo{data: data} }

// partitioner 三张按月分区运行表共用的分区维护（kit/dbx.Partitioner：独立建表 + CHECK → 短事务迁出 DEFAULT 行
// 并 ATTACH，属主对齐父表，lock_timeout 2s）。分区命名与 core 迁移一致：<table>_YYYY_MM，UTC 月界。
func partitioner(table string) dbx.Partitioner {
	return dbx.Partitioner{Table: table, Column: "create_time", Granularity: dbx.Monthly}
}

// EnsurePartition implements biz.MaintenanceRepo（评审 #17：不用 CREATE TABLE … PARTITION OF，它对父表取
// ACCESS EXCLUSIVE 且扫描 DEFAULT，会阻塞 core 嵌在业务事务里的 INSERT）。
func (r *maintenanceRepo) EnsurePartition(ctx context.Context, table string, month time.Time) error {
	return partitioner(table).Ensure(ctx, r.data.Pool, month)
}

// DropPartitionsBefore implements biz.MaintenanceRepo：上界 ≤ before 的月分区 DROP（lock_timeout，失败下轮重试；
// DEFAULT 分区不动）。
func (r *maintenanceRepo) DropPartitionsBefore(ctx context.Context, table string, before time.Time) (int, error) {
	return partitioner(table).DropBefore(ctx, r.data.Pool, before)
}

// DeleteExpiredDedup implements biz.MaintenanceRepo.
func (r *maintenanceRepo) DeleteExpiredDedup(ctx context.Context, limit int) (int, error) {
	tag, err := r.data.Pool.Exec(ctx,
		"DELETE FROM notify_dedup WHERE (biz_id, dedup_key) IN (SELECT biz_id, dedup_key FROM notify_dedup WHERE expire_time < now() LIMIT $1)", limit)
	if err != nil {
		return 0, fmt.Errorf("delete expired dedup: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// DeleteExpiredReplay implements biz.MaintenanceRepo.
func (r *maintenanceRepo) DeleteExpiredReplay(ctx context.Context, limit int) (int, error) {
	tag, err := r.data.Pool.Exec(ctx,
		`DELETE FROM notify_ingress_replay WHERE (producer_id, signature) IN (
		   SELECT producer_id, signature FROM notify_ingress_replay WHERE expire_time < now() LIMIT $1)`, limit)
	if err != nil {
		return 0, fmt.Errorf("delete expired ingress replay: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// DeleteOldDlq implements biz.MaintenanceRepo.
func (r *maintenanceRepo) DeleteOldDlq(ctx context.Context, before time.Time, limit int) (int, error) {
	tag, err := r.data.Pool.Exec(ctx,
		"DELETE FROM notify_dlq WHERE id IN (SELECT id FROM notify_dlq WHERE create_time < $1 LIMIT $2)", before, limit)
	if err != nil {
		return 0, fmt.Errorf("delete old dlq: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// DeleteClosedAggGroups implements biz.MaintenanceRepo（评审 #13）。
func (r *maintenanceRepo) DeleteClosedAggGroups(ctx context.Context, before time.Time, limit int) (int, error) {
	tag, err := r.data.Pool.Exec(ctx,
		`DELETE FROM notify_agg_group WHERE group_key IN (
		   SELECT group_key FROM notify_agg_group
		   WHERE status = `+sqlAggClosed+` AND update_time < $1 AND (suppressed_until IS NULL OR suppressed_until < now()) LIMIT $2)`, before, limit)
	if err != nil {
		return 0, fmt.Errorf("delete closed agg groups: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// DeleteStaleChannelHealth implements biz.MaintenanceRepo：关闭态且久未更新的健康行
// （渠道已删/长期无流量）。
func (r *maintenanceRepo) DeleteStaleChannelHealth(ctx context.Context, before time.Time, limit int) (int, error) {
	tag, err := r.data.Pool.Exec(ctx,
		`DELETE FROM notify_channel_health WHERE channel_id IN (
		   SELECT channel_id FROM notify_channel_health WHERE open_until IS NULL AND update_time < $1 LIMIT $2)`, before, limit)
	if err != nil {
		return 0, fmt.Errorf("delete stale channel health: %w", err)
	}
	return int(tag.RowsAffected()), nil
}
