package data

import (
	"context"
	"fmt"
	"regexp"
	"time"

	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/monitorcontract"
	"github.com/lanyulei/reborn/backend/monitor/internal/biz"
)

var (
	_ biz.PartitionRepo = (*maintenanceRepo)(nil)
	_ biz.RetentionRepo = (*maintenanceRepo)(nil)
)

// 判定记录表及其分区命名（与迁移 0069 一致：monitor_eval_record_YYYY_MM_DD，UTC 日界）。
const evalRecordTable = "monitor_eval_record"

// evalRecordPartitions 判定记录表的日分区维护（kit/dbx.Partitioner：独立建表 + CHECK、属主对齐父表、
// 短事务锁 DEFAULT → 迁出 → ATTACH，lock_timeout 2s；DROP 每个分区一个短事务）。
var evalRecordPartitions = dbx.Partitioner{Table: evalRecordTable, Column: "eval_time", Granularity: dbx.Daily}

// partitionPattern 只认本服务命名的日分区（测试用）。
var partitionPattern = regexp.MustCompile(`^monitor_eval_record_(\d{4})_(\d{2})_(\d{2})$`)

// maintenanceRepo 判定记录分区维护与过期数据清理。全部语句幂等，时间取数据库时钟。
type maintenanceRepo struct {
	data *Data
}

// NewMaintenanceRepo new a maintenanceRepo.
func NewMaintenanceRepo(data *Data) *maintenanceRepo { return &maintenanceRepo{data: data} }

// EnsurePartitions implements biz.PartitionRepo：当天（数据库时钟）与未来 ahead 天。
func (r *maintenanceRepo) EnsurePartitions(ctx context.Context, ahead int) error {
	day, err := evalRecordPartitions.Current(ctx, r.data.Pool)
	if err != nil {
		return err
	}
	return evalRecordPartitions.EnsureAhead(ctx, r.data.Pool, day, ahead)
}

// DropExpiredPartitions implements biz.PartitionRepo：上界 ≤ now() − retention 的日分区逐个 DROP
// （DEFAULT 分区与不认识的子表不动）。
//
// DROP 需要父表与 DEFAULT 分区的 ACCESS EXCLUSIVE（PG 要重算 DEFAULT 的分区约束）。不持有该锁的做法
// 只有 DETACH PARTITION CONCURRENTLY，而它在本表上不可用——PostgreSQL 18 实测：
//   - 父表有 DEFAULT 分区时直接报错 "cannot detach partitions concurrently when a default partition exists"；
//     DEFAULT 分区是分区维护失效时的兜底（写入不会因缺分区而失败），不能为此去掉；
//   - 它也不能在事务块内执行，于是无法与 lock_timeout 的 SET LOCAL 放在一起；
//   - 普通的 DETACH（非 CONCURRENTLY）拿的锁与 DROP 完全一样，多一步没有任何好处。
//
// 所以保留 DROP（kit/dbx.Partitioner.DropBefore）：每个分区一个极短的事务，lock_timeout 2s——拿不到锁就放弃，
// 且本轮不再尝试其余分区，下一轮重试。评估写入都是短事务，正常情况下几毫秒内即可拿到锁。
func (r *maintenanceRepo) DropExpiredPartitions(ctx context.Context, retention time.Duration) (int, error) {
	cutoff, err := r.before(ctx, retention)
	if err != nil {
		return 0, err
	}
	return evalRecordPartitions.DropBefore(ctx, r.data.Pool, cutoff)
}

// PurgeDefaultPartition implements biz.PartitionRepo：分区维护失效期间落进 DEFAULT 且已过保留期的行。
func (r *maintenanceRepo) PurgeDefaultPartition(ctx context.Context, retention time.Duration, limit int) (int, error) {
	before, err := r.before(ctx, retention)
	if err != nil {
		return 0, err
	}
	return evalRecordPartitions.PurgeDefault(ctx, r.data.Pool, before, limit)
}

// before 数据库时钟下 retention 之前的时刻（与写入同一时钟源）。
func (r *maintenanceRepo) before(ctx context.Context, retention time.Duration) (time.Time, error) {
	var t time.Time
	if err := r.data.Pool.QueryRow(ctx, "SELECT now() - $1::interval", retention).Scan(&t); err != nil {
		return time.Time{}, fmt.Errorf("read database clock: %w", err)
	}
	return t, nil
}

// PurgeAlerts implements biz.RetentionRepo：一条语句删除一批过期的非活跃告警，连同其通知记录、发件箱行、
// 时间线、事件动作、事件指令与升级进度（告警没了，这些行只是孤儿）。SKIP LOCKED 避开正被 core 回写的行，
// 下一批再处理。仍有待派发通知行的事件不清理：core 的派发事务是「发件箱行 → 告警行」，这里是「告警行 →
// 发件箱行」，两边同时命中同一事件会互相等锁；这类事件等它的发件箱行终结、过了保留期再清。
func (r *maintenanceRepo) PurgeAlerts(ctx context.Context, retention time.Duration, limit int) (int, error) {
	tag, err := r.data.Pool.Exec(ctx,
		`WITH old AS MATERIALIZED (
		   SELECT id FROM monitor_alert WHERE status <> $1 AND resolve_time < now() - $2::interval
		     AND NOT EXISTS (SELECT 1 FROM monitor_notify_outbox o WHERE o.alert_id = monitor_alert.id AND o.status = $4)
		   ORDER BY resolve_time LIMIT $3 FOR UPDATE SKIP LOCKED),
		 logs AS (DELETE FROM monitor_notify_log WHERE alert_id IN (SELECT id FROM old)),
		 outbox AS (DELETE FROM monitor_notify_outbox WHERE alert_id IN (SELECT id FROM old)),
		 events AS (DELETE FROM monitor_alert_event WHERE alert_id IN (SELECT id FROM old)),
		 actions AS (DELETE FROM monitor_alert_action WHERE alert_id IN (SELECT id FROM old)),
		 cmds AS (DELETE FROM monitor_alert_cmd WHERE alert_id IN (SELECT id FROM old)),
		 levels AS (DELETE FROM monitor_alert_escalation WHERE alert_id IN (SELECT id FROM old))
		 DELETE FROM monitor_alert WHERE id IN (SELECT id FROM old)`,
		monitorcontract.AlertFiring, retention, limit, monitorcontract.OutboxPending)
	if err != nil {
		return 0, fmt.Errorf("purge expired alerts: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// PurgeOutbox implements biz.RetentionRepo：已派发 / 已丢弃且过了保留期的发件箱行。
func (r *maintenanceRepo) PurgeOutbox(ctx context.Context, retention time.Duration, limit int) (int, error) {
	tag, err := r.data.Pool.Exec(ctx,
		`DELETE FROM monitor_notify_outbox WHERE id IN (
		   SELECT id FROM monitor_notify_outbox WHERE status <> $1 AND done_time < now() - $2::interval LIMIT $3)`,
		monitorcontract.OutboxPending, retention, limit)
	if err != nil {
		return 0, fmt.Errorf("purge outbox: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// PurgeEngineEvents implements biz.RetentionRepo：已派发 / 已丢弃且过了保留期的自监控事件。
func (r *maintenanceRepo) PurgeEngineEvents(ctx context.Context, retention time.Duration, limit int) (int, error) {
	tag, err := r.data.Pool.Exec(ctx,
		`DELETE FROM monitor_engine_event WHERE id IN (
		   SELECT id FROM monitor_engine_event WHERE status <> $1 AND done_time < now() - $2::interval LIMIT $3)`,
		monitorcontract.OutboxPending, retention, limit)
	if err != nil {
		return 0, fmt.Errorf("purge engine events: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// PurgeCommands implements biz.RetentionRepo：已处理且过了保留期的事件指令（告警已先被清理掉的那些）。
func (r *maintenanceRepo) PurgeCommands(ctx context.Context, retention time.Duration, limit int) (int, error) {
	tag, err := r.data.Pool.Exec(ctx,
		`DELETE FROM monitor_alert_cmd WHERE id IN (
		   SELECT id FROM monitor_alert_cmd WHERE status <> $1 AND done_time < now() - $2::interval LIMIT $3)`,
		monitorcontract.CmdPending, retention, limit)
	if err != nil {
		return 0, fmt.Errorf("purge alert commands: %w", err)
	}
	return int(tag.RowsAffected()), nil
}
