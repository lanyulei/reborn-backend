package data

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/idgen"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

var (
	_ biz.MaintenanceRepo     = (*maintenanceRepo)(nil)
	_ biz.SyncRecordPurgeRepo = (*maintenanceRepo)(nil)
	_ biz.WebhookRepo         = (*webhookRepo)(nil)
)

// maintenanceRepo 历史分区维护（kit/dbx.Partitioner：独立建表 + 短事务 ATTACH；lock_timeout 失败下轮重试）与同步记录清理。
type maintenanceRepo struct {
	data *Data
}

// NewMaintenanceRepo new a maintenanceRepo.
func NewMaintenanceRepo(data *Data) *maintenanceRepo { return &maintenanceRepo{data: data} }

// partitioner 历史表的分区维护（kit/dbx.Partitioner，与通知管道同一份实现）：<table>_YYYY_MM，UTC 月界。
func partitioner(table string) dbx.Partitioner {
	return dbx.Partitioner{Table: table, Column: "create_time", Granularity: dbx.Monthly}
}

// EnsurePartition implements biz.MaintenanceRepo。表名经白名单校验（Partitioner 校验），无外部输入。
func (r *maintenanceRepo) EnsurePartition(ctx context.Context, table string, month time.Time) error {
	return partitioner(table).Ensure(ctx, r.data.Pool, month)
}

// DropPartitionsBefore implements biz.MaintenanceRepo（DEFAULT 分区不动）。
func (r *maintenanceRepo) DropPartitionsBefore(ctx context.Context, table string, before time.Time) (int, error) {
	return partitioner(table).DropBefore(ctx, r.data.Pool, before)
}

// 同步任务与运行记录的保留期清理（语句幂等：多实例同时跑，后到者删到 0 行）。$1 保留期，$2 批大小；时间取数据库时钟，
// 与 finish_time 的写入同一时钟源。取行条件与迁移 0090 的部分索引谓词逐字一致：部分索引只有在查询条件能推出索引谓词
// 时才会用得上；按 finish_time 有序取满一批即停。
const (
	// purgeSyncRunsSQL 已结束且结束时间早于保留期的运行记录。各采集源最近一次运行（cmdb_sync_source.last_run_id）
	// 不在其中：数据面靠这个关联把租约过期的任务收尾并回写采集源状态（见 taskRepo.Claim），控制面也靠它展示最近一次同步。
	purgeSyncRunsSQL = `DELETE FROM cmdb_sync_run WHERE id IN (
	   SELECT r.id FROM cmdb_sync_run r
	   WHERE r.status IN (` + cmdbcontract.SQLRunFinished + `) AND r.finish_time < now() - $1::interval
	     AND NOT EXISTS (SELECT 1 FROM cmdb_sync_source s WHERE s.last_run_id = r.id)
	   ORDER BY r.finish_time LIMIT $2)`
	// purgeSyncTasksSQL 自身已结束、早于保留期、且它指向的运行记录已不存在的任务。运行记录只按自己的条件删，
	// 任务在它的运行记录删掉之后才可删：不会出现「任务没了、运行记录还在」；反过来（运行记录已删、任务下一轮才删）
	// 只是晚一轮，没有悬挂引用。
	purgeSyncTasksSQL = `DELETE FROM cmdb_sync_task WHERE id IN (
	   SELECT t.id FROM cmdb_sync_task t
	   WHERE t.status IN (` + cmdbcontract.SQLTaskFinished + `) AND t.finish_time < now() - $1::interval
	     AND NOT EXISTS (SELECT 1 FROM cmdb_sync_run r WHERE r.id = t.run_id)
	   ORDER BY t.finish_time LIMIT $2)`
)

// insufficientPrivilege SQLSTATE 42501（权限不足）。数据面账号是 cmdb_sync_role 的成员，两张表的 DELETE 授权来自迁移；
// 用字面量而不是引入 pgerrcode（不新增直接依赖）。
const insufficientPrivilege = "42501"

// wrapPurgeErr 包装清理语句的错误：权限不足换成 biz.ErrPurgeDenied（用例据此降级，不当作维护失败），其余原样包装。
func wrapPurgeErr(what string, err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == insufficientPrivilege {
		return fmt.Errorf("%s: %w", what, biz.ErrPurgeDenied)
	}
	return fmt.Errorf("%s: %w", what, err)
}

// PurgeRuns implements biz.SyncRecordPurgeRepo。
func (r *maintenanceRepo) PurgeRuns(ctx context.Context, olderThan time.Duration, limit int) (int, error) {
	tag, err := r.data.Pool.Exec(ctx, purgeSyncRunsSQL, olderThan, limit)
	if err != nil {
		return 0, wrapPurgeErr("purge sync runs", err)
	}
	return int(tag.RowsAffected()), nil
}

// PurgeTasks implements biz.SyncRecordPurgeRepo。
func (r *maintenanceRepo) PurgeTasks(ctx context.Context, olderThan time.Duration, limit int) (int, error) {
	tag, err := r.data.Pool.Exec(ctx, purgeSyncTasksSQL, olderThan, limit)
	if err != nil {
		return 0, wrapPurgeErr("purge sync tasks", err)
	}
	return int(tag.RowsAffected()), nil
}

// webhookRepo 回调接入仓储。
type webhookRepo struct {
	data *Data
}

// NewWebhookRepo new a webhookRepo.
func NewWebhookRepo(data *Data) *webhookRepo { return &webhookRepo{data: data} }

// GetWebhook implements biz.WebhookRepo.
func (r *webhookRepo) GetWebhook(ctx context.Context, sourceID string) (*biz.WebhookTarget, error) {
	var t biz.WebhookTarget
	err := r.data.Pool.QueryRow(ctx,
		"SELECT id, enabled AND credential IS NOT NULL, webhook_token_hash FROM cmdb_sync_source WHERE id = $1 AND delete_time IS NULL", sourceID).
		Scan(&t.ID, &t.Enabled, &t.TokenHash)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, biz.ErrWebhookSourceNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get webhook target: %w", err)
	}
	return &t, nil
}

// TouchWebhook implements biz.WebhookRepo（单语句条件更新 = 多实例安全的限流门闩）。
func (r *webhookRepo) TouchWebhook(ctx context.Context, sourceID string, minInterval time.Duration) (bool, error) {
	tag, err := r.data.Pool.Exec(ctx,
		"UPDATE cmdb_sync_source SET webhook_last_time = now() WHERE id = $1 AND (webhook_last_time IS NULL OR webhook_last_time < now() - $2::interval)",
		sourceID, minInterval)
	if err != nil {
		return false, fmt.Errorf("touch webhook: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// EnqueueTask implements biz.WebhookRepo（活动任务唯一约束下 ON CONFLICT DO NOTHING，再读回当前任务）。
func (r *webhookRepo) EnqueueTask(ctx context.Context, sourceID, trigger string) (string, bool, error) {
	id, err := idgen.NewID()
	if err != nil {
		return "", false, err
	}
	tag, err := r.data.Pool.Exec(ctx,
		`INSERT INTO cmdb_sync_task (id, source_id, trigger, status, create_time) VALUES ($1, $2, $3, $4, now())
		 ON CONFLICT (source_id) WHERE status IN (`+cmdbcontract.SQLTaskActive+`) DO NOTHING`, id, sourceID, trigger, cmdbcontract.TaskPending)
	if err != nil {
		return "", false, fmt.Errorf("enqueue webhook task: %w", err)
	}
	if tag.RowsAffected() == 1 {
		return id, true, nil
	}
	var current string
	if err := r.data.Pool.QueryRow(ctx, "SELECT id FROM cmdb_sync_task WHERE source_id = $1 AND status IN ("+cmdbcontract.SQLTaskActive+") LIMIT 1", sourceID).Scan(&current); err != nil {
		return "", false, fmt.Errorf("find active task: %w", err)
	}
	return current, false, nil
}
