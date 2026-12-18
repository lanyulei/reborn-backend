package data

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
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
	// 按快照同步的采集源（推送型、容器平台）没有凭据：启用即可接收。
	err := r.data.Pool.QueryRow(ctx,
		`SELECT id, provider, config, enabled AND (credential IS NOT NULL OR provider = ANY($2::text[])), webhook_token_hash
		   FROM cmdb_sync_source WHERE id = $1 AND delete_time IS NULL`, sourceID, cmdbcontract.SnapshotProviders()).
		Scan(&t.ID, &t.Provider, &t.Config, &t.Enabled, &t.TokenHash)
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

// pushRepo 推送快照仓储。
type pushRepo struct {
	data *Data
	// authoritative 库里已经有权威范围列（迁移 0201）。只是「不必再查」的进程内记忆，不承载跨实例状态：为假时
	// 每次 Take 现查一次，查到即置真。这样新版数据面先于迁移发布时照常同步（只是不认权威范围），不会因为语句
	// 引用了还不存在的列而让全部按快照同步的采集源失败。
	authoritative atomic.Bool
}

// NewPushRepo new a pushRepo.
func NewPushRepo(data *Data) *pushRepo { return &pushRepo{data: data} }

// Store implements biz.PushRepo：全量先删掉该源尚未消费的快照（不论模式）再插入；增量直接追加，未消费的增量达上限拒绝。
func (r *pushRepo) Store(ctx context.Context, sourceID string, payload []byte, count int32, mode string) (string, error) {
	id, err := idgen.NewID()
	if err != nil {
		return "", err
	}
	err = dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if mode == cmdbcontract.PushModeMerge {
			var pending int
			if err := tx.QueryRow(ctx,
				"SELECT count(*) FROM cmdb_sync_push WHERE source_id = $1 AND consumed_time IS NULL AND mode = $2", sourceID, mode).Scan(&pending); err != nil {
				return fmt.Errorf("count pending merge snapshots: %w", err)
			}
			if pending >= cmdbcontract.PushMaxPendingMerges {
				return biz.ErrWebhookPushBacklog
			}
		} else if _, err := tx.Exec(ctx, "DELETE FROM cmdb_sync_push WHERE source_id = $1 AND consumed_time IS NULL", sourceID); err != nil {
			return fmt.Errorf("drop superseded snapshots: %w", err)
		}
		if _, err := tx.Exec(ctx,
			"INSERT INTO cmdb_sync_push (id, source_id, resource_count, payload, mode, received_time) VALUES ($1, $2, $3, $4, $5, now())",
			id, sourceID, count, payload, mode); err != nil {
			return fmt.Errorf("store snapshot: %w", err)
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	return id, nil
}

// Take implements biz.PushRepo：一个事务里取出该源尚未消费的快照（按接收顺序），从最新的全量起（更早的作废，一并标记
// 消费）；只有增量时整批都是增量（Partial）。没有未消费的则重放最近一份已消费的全量。
func (r *pushRepo) Take(ctx context.Context, sourceID string) (*biz.PushBatch, error) {
	batch := &biz.PushBatch{}
	err := dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		cols, err := r.snapshotColumns(ctx, tx)
		if err != nil {
			return err
		}
		rows, err := tx.Query(ctx,
			`SELECT `+cols+` FROM cmdb_sync_push
			  WHERE source_id = $1 AND consumed_time IS NULL ORDER BY received_time, id FOR UPDATE`, sourceID)
		if err != nil {
			return fmt.Errorf("take snapshots: %w", err)
		}
		var pending []*biz.PushSnapshot
		for rows.Next() {
			var p biz.PushSnapshot
			if err := rows.Scan(&p.ID, &p.SourceID, &p.ResourceCount, &p.Mode, &p.Payload, &p.ReceivedTime, &p.AuthoritativeModels); err != nil {
				rows.Close()
				return fmt.Errorf("scan snapshot: %w", err)
			}
			pending = append(pending, &p)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return fmt.Errorf("take snapshots: %w", err)
		}
		if len(pending) == 0 {
			var p biz.PushSnapshot
			err := tx.QueryRow(ctx,
				`SELECT `+cols+` FROM cmdb_sync_push
				  WHERE source_id = $1 AND mode = $2 ORDER BY received_time DESC LIMIT 1`, sourceID, cmdbcontract.PushModeFull).
				Scan(&p.ID, &p.SourceID, &p.ResourceCount, &p.Mode, &p.Payload, &p.ReceivedTime, &p.AuthoritativeModels)
			if errors.Is(err, pgx.ErrNoRows) {
				return biz.ErrPushNothing
			}
			if err != nil {
				return fmt.Errorf("replay snapshot: %w", err)
			}
			batch.Snapshots = []*biz.PushSnapshot{&p}
			return nil
		}
		start := 0
		for i, p := range pending {
			if p.Mode == cmdbcontract.PushModeFull {
				start = i
			}
		}
		batch.Partial = pending[start].Mode != cmdbcontract.PushModeFull
		batch.Snapshots = pending[start:]
		ids := make([]string, 0, len(pending))
		for _, p := range pending {
			ids = append(ids, p.ID)
		}
		if _, err := tx.Exec(ctx, "UPDATE cmdb_sync_push SET consumed_time = now() WHERE id = ANY($1::uuid[])", ids); err != nil {
			return fmt.Errorf("mark snapshots consumed: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return batch, nil
}

// pushSnapshotColumns 取快照的列清单；末位是权威范围（列还不存在时以 NULL 占位，等同于不声明）。两个都是常量，
// 不含任何外部输入。
const (
	pushSnapshotColumns       = "id, source_id, resource_count, mode, payload, received_time, " + cmdbcontract.PushAuthoritativeColumn
	pushSnapshotColumnsLegacy = "id, source_id, resource_count, mode, payload, received_time, NULL::text[]"
)

// snapshotColumns 取快照用的列清单：权威范围列（迁移 0201）在库里时带上它，否则以 NULL 占位。
func (r *pushRepo) snapshotColumns(ctx context.Context, tx pgx.Tx) (string, error) {
	if r.authoritative.Load() {
		return pushSnapshotColumns, nil
	}
	var ok bool
	if err := tx.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM information_schema.columns
		                 WHERE table_schema = current_schema() AND table_name = 'cmdb_sync_push' AND column_name = $1)`,
		cmdbcontract.PushAuthoritativeColumn).Scan(&ok); err != nil {
		return "", fmt.Errorf("probe snapshot columns: %w", err)
	}
	if !ok {
		return pushSnapshotColumnsLegacy, nil
	}
	r.authoritative.Store(true)
	return pushSnapshotColumns, nil
}

// Purge implements biz.PushRepo（每个源保留最近一份全量，其余已消费且早于阈值的删除）。
func (r *pushRepo) Purge(ctx context.Context, olderThan time.Duration) (int, error) {
	tag, err := r.data.Pool.Exec(ctx,
		`DELETE FROM cmdb_sync_push p WHERE p.consumed_time IS NOT NULL AND p.received_time < now() - $1::interval
		   AND p.id <> (SELECT id FROM cmdb_sync_push q WHERE q.source_id = p.source_id AND q.mode = $2 ORDER BY q.received_time DESC LIMIT 1)`,
		olderThan, cmdbcontract.PushModeFull)
	if err != nil {
		return 0, fmt.Errorf("purge snapshots: %w", err)
	}
	return int(tag.RowsAffected()), nil
}
