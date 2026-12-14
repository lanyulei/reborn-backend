package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/pluginhost"
	"github.com/lanyulei/reborn/backend/kit/secretbox"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

var (
	_ biz.SyncSourceRepo     = (*syncSourceRepo)(nil)
	_ biz.SyncTaskRepo       = (*syncTaskRepo)(nil)
	_ biz.SyncRunRepo        = (*syncRunRepo)(nil)
	_ biz.ScopedConflictRepo = (*syncRunRepo)(nil)
	_ biz.CredentialSealer   = (*SyncSecretBox)(nil)
)

// SyncSecretBox 采集源凭据加密器：与通知渠道同一主密钥（notify.master.key）、同一
// kit/secretbox 实现；core 只 Seal（只写不读），数据面只 Open。
type SyncSecretBox struct {
	box secretbox.Sealer
}

// NewSyncSecretBox 由顶层 data 包构造的加密器（只写面）包装。
func NewSyncSecretBox(box secretbox.Sealer) *SyncSecretBox { return &SyncSecretBox{box: box} }

// Seal implements biz.CredentialSealer.
func (b *SyncSecretBox) Seal(plaintext string) ([]byte, error) {
	out, err := b.box.Seal(plaintext)
	if errors.Is(err, secretbox.ErrUnavailable) {
		return nil, biz.ErrSecretUnavailable
	}
	return out, err
}

type syncSourceRepo struct {
	data *basedata.Data
}

// NewSyncSourceRepo new a syncSourceRepo.
func NewSyncSourceRepo(data *basedata.Data) *syncSourceRepo { return &syncSourceRepo{data: data} }

// syncSourceColumns 采集源查询列序（s = cmdb_sync_source）；active_task 由子查询给出。
const syncSourceColumns = `s.id, s.name, s.provider, s.config, s.credential IS NOT NULL, s.env, s.interval_seconds, s.grace_period_seconds,
	s.enabled, s.next_run_time, s.last_run_id, s.last_run_time, s.last_status,
	EXISTS (SELECT 1 FROM cmdb_sync_task t WHERE t.source_id = s.id AND t.status IN (` + cmdbcontract.SQLTaskActive + `)),
	s.webhook_token_hash IS NOT NULL,
	s.version, s.create_user, s.update_user, s.create_time, s.update_time,
	(SELECT count(*) FROM cmdb_ci c WHERE c.source = 'sync:' || s.id::text AND c.source <> 'manual' AND c.delete_time IS NULL AND c.stale)`

func scanSyncSource(scan func(dest ...any) error) (*biz.SyncSource, error) {
	var src biz.SyncSource
	var lastRunID, createUser, updateUser *string
	if err := scan(&src.ID, &src.Name, &src.Provider, &src.Config, &src.HasCredential, &src.Env, &src.IntervalSeconds, &src.GracePeriodSeconds,
		&src.Enabled, &src.NextRunTime, &lastRunID, &src.LastRunTime, &src.LastStatus, &src.ActiveTask, &src.WebhookEnabled,
		&src.Version, &createUser, &updateUser, &src.CreateTime, &src.UpdateTime, &src.StaleCount); err != nil {
		return nil, err
	}
	if lastRunID != nil {
		src.LastRunID = *lastRunID
	}
	if createUser != nil {
		src.CreateUser = *createUser
	}
	if updateUser != nil {
		src.UpdateUser = *updateUser
	}
	return &src, nil
}

// execer 是连接池与事务共有的执行面。
type execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// pluginShareLockAttempts 对插件登记行加共享锁的尝试次数。替换插件清单是「删掉再插回」：
// 等锁期间旧行被删、同名新行不在本语句的快照里，第一次会落空；换一条语句（新快照）再看一次，
// 才能区分「被替换了」与「真的没了」。
const pluginShareLockAttempts = 2

// Create implements biz.SyncSourceRepo：内置提供方单条语句插入；提供方是插件时在一个事务内
// 先对插件登记行加共享锁（FOR SHARE）再插入，登记行不在返回 biz.SourceProviderGone。
// 共享锁与插件包删除 / 替换插件清单时的排他锁互斥（见 data/plugin 的 lockBundle）：
// 要么删除方等到本事务提交后在引用检查里看到这个采集源，要么本事务等到对方提交后发现插件已不在。
func (r *syncSourceRepo) Create(ctx context.Context, src *biz.SyncSource, credential []byte) error {
	if cmdbcontract.IsBuiltinProvider(src.Provider) {
		return insertSyncSource(ctx, r.data.Pool, src, credential)
	}
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		registered := false
		for attempt := 0; attempt < pluginShareLockAttempts && !registered; attempt++ {
			var one int
			err := tx.QueryRow(ctx,
				"SELECT 1 FROM plugin_item WHERE name = $1 AND group_code = $2 FOR SHARE", src.Provider, pluginhost.GroupCMDB).Scan(&one)
			switch {
			case err == nil:
				registered = true
			case !errors.Is(err, pgx.ErrNoRows):
				return fmt.Errorf("lock cmdb plugin %s: %w", src.Provider, err)
			}
		}
		if !registered {
			return biz.SourceProviderGone(src.Provider)
		}
		return insertSyncSource(ctx, tx, src, credential)
	})
}

// insertSyncSource 插入采集源；名称冲突返回 ErrSourceNameExists。
func insertSyncSource(ctx context.Context, q execer, src *biz.SyncSource, credential []byte) error {
	_, err := q.Exec(ctx,
		`INSERT INTO cmdb_sync_source (id, name, provider, config, credential, env, interval_seconds, grace_period_seconds, enabled,
		   next_run_time, last_status, version, create_user, update_user, create_time, update_time)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)`,
		src.ID, src.Name, src.Provider, src.Config, dbx.NilIfEmptyBytes(credential), src.Env, src.IntervalSeconds, src.GracePeriodSeconds, src.Enabled,
		src.NextRunTime, src.LastStatus, src.Version, dbx.NilIfEmpty(src.CreateUser), dbx.NilIfEmpty(src.UpdateUser), src.CreateTime, src.UpdateTime)
	if err != nil {
		if dbx.IsUniqueViolation(err, "uq_cmdb_sync_source_name") {
			return biz.ErrSourceNameExists
		}
		return fmt.Errorf("insert cmdb sync source: %w", err)
	}
	return nil
}

// ProvidersInUse implements biz.ProviderUsageRepo.
func (r *syncSourceRepo) ProvidersInUse(ctx context.Context, providers []string) ([]string, error) {
	if len(providers) == 0 {
		return nil, nil
	}
	rows, err := r.data.Pool.Query(ctx,
		"SELECT DISTINCT s.provider FROM cmdb_sync_source s WHERE s.provider = ANY($1) AND s.delete_time IS NULL ORDER BY s.provider", providers)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// Get implements biz.SyncSourceRepo.
func (r *syncSourceRepo) Get(ctx context.Context, id string) (*biz.SyncSource, error) {
	row := r.data.Pool.QueryRow(ctx, "SELECT "+syncSourceColumns+" FROM cmdb_sync_source s WHERE s.id = $1 AND s.delete_time IS NULL", id)
	src, err := scanSyncSource(row.Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrSourceNotFound, "get cmdb sync source")
	}
	return src, nil
}

// List implements biz.SyncSourceRepo.
func (r *syncSourceRepo) List(ctx context.Context, filter biz.SyncSourceFilter, page, pageSize int64) ([]*biz.SyncSource, int64, error) {
	where := " WHERE s.delete_time IS NULL"
	args := make([]any, 0, 4)
	if filter.Keyword != "" {
		args = append(args, dbx.LikeContains(filter.Keyword))
		where += fmt.Sprintf(" AND s.name ILIKE $%d", len(args))
	}
	if filter.Provider != "" {
		args = append(args, filter.Provider)
		where += fmt.Sprintf(" AND s.provider = $%d", len(args))
	}
	var total int64
	if err := r.data.Pool.QueryRow(ctx, "SELECT count(*) FROM cmdb_sync_source s"+where, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count cmdb sync sources: %w", err)
	}
	if total == 0 {
		return nil, 0, nil
	}
	args = append(args, pageSize, (page-1)*pageSize)
	rows, err := r.data.Pool.Query(ctx, "SELECT "+syncSourceColumns+" FROM cmdb_sync_source s"+where+
		fmt.Sprintf(" ORDER BY s.create_time DESC, s.id DESC LIMIT $%d OFFSET $%d", len(args)-1, len(args)), args...)
	if err != nil {
		return nil, 0, fmt.Errorf("list cmdb sync sources: %w", err)
	}
	defer rows.Close()
	items := make([]*biz.SyncSource, 0, pageSize)
	for rows.Next() {
		src, err := scanSyncSource(rows.Scan)
		if err != nil {
			return nil, 0, fmt.Errorf("scan cmdb sync source: %w", err)
		}
		items = append(items, src)
	}
	return items, total, rows.Err()
}

// Update implements biz.SyncSourceRepo（乐观锁；credential nil = 保留）。next_run_time 不取调用方回传的
// 值（src.NextRunTime 被忽略），按行内旧值与库内时钟调整——SET 右侧引用的列都是更新前的值：
//   - 更新后启用且尚无计划时间：置为 now()（调度器只取 next_run_time <= now 的源，NULL 永远不到期）；
//   - 周期变化：不晚于 now() + 新周期（缩短周期立即生效，放宽周期不动原有计划）；
//   - 其余保持调度器维护的值——调度器推进 next_run_time 时不升 version，乐观锁拦不住旧值覆盖。
//
// 乐观锁条件（version）与原先一致。
func (r *syncSourceRepo) Update(ctx context.Context, src *biz.SyncSource, expectedVersion int64, credential []byte) error {
	tag, err := r.data.Pool.Exec(ctx,
		`UPDATE cmdb_sync_source s SET name = $1, config = $2, credential = COALESCE($3, credential), env = $4,
		   interval_seconds = $5::integer, grace_period_seconds = $6, enabled = $7::boolean,
		   next_run_time = CASE
		       WHEN $7::boolean AND s.next_run_time IS NULL THEN now()
		       WHEN s.interval_seconds <> $5::integer AND s.next_run_time IS NOT NULL
		           THEN LEAST(s.next_run_time, now() + make_interval(secs => $5::integer))
		       ELSE s.next_run_time END,
		   version = version + 1, update_user = $8, update_time = $9
		 WHERE s.id = $10 AND s.version = $11 AND s.delete_time IS NULL`,
		src.Name, src.Config, dbx.NilIfEmptyBytes(credential), src.Env, src.IntervalSeconds, src.GracePeriodSeconds, src.Enabled,
		dbx.NilIfEmpty(src.UpdateUser), src.UpdateTime, src.ID, expectedVersion)
	if err != nil {
		if dbx.IsUniqueViolation(err, "uq_cmdb_sync_source_name") {
			return biz.ErrSourceNameExists
		}
		return fmt.Errorf("update cmdb sync source: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrSourceVersionConflict
	}
	return nil
}

// SoftDelete implements biz.SyncSourceRepo.
func (r *syncSourceRepo) SoftDelete(ctx context.Context, id string, now time.Time) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, "UPDATE cmdb_sync_source SET delete_time = $1, enabled = false, update_time = $1 WHERE id = $2 AND delete_time IS NULL", now, id)
		if err != nil {
			return fmt.Errorf("soft delete cmdb sync source: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return biz.ErrSourceNotFound
		}
		// 采集源不再同步：它的冲突清单不会再刷新，一并清理。
		if _, err := tx.Exec(ctx, "DELETE FROM cmdb_sync_conflict WHERE source = $1", cmdbcontract.SourceOf(id)); err != nil {
			return fmt.Errorf("clear sync conflicts: %w", err)
		}
		if _, err := tx.Exec(ctx, "DELETE FROM cmdb_sync_conflict_stat WHERE source = $1", cmdbcontract.SourceOf(id)); err != nil {
			return fmt.Errorf("clear sync conflict stat: %w", err)
		}
		return nil
	})
}

// SetWebhookHash implements biz.SyncSourceRepo.
func (r *syncSourceRepo) SetWebhookHash(ctx context.Context, id string, hash []byte) error {
	tag, err := r.data.Pool.Exec(ctx, "UPDATE cmdb_sync_source SET webhook_token_hash = $1, update_time = now() WHERE id = $2 AND delete_time IS NULL",
		dbx.NilIfEmptyBytes(hash), id)
	if err != nil {
		return fmt.Errorf("set webhook hash: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrSourceNotFound
	}
	return nil
}

type syncTaskRepo struct {
	data *basedata.Data
}

// NewSyncTaskRepo new a syncTaskRepo.
func NewSyncTaskRepo(data *basedata.Data) *syncTaskRepo { return &syncTaskRepo{data: data} }

// Create implements biz.SyncTaskRepo（同源未完成任务由 partial unique index 拒绝）。
func (r *syncTaskRepo) Create(ctx context.Context, task *biz.SyncTask) error {
	_, err := r.data.Pool.Exec(ctx,
		"INSERT INTO cmdb_sync_task (id, source_id, trigger, status, create_user, create_time) VALUES ($1, $2, $3, $4, $5, $6)",
		task.ID, task.SourceID, task.Trigger, task.Status, dbx.NilIfEmpty(task.CreateUser), task.CreateTime)
	if err != nil {
		if dbx.IsUniqueViolation(err, "uq_cmdb_sync_task_active") {
			return biz.ErrSyncBusy
		}
		if dbx.IsForeignKeyViolation(err) {
			return biz.ErrSourceNotFound
		}
		return fmt.Errorf("insert cmdb sync task: %w", err)
	}
	return nil
}

type syncRunRepo struct {
	data *basedata.Data
}

// NewSyncRunRepo new a syncRunRepo.
func NewSyncRunRepo(data *basedata.Data) *syncRunRepo { return &syncRunRepo{data: data} }

// ListBySource implements biz.SyncRunRepo（时间倒序）；status 为空 = 不按状态过滤。
func (r *syncRunRepo) ListBySource(ctx context.Context, sourceID, status string, page, pageSize int64) ([]*biz.SyncRun, int64, error) {
	var total int64
	if err := r.data.Pool.QueryRow(ctx, "SELECT count(*) FROM cmdb_sync_run WHERE source_id = $1 AND ($2 = '' OR status = $2)", sourceID, status).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count cmdb sync runs: %w", err)
	}
	if total == 0 {
		return nil, 0, nil
	}
	rows, err := r.data.Pool.Query(ctx,
		`SELECT id, source_id, task_id, status, discovered, created, updated, unchanged, disappeared, retired, failed, error, errors, start_time, finish_time
		 FROM cmdb_sync_run WHERE source_id = $1 AND ($2 = '' OR status = $2)
		 ORDER BY start_time DESC, id DESC LIMIT $3 OFFSET $4`, sourceID, status, pageSize, (page-1)*pageSize)
	if err != nil {
		return nil, 0, fmt.Errorf("list cmdb sync runs: %w", err)
	}
	defer rows.Close()
	items := make([]*biz.SyncRun, 0, pageSize)
	for rows.Next() {
		var run biz.SyncRun
		var errs []byte
		if err := rows.Scan(&run.ID, &run.SourceID, &run.TaskID, &run.Status, &run.Discovered, &run.Created, &run.Updated, &run.Unchanged,
			&run.Disappeared, &run.Retired, &run.Failed, &run.Error, &errs, &run.StartTime, &run.FinishTime); err != nil {
			return nil, 0, fmt.Errorf("scan cmdb sync run: %w", err)
		}
		if len(errs) > 0 {
			if err := json.Unmarshal(errs, &run.Errors); err != nil {
				return nil, 0, fmt.Errorf("decode cmdb sync run errors: %w", err)
			}
		}
		if run.Errors == nil {
			run.Errors = []cmdbcontract.RunError{}
		}
		items = append(items, &run)
	}
	return items, total, rows.Err()
}

// ListConflicts implements biz.SyncRunRepo。
func (r *syncRunRepo) ListConflicts(ctx context.Context, sourceID string, page, pageSize int64) ([]*biz.SyncConflict, int64, error) {
	return r.listConflicts(ctx, sourceID, nil, page, pageSize)
}

// ListConflictsIn implements biz.ScopedConflictRepo：只取 modelCodes 内类型的冲突行，total 同口径。
func (r *syncRunRepo) ListConflictsIn(ctx context.Context, sourceID string, modelCodes []string, page, pageSize int64) ([]*biz.SyncConflict, int64, error) {
	return r.listConflicts(ctx, sourceID, modelCodes, page, pageSize)
}

// listConflicts 冲突清单；modelCodes 非 nil 时按类型过滤（空集合即无结果）。
func (r *syncRunRepo) listConflicts(ctx context.Context, sourceID string, modelCodes []string, page, pageSize int64) ([]*biz.SyncConflict, int64, error) {
	source := cmdbcontract.SourceOf(sourceID)
	where := "c.source = $1"
	args := []any{source}
	if modelCodes != nil {
		args = append(args, dbx.TextArray(modelCodes))
		where += " AND c.model_code = ANY($" + strconv.Itoa(len(args)) + ")"
	}
	var total int64
	if err := r.data.Pool.QueryRow(ctx, "SELECT count(*) FROM cmdb_sync_conflict c WHERE "+where, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count cmdb sync conflicts: %w", err)
	}
	if total == 0 {
		return nil, 0, nil
	}
	args = append(args, pageSize, (page-1)*pageSize)
	rows, err := r.data.Pool.Query(ctx,
		`SELECT c.model_code, COALESCE(m.name, ''), c.external_id, c.name, c.reason, c.first_seen, c.last_seen
		 FROM cmdb_sync_conflict c LEFT JOIN cmdb_model m ON m.code = c.model_code
		 WHERE `+where+` ORDER BY c.first_seen, c.model_code, c.external_id LIMIT $`+strconv.Itoa(len(args)-1)+` OFFSET $`+strconv.Itoa(len(args)), args...)
	if err != nil {
		return nil, 0, fmt.Errorf("list cmdb sync conflicts: %w", err)
	}
	defer rows.Close()
	items := make([]*biz.SyncConflict, 0, pageSize)
	for rows.Next() {
		var c biz.SyncConflict
		if err := rows.Scan(&c.ModelCode, &c.ModelName, &c.ExternalID, &c.Name, &c.Reason, &c.FirstSeen, &c.LastSeen); err != nil {
			return nil, 0, fmt.Errorf("scan cmdb sync conflict: %w", err)
		}
		items = append(items, &c)
	}
	return items, total, rows.Err()
}

// ClaimConflict implements biz.SyncRunRepo。
func (r *syncRunRepo) ClaimConflict(ctx context.Context, c *biz.ConflictClaim) error {
	return mapDeadlock(r.claimConflict(ctx, c))
}

func (r *syncRunRepo) claimConflict(ctx context.Context, c *biz.ConflictClaim) error {
	source := cmdbcontract.SourceOf(c.SourceID)
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		// 与对账互斥（对账事务全程持有同一把锁的共享模式）：认领期间不会有新的同锚点资源写入。
		if err := lockWithTimeout(ctx, tx, c.ModelCode, uniqueRuleLockSQL); err != nil {
			return err
		}
		var name string
		err := tx.QueryRow(ctx,
			"SELECT name FROM cmdb_sync_conflict WHERE source = $1 AND model_code = $2 AND external_id = $3",
			source, c.ModelCode, c.ExternalID).Scan(&name)
		if err != nil {
			return dbx.OrNotFoundf(err, biz.ErrConflictNotFound, "check sync conflict")
		}
		// 采集到的名称若被"另一条"资源占用，认领这条资源解决不了冲突（下次同步仍会因重名跳过），
		// 而认领又不可撤销——直接拒绝，提示去认领占用名称的那条。
		var heldByOther bool
		if err := tx.QueryRow(ctx,
			"SELECT EXISTS (SELECT 1 FROM cmdb_ci WHERE model_code = $1 AND name = $2 AND id <> $3 AND delete_time IS NULL)",
			c.ModelCode, name, c.CIID).Scan(&heldByOther); err != nil {
			return fmt.Errorf("check conflicting name: %w", err)
		}
		if heldByOther {
			return biz.ErrClaimWrongTarget
		}
		var taken bool
		if err := tx.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM cmdb_ci WHERE model_code = $1 AND source = $2 AND external_id = $3 AND delete_time IS NULL)`,
			c.ModelCode, source, c.ExternalID).Scan(&taken); err != nil {
			return fmt.Errorf("check external id: %w", err)
		}
		if taken {
			return biz.DuplicateExternalID()
		}
		var oldSource, oldExternal string
		err = tx.QueryRow(ctx,
			"SELECT source, external_id FROM cmdb_ci WHERE id = $1 AND model_code = $2 AND delete_time IS NULL FOR UPDATE",
			c.CIID, c.ModelCode).Scan(&oldSource, &oldExternal)
		if err != nil {
			return dbx.OrNotFoundf(err, biz.ErrCINotFound, "load cmdb ci")
		}
		if oldSource != biz.SourceManual {
			return biz.ErrClaimNotManual
		}
		if _, err := tx.Exec(ctx,
			`UPDATE cmdb_ci SET source = $2, external_id = $3, version = version + 1, update_user = $4, update_time = $5 WHERE id = $1`,
			c.CIID, source, c.ExternalID, dbx.NilIfEmpty(c.Actor.UserID), c.At); err != nil {
			return fmt.Errorf("claim cmdb ci: %w", err)
		}
		h := &biz.History{
			ID: c.HistoryID, CIID: c.CIID, Action: biz.ActionUpdate, Operator: c.Actor.UserID, Source: biz.SourceManual,
			RequestID: c.Actor.RequestID, CreateTime: c.At,
			Diff: map[string]any{
				"before": map[string]any{"source": oldSource, "externalId": oldExternal},
				"after":  map[string]any{"source": source, "externalId": c.ExternalID},
			},
		}
		if err := insertHistories(ctx, r.data, tx, []*biz.History{h}); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "DELETE FROM cmdb_sync_conflict WHERE source = $1 AND model_code = $2 AND external_id = $3",
			source, c.ModelCode, c.ExternalID); err != nil {
			return fmt.Errorf("clear sync conflict: %w", err)
		}
		return nil
	})
}

// ConflictsCapped implements biz.SyncRunRepo。
func (r *syncRunRepo) ConflictsCapped(ctx context.Context, sourceID string) (bool, error) {
	return r.conflictsCapped(ctx, sourceID, nil)
}

// ConflictsCappedIn implements biz.ScopedConflictRepo：只看 modelCodes 内类型的封顶情况。
func (r *syncRunRepo) ConflictsCappedIn(ctx context.Context, sourceID string, modelCodes []string) (bool, error) {
	return r.conflictsCapped(ctx, sourceID, modelCodes)
}

// conflictsCapped 封顶判定；modelCodes 非 nil 时只看这些类型。
func (r *syncRunRepo) conflictsCapped(ctx context.Context, sourceID string, modelCodes []string) (bool, error) {
	// 以数据面记录的真实总数为准（最近一次对账；认领 / 清理清单不会让它漂移）。
	var capped bool
	sql := `SELECT EXISTS (SELECT 1 FROM cmdb_sync_conflict_stat WHERE source = $1 AND total > $2`
	args := []any{cmdbcontract.SourceOf(sourceID), cmdbcontract.ConflictStoreLimit}
	if modelCodes != nil {
		args = append(args, dbx.TextArray(modelCodes))
		sql += " AND model_code = ANY($" + strconv.Itoa(len(args)) + ")"
	}
	if err := r.data.Pool.QueryRow(ctx, sql+")", args...).Scan(&capped); err != nil {
		return false, fmt.Errorf("check cmdb sync conflict cap: %w", err)
	}
	return capped, nil
}
