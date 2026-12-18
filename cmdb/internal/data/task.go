package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/idgen"

	"github.com/jackc/pgx/v5"
)

var (
	_ biz.TaskRepo      = (*taskRepo)(nil)
	_ biz.SchedulerRepo = (*schedulerRepo)(nil)
)

type taskRepo struct {
	data *Data
}

// NewTaskRepo new a taskRepo.
func NewTaskRepo(data *Data) *taskRepo { return &taskRepo{data: data} }

// Claim implements biz.TaskRepo：单事务内 SKIP LOCKED 选取 → 围栏更新为 running → 建运行记录 →
// 采集源 last_status=running。超过尝试上限的过期任务直接置 failed（含其运行记录）。
//
// 只选 scope 里本实例做得了的提供方的任务；等了超过 scope.Grace 仍无人领的任务不再挑实例
// （采集源行已不存在的任务同样不挑：领回来之后如实判失败）——除非同一提供方此刻有任务正在跑：那说明
// 有做得了的实例、只是在忙（一次同步可以远长于 Grace），排队的任务留给它，不能被做不了的实例领走判失败。
func (r *taskRepo) Claim(ctx context.Context, token string, lease time.Duration, scope biz.ClaimScope) (*biz.Task, error) {
	var task *biz.Task
	err := dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		// 先把尝试耗尽的过期任务收尾（幂等）：任务、运行记录与采集源 last_status 同一语句——
		// 否则源会一直显示 running。源只在仍指向该运行且为 running 时改写（不覆盖更新的结果）。
		if _, err := tx.Exec(ctx,
			`WITH dead AS (
			   UPDATE cmdb_sync_task SET status = $1, error = 'lease expired too many times', finish_time = now()
			   WHERE status = $2 AND lease_until < now() AND attempts >= $3 RETURNING run_id, source_id),
			 run AS (
			   UPDATE cmdb_sync_run r SET status = $4, error = 'lease expired too many times', finish_time = now()
			   FROM dead WHERE r.id = dead.run_id AND r.status = $5)
			 UPDATE cmdb_sync_source s SET last_status = $4
			 FROM dead WHERE s.id = dead.source_id AND s.last_run_id = dead.run_id AND s.last_status = $5`,
			cmdbcontract.TaskFailed, cmdbcontract.TaskRunning, cmdbcontract.TaskMaxAttempts, cmdbcontract.RunFailed, cmdbcontract.RunRunning); err != nil {
			return fmt.Errorf("reap dead tasks: %w", err)
		}
		var t biz.Task
		var prevRun *string
		err := tx.QueryRow(ctx,
			`SELECT t.id, t.source_id, t.trigger, t.attempts, t.run_id
			 FROM cmdb_sync_task t LEFT JOIN cmdb_sync_source s ON s.id = t.source_id
			 -- pending 任务的 lease_until 是「不早于此刻才可领」（Defer 放回时写入；入队的任务为 NULL）
			 WHERE ((t.status = $1 AND (t.lease_until IS NULL OR t.lease_until <= now()))
			     OR (t.status = $2 AND t.lease_until < now() AND t.attempts < $3))
			   AND (s.id IS NULL OR s.provider = ANY($4) OR (t.create_time <= now() - $5::interval
			     -- 同一提供方此刻有任务正在跑：说明有做得了的实例，只是在忙。排队的这个留给它，不由做不了的实例领走判失败。
			     AND NOT EXISTS (SELECT 1 FROM cmdb_sync_task b JOIN cmdb_sync_source bs ON bs.id = b.source_id
			                     WHERE b.status = $2 AND b.lease_until >= now() AND bs.provider = s.provider)))
			 ORDER BY t.create_time LIMIT 1 FOR UPDATE OF t SKIP LOCKED`,
			cmdbcontract.TaskPending, cmdbcontract.TaskRunning, cmdbcontract.TaskMaxAttempts,
			dbx.TextArray(scope.Providers), max(scope.Grace, 0)).
			Scan(&t.ID, &t.SourceID, &t.Trigger, &t.Attempts, &prevRun)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("select claimable task: %w", err)
		}
		// 被重领的任务：上一次运行记录置失败（其暂存行由调度器清理）。
		if prevRun != nil {
			if _, err := tx.Exec(ctx, "UPDATE cmdb_sync_run SET status = $1, error = 'lease expired', finish_time = now() WHERE id = $2 AND status = $3",
				cmdbcontract.RunFailed, *prevRun, cmdbcontract.RunRunning); err != nil {
				return fmt.Errorf("fail previous run: %w", err)
			}
		}
		runID, err := idgen.NewID()
		if err != nil {
			return err
		}
		t.Attempts++
		t.Token, t.RunID = token, runID
		if _, err := tx.Exec(ctx,
			`UPDATE cmdb_sync_task SET status = $1, attempts = $2, claimed_by = $3, lease_until = now() + $4::interval, run_id = $5,
			   start_time = COALESCE(start_time, now()) WHERE id = $6`,
			cmdbcontract.TaskRunning, t.Attempts, token, lease, runID, t.ID); err != nil {
			return fmt.Errorf("claim task: %w", err)
		}
		if _, err := tx.Exec(ctx, "INSERT INTO cmdb_sync_run (id, source_id, task_id, status, start_time) VALUES ($1, $2, $3, $4, now())",
			runID, t.SourceID, t.ID, cmdbcontract.RunRunning); err != nil {
			return fmt.Errorf("insert run: %w", err)
		}
		if _, err := tx.Exec(ctx, "UPDATE cmdb_sync_source SET last_status = $1, last_run_id = $2, last_run_time = now() WHERE id = $3",
			cmdbcontract.RunRunning, runID, t.SourceID); err != nil {
			return fmt.Errorf("mark source running: %w", err)
		}
		task = &t
		return nil
	})
	return task, err
}

// Renew implements biz.TaskRepo（属主围栏）。
func (r *taskRepo) Renew(ctx context.Context, task *biz.Task, lease time.Duration) error {
	tag, err := r.data.Pool.Exec(ctx,
		"UPDATE cmdb_sync_task SET lease_until = now() + $1::interval WHERE id = $2 AND claimed_by = $3 AND status = $4",
		lease, task.ID, task.Token, cmdbcontract.TaskRunning)
	if err != nil {
		return fmt.Errorf("renew lease: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrLeaseLost
	}
	return nil
}

// Finish implements biz.TaskRepo：任务终态 + 运行统计 + 采集源 last_* 同一事务，属主围栏。
func (r *taskRepo) Finish(ctx context.Context, task *biz.Task, status string, c biz.Counts, runErr string, samples []cmdbcontract.RunError) error {
	if samples == nil {
		samples = []cmdbcontract.RunError{}
	}
	errs, err := json.Marshal(samples)
	if err != nil {
		return fmt.Errorf("marshal run errors: %w", err)
	}
	runStatus := cmdbcontract.RunSucceeded
	if status != cmdbcontract.TaskSucceeded {
		runStatus = cmdbcontract.RunFailed
	}
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx,
			"UPDATE cmdb_sync_task SET status = $1, error = $2, finish_time = now() WHERE id = $3 AND claimed_by = $4 AND status = $5",
			status, runErr, task.ID, task.Token, cmdbcontract.TaskRunning)
		if err != nil {
			return fmt.Errorf("finish task: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return biz.ErrLeaseLost
		}
		if _, err := tx.Exec(ctx,
			`UPDATE cmdb_sync_run SET status = $1, discovered = $2, created = $3, updated = $4, unchanged = $5, disappeared = $6, retired = $7,
			   failed = $8, error = $9, errors = $10, finish_time = now() WHERE id = $11`,
			runStatus, c.Discovered, c.Created, c.Updated, c.Unchanged, c.Disappeared, c.Retired, c.Failed, runErr, errs, task.RunID); err != nil {
			return fmt.Errorf("finish run: %w", err)
		}
		if _, err := tx.Exec(ctx, "UPDATE cmdb_sync_source SET last_status = $1, last_run_id = $2, last_run_time = now() WHERE id = $3",
			runStatus, task.RunID, task.SourceID); err != nil {
			return fmt.Errorf("update source status: %w", err)
		}
		return nil
	})
}

// Defer implements biz.TaskRepo：属主围栏下任务回到 pending、attempts 回退（这次没采，不算一次尝试）、lease_until =
// now() + delay 作为「不早于此刻才可领」（Claim 对 pending 任务按它过滤）；本次运行记录删除（里面什么都没有）；
// 采集源 last_* 恢复为余下最近一次运行的结果（没有任何运行则回到 never）——只在源仍指向本次运行时改写。
func (r *taskRepo) Defer(ctx context.Context, task *biz.Task, delay time.Duration) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx,
			`UPDATE cmdb_sync_task SET status = $1, attempts = GREATEST(attempts - 1, 0), claimed_by = '', lease_until = now() + $2::interval,
			   run_id = NULL, start_time = NULL
			 WHERE id = $3 AND claimed_by = $4 AND status = $5`,
			cmdbcontract.TaskPending, max(delay, 0), task.ID, task.Token, cmdbcontract.TaskRunning)
		if err != nil {
			return fmt.Errorf("defer task: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return biz.ErrLeaseLost
		}
		if _, err := tx.Exec(ctx, "DELETE FROM cmdb_sync_run WHERE id = $1 AND status = $2", task.RunID, cmdbcontract.RunRunning); err != nil {
			return fmt.Errorf("drop deferred run: %w", err)
		}
		if _, err := tx.Exec(ctx,
			`UPDATE cmdb_sync_source s SET last_run_id = prev.id, last_run_time = prev.start_time, last_status = COALESCE(prev.status, $3)
			 FROM (SELECT $1::uuid AS sid) x
			 LEFT JOIN LATERAL (SELECT id, status, start_time FROM cmdb_sync_run WHERE source_id = x.sid ORDER BY start_time DESC LIMIT 1) prev ON true
			 WHERE s.id = x.sid AND s.last_run_id = $2`,
			task.SourceID, task.RunID, cmdbcontract.RunNever); err != nil {
			return fmt.Errorf("restore source status: %w", err)
		}
		return nil
	})
}

type schedulerRepo struct {
	data *Data
}

// NewSchedulerRepo new a schedulerRepo.
func NewSchedulerRepo(data *Data) *schedulerRepo { return &schedulerRepo{data: data} }

// EnqueueDue implements biz.SchedulerRepo：到期源插入 schedule 任务（活动任务唯一约束下
// ON CONFLICT DO NOTHING），并把 next_run_time 推进到 now + interval（已有活动任务的源也推进，
// 避免任务结束后立刻再次入队）。
//
// 按快照同步的采集源另有一个「消失过宽限期后的补跑」条件：它们不按周期跑，资源被标记消失之后要是再没有新快照，
// 就没有下一次对账去退役它（退役只发生在对账里）。所以名下有「消失已过宽限期、仍未退役」的资源时补跑一次——
// 执行器没有未消费的快照可取，重放最近一份全量（PushRepo.Take），那一轮对账把它们退役。不空转的三个约束：
//   - 一个资源只触发一次：要求采集源最近一次运行早于该资源的到期时刻（missing_since + 宽限期）。补跑过一次而它
//     仍未退役（重放的那份全量对它所在的类型受空集保护、类型已不在登记范围等）就不再为它入队；
//   - 补跑失败不热循环：最近一次运行失败时隔 cmdbcontract.PushRetireRetryInterval 才再补；
//   - 只在该采集源最新的一份快照是全量时补：从没收到过全量的没有可重放的（补了只会失败）；全量之后又收到过
//     增量的不补——重放那份全量会把增量后来更新的属性盖回去，这类采集源等下一份快照到来时照常对账。
//
// 资源那一侧的判断走部分索引 idx_cmdb_ci_missing（迁移 0201）：谓词写成与索引逐字一致的字面量。时刻一律取
// 数据库 now()。多实例：与另一个条件一样受 FOR UPDATE SKIP LOCKED 与活动任务唯一约束保护，重复入队是空操作。
func (r *schedulerRepo) EnqueueDue(ctx context.Context, now time.Time) (int, error) {
	var n int
	err := dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx,
			// 按快照同步的采集源（推送型、容器平台）不按周期跑：只在有未消费的快照时入队（推送型通常推送时已入队，
			// 这里兜住「推送时已有任务在跑」的情况；容器平台的快照由控制面写入，全靠这里入队）。
			`SELECT s.id FROM cmdb_sync_source s WHERE s.enabled AND s.delete_time IS NULL
			    AND ((s.provider <> ALL($2::text[]) AND s.credential IS NOT NULL AND s.next_run_time <= $1)
			      OR (s.provider = ANY($2::text[])
			          AND NOT EXISTS (SELECT 1 FROM cmdb_sync_task t WHERE t.source_id = s.id AND t.status IN (`+cmdbcontract.SQLTaskActive+`))
			          AND (EXISTS (SELECT 1 FROM cmdb_sync_push p WHERE p.source_id = s.id AND p.consumed_time IS NULL)
			            OR (EXISTS (SELECT 1 FROM cmdb_ci c
			                         WHERE c.source = 'sync:' || s.id::text AND c.source <> 'manual' AND c.delete_time IS NULL
			                           AND c.missing_since IS NOT NULL AND c.status <> `+cmdbcontract.SQLCIRetired+`
			                           AND c.missing_since <= now() - make_interval(secs => s.grace_period_seconds)
			                           AND (s.last_run_time IS NULL
			                                OR s.last_run_time < c.missing_since + make_interval(secs => s.grace_period_seconds)
			                                OR (s.last_status = $3 AND s.last_run_time <= now() - $4::interval)))
			                AND EXISTS (SELECT 1 FROM cmdb_sync_push p WHERE p.source_id = s.id AND p.mode = $5
			                             AND NOT EXISTS (SELECT 1 FROM cmdb_sync_push q
			                                              WHERE q.source_id = s.id AND q.received_time > p.received_time))))))
			 ORDER BY s.next_run_time FOR UPDATE SKIP LOCKED LIMIT 100`,
			now, cmdbcontract.SnapshotProviders(), cmdbcontract.RunFailed, cmdbcontract.PushRetireRetryInterval, cmdbcontract.PushModeFull)
		if err != nil {
			return fmt.Errorf("select due sources: %w", err)
		}
		ids := make([]string, 0, 16)
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			ids = append(ids, id)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, id := range ids {
			taskID, err := idgen.NewID()
			if err != nil {
				return err
			}
			tag, err := tx.Exec(ctx,
				`INSERT INTO cmdb_sync_task (id, source_id, trigger, status, create_time) VALUES ($1, $2, $3, $4, now())
				 ON CONFLICT (source_id) WHERE status IN (`+cmdbcontract.SQLTaskActive+`) DO NOTHING`,
				taskID, id, cmdbcontract.TriggerSchedule, cmdbcontract.TaskPending)
			if err != nil {
				return fmt.Errorf("enqueue task: %w", err)
			}
			n += int(tag.RowsAffected())
			if _, err := tx.Exec(ctx,
				"UPDATE cmdb_sync_source SET next_run_time = $1::timestamptz + make_interval(secs => interval_seconds) WHERE id = $2", now, id); err != nil {
				return fmt.Errorf("advance next_run_time: %w", err)
			}
		}
		return nil
	})
	return n, err
}

// MarkStale implements biz.SchedulerRepo（仅同步来源、未退役、未删除的资源）。
// source <> 'manual' 与连接条件等价（'sync:…' 不可能是 'manual'），写出来是为了让规划器能用部分索引
// idx_cmdb_ci_source（谓词含 source <> 'manual'），不必每分钟全表扫描 cmdb_ci。
// 停用中的采集源不参与：停用是管理员的主动决定，其资源本来就不会再被同步确认，按周期整批标陈旧
// 只会每小时发一次无从处理的 cmdb.sync.stale 告警。已删除的采集源照旧按周期判定陈旧（core 删除
// 采集源时的既定语义），与它删除前是否启用无关。
func (r *schedulerRepo) MarkStale(ctx context.Context, multiplier int32) (int, error) {
	tag, err := r.data.Pool.Exec(ctx,
		`UPDATE cmdb_ci c SET stale = true, update_time = now()
		 FROM cmdb_sync_source s
		 WHERE c.source = 'sync:' || s.id::text AND c.source <> 'manual' AND c.delete_time IS NULL AND NOT c.stale AND c.status <> $1
		   AND (s.enabled OR s.delete_time IS NOT NULL)
		   AND c.last_synced_at < now() - make_interval(secs => s.interval_seconds * $2)`,
		cmdbcontract.CIStatusRetired, multiplier)
	if err != nil {
		return 0, fmt.Errorf("mark stale: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// ListStaleForNotify implements biz.SchedulerRepo：与 MarkStale 同一组谓词（同步来源、未删除、未退役、采集源启用或
// 已删除），再加上已陈旧、负责人是平台用户（uuid）、last_synced_at 早于 now - interval×cycles。按最旧的在前。
func (r *schedulerRepo) ListStaleForNotify(ctx context.Context, cycles int32, limit int) ([]biz.StaleCI, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT c.id, c.name, c.model_code, c.env, c.owner, s.id, s.name, s.delete_time IS NOT NULL, s.enabled, s.last_status,
		        s.interval_seconds, c.last_synced_at
		 FROM cmdb_ci c JOIN cmdb_sync_source s ON c.source = 'sync:' || s.id::text
		 WHERE c.source <> 'manual' AND c.delete_time IS NULL AND c.stale AND c.status <> $1
		   AND c.owner ~ '^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$'
		   AND (s.enabled OR s.delete_time IS NOT NULL)
		   AND c.last_synced_at < now() - make_interval(secs => s.interval_seconds * $2)
		 ORDER BY c.last_synced_at, c.id LIMIT $3`,
		cmdbcontract.CIStatusRetired, cycles, limit)
	if err != nil {
		return nil, fmt.Errorf("list stale resources: %w", err)
	}
	defer rows.Close()
	items := make([]biz.StaleCI, 0, 32)
	for rows.Next() {
		var ci biz.StaleCI
		var syncedAt *time.Time
		if err := rows.Scan(&ci.ID, &ci.Name, &ci.ModelCode, &ci.Env, &ci.Owner, &ci.SourceID, &ci.SourceName, &ci.SourceDeleted,
			&ci.SourceEnabled, &ci.SourceLastStatus, &ci.IntervalSeconds, &syncedAt); err != nil {
			return nil, fmt.Errorf("scan stale resource: %w", err)
		}
		if syncedAt != nil {
			ci.LastSyncedAt = *syncedAt
		}
		items = append(items, ci)
	}
	return items, rows.Err()
}

// PurgeStaging implements biz.SchedulerRepo：运行已终态（或不存在）且开始时间早于阈值的暂存行。
// 在途与否以任务租约为准：运行所属任务仍 running 且租约未过期时一律保留，无论它开始了多久——
// 只按开始时间判定的话，staging_retention 一旦小于一次采集 + 对账的总耗时，调度器会在运行中途
// 删掉它前面的暂存批次，缺失的部分随后被对账判为「消失」并在宽限期后退役。租约过期（进程已死、
// 任务将被重领并换新的 run_id）的遗留行仍按原条件清理。
func (r *schedulerRepo) PurgeStaging(ctx context.Context, olderThan time.Duration) (int, error) {
	tag, err := r.data.Pool.Exec(ctx,
		`DELETE FROM cmdb_sync_staging st WHERE NOT EXISTS (
		   SELECT 1 FROM cmdb_sync_run r WHERE r.id = st.run_id AND r.status = $1 AND r.start_time > now() - $2::interval)
		 AND NOT EXISTS (
		   SELECT 1 FROM cmdb_sync_task t WHERE t.run_id = st.run_id AND t.status = $3 AND t.lease_until > now())`,
		cmdbcontract.RunRunning, olderThan, cmdbcontract.TaskRunning)
	if err != nil {
		return 0, fmt.Errorf("purge staging: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// PurgePushes implements biz.PushPurger（推送快照的保留期清理，见 pushRepo.Purge）。
func (r *schedulerRepo) PurgePushes(ctx context.Context, olderThan time.Duration) (int, error) {
	return (&pushRepo{data: r.data}).Purge(ctx, olderThan)
}
