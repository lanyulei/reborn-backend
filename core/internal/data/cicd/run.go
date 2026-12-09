package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
)

var (
	_ biz.RunRepo         = (*runRepo)(nil)
	_ biz.PlatformJobRepo = (*platformJobRepo)(nil)
	_ biz.LogRepo         = (*logRepo)(nil)
)

// ---------------------------------------------------------------------------
// 运行与作业
// ---------------------------------------------------------------------------

type runRepo struct {
	data *basedata.Data
}

// NewRunRepo new a runRepo.
func NewRunRepo(data *basedata.Data) *runRepo { return &runRepo{data: data} }

var runColumns = `r.id::text, r.project_id::text, r.pipeline_id::text, r.pipeline_name, COALESCE(r.app_id::text, ''), r.number, r.trigger, r.trigger_ref,
	COALESCE(r.actor::text, ''), r.event, r.inputs, r.spec, r.status, r.failure_class, r.error, r.cancel_requested, COALESCE(r.cancel_user::text, ''), r.held,
	r.concurrency_group, COALESCE(r.release_id::text, ''), COALESCE(r.version_id::text, ''), COALESCE(r.upstream_run_id::text, ''), r.timeout_s, r.notify_attempts,
	(SELECT count(*) FROM cicd_run_job j WHERE j.run_id = r.id), (SELECT count(*) FROM cicd_run_job j WHERE j.run_id = r.id AND j.status >= ` + sqlJobSucceeded + `),
	r.create_time, r.start_time, r.finish_time`

var (
	sqlRunSucceeded = strconv.Itoa(int(cc.RunSucceeded))
	sqlJobSucceeded = strconv.Itoa(int(cc.JobSucceeded))
	sqlJobQueued    = strconv.Itoa(int(cc.JobQueued))
	sqlJobWaitingX  = strconv.Itoa(int(cc.JobWaitingExternal))
	sqlJobRunning   = strconv.Itoa(int(cc.JobRunning))
	sqlJobKindPlat  = strconv.Itoa(int(cc.JobKindPlatform))
)

func scanRun(scan func(dest ...any) error) (*biz.Run, error) {
	var r biz.Run
	var event, inputs, spec []byte
	if err := scan(&r.ID, &r.ProjectID, &r.PipelineID, &r.PipelineName, &r.AppID, &r.Number, &r.Trigger, &r.TriggerRef,
		&r.Actor, &event, &inputs, &spec, &r.Status, &r.FailureClass, &r.Error, &r.CancelRequested, &r.CancelUser, &r.Held,
		&r.ConcurrencyGroup, &r.ReleaseID, &r.VersionID, &r.UpstreamRunID, &r.TimeoutS, &r.NotifyAttempts, &r.JobTotal, &r.JobDone, &r.CreateTime, &r.StartTime, &r.FinishTime); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(event, &r.Event); err != nil {
		return nil, fmt.Errorf("decode cicd run event: %w", err)
	}
	if len(inputs) > 0 {
		_ = json.Unmarshal(inputs, &r.Inputs)
	}
	var s cc.Spec
	if err := json.Unmarshal(spec, &s); err != nil {
		return nil, fmt.Errorf("decode cicd run spec: %w", err)
	}
	r.Spec = &s
	return &r, nil
}

const jobColumns = `j.id::text, j.run_id::text, j.project_id::text, j.name, j.stage, j.position, j.kind, j.needs, j.run_on, j.spec, j.zone, j.labels, j.status,
	j.failure_class, j.error, j.attempt, COALESCE(j.runner_id::text, ''), j.external_ref, j.next_time, j.steps, j.outputs, j.reports,
	j.log_seq, j.log_bytes, j.log_truncated, j.log_archived, j.create_time, j.start_time, j.finish_time, j.debug_until`

func scanJob(scan func(dest ...any) error) (*biz.Job, error) {
	var j biz.Job
	var spec, steps, outputs, reports []byte
	if err := scan(&j.ID, &j.RunID, &j.ProjectID, &j.Name, &j.Stage, &j.Position, &j.Kind, &j.Needs, &j.RunOn, &spec, &j.Zone, &j.Labels, &j.Status,
		&j.FailureClass, &j.Error, &j.Attempt, &j.RunnerID, &j.ExternalRef, &j.NextTime, &steps, &outputs, &reports,
		&j.LogSeq, &j.LogBytes, &j.LogTruncated, &j.LogArchived, &j.CreateTime, &j.StartTime, &j.FinishTime, &j.DebugUntil); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(spec, &j.Spec); err != nil {
		return nil, fmt.Errorf("decode cicd job spec: %w", err)
	}
	_ = json.Unmarshal(steps, &j.Steps)
	j.Outputs = decodeMap(outputs)
	if len(reports) > 0 && string(reports) != "null" {
		var rep cc.Reports
		if err := json.Unmarshal(reports, &rep); err == nil {
			j.Reports = &rep
		}
	}
	return &j, nil
}

// CreateTx implements biz.RunRepo.
func (r *runRepo) CreateTx(ctx context.Context, tx biz.Tx, in *biz.NewRun) error {
	run := in.Run
	event, err := jsonObject(run.Event)
	if err != nil {
		return err
	}
	inputs, err := jsonObject(run.Inputs)
	if err != nil {
		return err
	}
	spec, err := json.Marshal(run.Spec)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO cicd_run (id, project_id, pipeline_id, pipeline_name, app_id, number, trigger, trigger_ref, actor, event, inputs, spec, status, held,
		   concurrency_group, release_id, timeout_s, upstream_run_id)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)`,
		run.ID, run.ProjectID, run.PipelineID, run.PipelineName, dbx.NilIfEmpty(run.AppID), run.Number, run.Trigger, run.TriggerRef, dbx.NilIfEmpty(run.Actor),
		event, inputs, spec, run.Status, run.Held, run.ConcurrencyGroup, dbx.NilIfEmpty(run.ReleaseID), run.TimeoutS, dbx.NilIfEmpty(run.UpstreamRunID)); err != nil {
		return fmt.Errorf("insert cicd run: %w", err)
	}
	for _, j := range in.Jobs {
		jspec, err := json.Marshal(j.Spec)
		if err != nil {
			return err
		}
		steps, err := jsonArray(j.Steps)
		if err != nil {
			return err
		}
		outputs, err := jsonObject(j.Outputs)
		if err != nil {
			return err
		}
		var finish any
		if cc.JobTerminal(j.Status) {
			finish = time.Now()
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO cicd_run_job (id, run_id, project_id, name, stage, position, kind, needs, run_on, spec, zone, labels, status, error, attempt, steps, outputs, finish_time)
			 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)`,
			j.ID, j.RunID, j.ProjectID, j.Name, j.Stage, j.Position, j.Kind, strs(j.Needs), j.RunOn, jspec, j.Zone, strs(j.Labels), j.Status, j.Error, j.Attempt, steps, outputs, finish); err != nil {
			return fmt.Errorf("insert cicd run job %s: %w", j.Name, err)
		}
	}
	return nil
}

func runCond(filter biz.RunFilter) *dbx.Cond {
	cond := dbx.Where().UUIDs("r.project_id", filter.ProjectIDs)
	if filter.ProjectID != "" {
		cond.And("r.project_id = ?", filter.ProjectID)
	}
	if filter.PipelineID != "" {
		cond.And("r.pipeline_id = ?", filter.PipelineID)
	}
	if filter.AppID != "" {
		cond.And("r.app_id = ?", filter.AppID)
	}
	if len(filter.Statuses) > 0 {
		cond.And("r.status = ANY(?::smallint[])", filter.Statuses)
	}
	if len(filter.Triggers) > 0 {
		cond.And("r.trigger = ANY(?::smallint[])", filter.Triggers)
	}
	if filter.Branch != "" {
		cond.And("(r.event->>'branch' = ? OR r.event->>'tag' = ?)", filter.Branch, filter.Branch)
	}
	if filter.Actor != "" {
		cond.And("r.actor = ?", filter.Actor)
	}
	if filter.StartTime != nil {
		cond.And("r.create_time >= ?", *filter.StartTime)
	}
	if filter.EndTime != nil {
		cond.And("r.create_time < ?", *filter.EndTime)
	}
	if filter.ReleaseID != "" {
		cond.And("r.release_id = ?", filter.ReleaseID)
	}
	return cond
}

// List implements biz.RunRepo.
func (r *runRepo) List(ctx context.Context, filter biz.RunFilter, page, pageSize int64) ([]*biz.Run, int64, error) {
	items := make([]*biz.Run, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "cicd runs", Select: runColumns, From: "cicd_run r", Where: runCond(filter), Sort: dbx.Sort{"": "r.create_time DESC, r.id DESC"},
		Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			run, err := scanRun(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, run)
			return nil
		},
	})
	return items, total, err
}

// Get implements biz.RunRepo.
func (r *runRepo) Get(ctx context.Context, id string) (*biz.Run, error) {
	run, err := scanRun(r.data.Pool.QueryRow(ctx, "SELECT "+runColumns+" FROM cicd_run r WHERE r.id = $1", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrRunNotFound, "get cicd run")
	}
	return run, nil
}

// GetTx implements biz.RunRepo.
func (r *runRepo) GetTx(ctx context.Context, tx biz.Tx, id string) (*biz.Run, error) {
	run, err := scanRun(tx.QueryRow(ctx, "SELECT "+runColumns+" FROM cicd_run r WHERE r.id = $1", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrRunNotFound, "get cicd run")
	}
	return run, nil
}

// Jobs implements biz.RunRepo.
func (r *runRepo) Jobs(ctx context.Context, runID string) ([]*biz.Job, error) {
	rows, err := r.data.Pool.Query(ctx, "SELECT "+jobColumns+" FROM cicd_run_job j WHERE j.run_id = $1 ORDER BY j.position", runID)
	if err != nil {
		return nil, fmt.Errorf("list cicd jobs: %w", err)
	}
	return collectJobs(rows)
}

// JobsTx implements biz.RunRepo.
// PgxTx：多行结果集。
func (r *runRepo) JobsTx(ctx context.Context, tx biz.Tx, runID string) ([]*biz.Job, error) {
	ptx, err := pgxTx(tx)
	if err != nil {
		return nil, err
	}
	rows, err := ptx.Query(ctx, "SELECT "+jobColumns+" FROM cicd_run_job j WHERE j.run_id = $1 ORDER BY j.position", runID)
	if err != nil {
		return nil, fmt.Errorf("list cicd jobs: %w", err)
	}
	return collectJobs(rows)
}

func collectJobs(rows pgx.Rows) ([]*biz.Job, error) {
	defer rows.Close()
	var items []*biz.Job
	for rows.Next() {
		j, err := scanJob(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan cicd job: %w", err)
		}
		items = append(items, j)
	}
	return items, rows.Err()
}

// Job implements biz.RunRepo.
func (r *runRepo) Job(ctx context.Context, runID, jobID string) (*biz.Job, error) {
	j, err := scanJob(r.data.Pool.QueryRow(ctx, "SELECT "+jobColumns+" FROM cicd_run_job j WHERE j.id = $1 AND j.run_id = $2", jobID, runID).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrJobNotFound, "get cicd job")
	}
	return j, nil
}

// CancelTx implements biz.RunRepo.
func (r *runRepo) CancelTx(ctx context.Context, tx biz.Tx, runID, actor string) (bool, error) {
	return cancelRunTx(ctx, tx, runID, actor, "运行已取消")
}

// sqlCancelIdleJobs 把没有节点在跑的作业置为已取消：排队中的 runner / 平台作业，以及没有被平台循环持有的平台作业——
// 等待外部且未被领取（WaitTx 把 attempt 归零，Claim 加一），或租约（next_time）已过期的执行中 / 等待外部作业。
// 正被平台循环处理的平台作业（租约未过期）不在这里动：处理期间不持有行锁，直接置终态会让它随后的进度（targets_applied 等）
// 写不回来；它在下一个检查点（逐目标前、转入等待时、下次领取时）得知取消并自己落账。
// 用 SKIP LOCKED 子查询：被引擎领取或平台循环正在开始的作业（它们锁着作业行、随后要锁运行行）跳过不等——
// 它们提交后会从 Report / handle 的取消检查得知；这样这里无论在运行锁之前还是之后执行都不会与它们形成等待环。
var sqlCancelIdleJobs = `UPDATE cicd_run_job SET status = ` + strconv.Itoa(int(cc.JobCancelled)) + `, error = $2, finish_time = now()
 WHERE id IN (SELECT id FROM cicd_run_job WHERE run_id = $1 AND (status = ` + sqlJobQueued + ` OR (kind = ` + sqlJobKindPlat + ` AND status IN (` + sqlJobRunning + `, ` + sqlJobWaitingX + `)
                AND (next_time <= now() OR (status = ` + sqlJobWaitingX + ` AND attempt = 0))))
              FOR UPDATE SKIP LOCKED)`

// cancelRunTx 登记取消一条运行并把没有节点在跑的作业直接置为已取消；返回运行是否仍在进行中（已结束为假）。
// 顺序：先清一遍空闲作业（只锁作业行，与引擎「作业 → 运行」同序），再锁运行行登记取消，然后再清一遍——
// 第一遍与拿到运行锁之间，正在提交的结算可能刚把等待中的作业解锁为排队（它在自己的快照里看不到未提交的取消标记），
// 第二遍在持有运行锁之后执行，此后不会再有解锁发生。执行中的 runner 作业留给节点在下一次上报得知。
// 调用方随后跑 cicdcontract.Settle。
func cancelRunTx(ctx context.Context, tx cc.Execer, runID, actor, reason string) (bool, error) {
	if _, err := tx.Exec(ctx, sqlCancelIdleJobs, runID, reason); err != nil {
		return false, fmt.Errorf("cancel cicd idle jobs: %w", err)
	}
	n, err := tx.Exec(ctx, "UPDATE cicd_run SET cancel_requested = true, cancel_user = COALESCE(cancel_user, $2) WHERE id = $1 AND status IN ("+cc.SQLActiveRunStatuses+")", runID, dbx.NilIfEmpty(actor))
	if err != nil {
		return false, fmt.Errorf("cancel cicd run: %w", err)
	}
	if n == 0 {
		return false, nil // 已结束：上面对作业的更新必然是空操作
	}
	if _, err := tx.Exec(ctx, sqlCancelIdleJobs, runID, reason); err != nil {
		return false, fmt.Errorf("cancel cicd idle jobs: %w", err)
	}
	return true, nil
}

// pgxExecer 把 pgx.Tx 适配成 cicdcontract.Execer（结算 SQL 在 pgx 事务里跑）。
type pgxExecer struct{ tx pgx.Tx }

func (e pgxExecer) Exec(ctx context.Context, sql string, args ...any) (int64, error) {
	tag, err := e.tx.Exec(ctx, sql, args...)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// cancelRunsTx 取消一批运行并结算（删流水线 / 应用时用；保证运行能到终态、释放并发配额）。
func cancelRunsTx(ctx context.Context, tx pgx.Tx, runIDs []string, actor, reason string) error {
	// 按 ID 排序：与其它一次结算多条运行的路径以同一顺序锁运行行。
	runIDs = slices.Sorted(slices.Values(runIDs))
	for _, id := range runIDs {
		changed, err := cancelRunTx(ctx, pgxExecer{tx}, id, actor, reason)
		if err != nil {
			return err
		}
		if !changed {
			continue
		}
		if _, err := cc.Settle(ctx, pgxExecer{tx}, id); err != nil {
			return err
		}
	}
	return nil
}

// CancelGroupTx implements biz.RunRepo.
// PgxTx：多行结果集（要对每条运行取消排队中的作业）。
func (r *runRepo) CancelGroupTx(ctx context.Context, tx biz.Tx, group, exceptRunID string) (int, error) {
	if group == "" {
		return 0, nil
	}
	ptx, err := pgxTx(tx)
	if err != nil {
		return 0, err
	}
	rows, err := ptx.Query(ctx,
		`SELECT id::text FROM cicd_run WHERE concurrency_group = $1 AND id <> $2 AND status IN (`+cc.SQLActiveRunStatuses+`) AND NOT cancel_requested ORDER BY id`, group, exceptRunID)
	if err != nil {
		return 0, fmt.Errorf("cancel cicd concurrency group: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return 0, fmt.Errorf("cancel cicd concurrency group: %w", err)
	}
	n := 0
	for _, id := range ids {
		changed, err := cancelRunTx(ctx, tx, id, "", "被同组新运行取代")
		if err != nil {
			return 0, err
		}
		if !changed {
			continue
		}
		n++
		if _, err := cc.Settle(ctx, tx, id); err != nil {
			return 0, err
		}
	}
	return len(ids), nil
}

// SetVersionTx implements biz.RunRepo.
func (r *runRepo) SetVersionTx(ctx context.Context, tx biz.Tx, runID, versionID string) error {
	if _, err := tx.Exec(ctx, "UPDATE cicd_run SET version_id = $2 WHERE id = $1", runID, versionID); err != nil {
		return fmt.Errorf("set cicd run version: %w", err)
	}
	return nil
}

// SetReleaseTx implements biz.RunRepo.
func (r *runRepo) SetReleaseTx(ctx context.Context, tx biz.Tx, runID, releaseID string) error {
	if _, err := tx.Exec(ctx, "UPDATE cicd_run SET release_id = $2 WHERE id = $1", runID, releaseID); err != nil {
		return fmt.Errorf("set cicd run release: %w", err)
	}
	return nil
}

// TriggeredSince implements biz.RunRepo（只在投递恢复时调用，按流水线 + 时间收窄）。
func (r *runRepo) TriggeredSince(ctx context.Context, pipelineID string, trigger int32, sha, ref string, since time.Time) (string, error) {
	var id string
	err := r.data.Pool.QueryRow(ctx,
		`SELECT id::text FROM cicd_run WHERE pipeline_id = $1 AND trigger = $2 AND create_time >= $5
		   AND COALESCE(event->>'sha', '') = $3 AND COALESCE(event->>'ref', '') = $4 ORDER BY create_time LIMIT 1`,
		pipelineID, trigger, sha, ref, since).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("find cicd run by event: %w", err)
	}
	return id, nil
}

// ActiveCount implements biz.RunRepo.
func (r *runRepo) ActiveCount(ctx context.Context, tx biz.Tx, projectID string) (int, error) {
	// 先锁项目行：并发建单 / 放行各自读到「配额 − 1」会一起越过并发上限，锁住后同一项目的判定串行。
	if _, err := tx.Exec(ctx, "SELECT 1 FROM cicd_project WHERE id = $1 FOR UPDATE", projectID); err != nil {
		return 0, fmt.Errorf("lock cicd project: %w", err)
	}
	var n int
	if err := tx.QueryRow(ctx, "SELECT count(*) FROM cicd_run WHERE project_id = $1 AND status IN ("+cc.SQLActiveRunStatuses+") AND NOT held AND trigger <> $2", projectID, cc.TriggerRelease).Scan(&n); err != nil {
		return 0, fmt.Errorf("count active cicd runs: %w", err)
	}
	return n, nil
}

// GroupActiveTx implements biz.RunRepo（走 idx_cicd_run_group）。
func (r *runRepo) GroupActiveTx(ctx context.Context, tx biz.Tx, group string) (bool, error) {
	var busy bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM cicd_run WHERE concurrency_group = $1 AND concurrency_group <> '' AND status IN ("+cc.SQLActiveRunStatuses+"))", group).Scan(&busy); err != nil {
		return false, fmt.Errorf("check cicd concurrency group: %w", err)
	}
	return busy, nil
}

// ReleaseHeldTx implements biz.RunRepo（与 ActiveCount 同一事务：计数时持有的项目行锁要一直保持到放行提交）。
// 排队型并发组（规格里 cancel_in_progress 为假）的暂缓运行多一个条件：同组没有已放行未结束的运行，也没有更早的暂缓运行
// ——每组每轮至多放行最早的一条，下一条等它结束后的下一轮。
func (r *runRepo) ReleaseHeldTx(ctx context.Context, tx biz.Tx, projectID string, n int) (int, error) {
	affected, err := tx.Exec(ctx,
		`UPDATE cicd_run SET held = false WHERE id IN (SELECT r.id FROM cicd_run r WHERE r.project_id = $1 AND r.held AND r.status IN (`+cc.SQLActiveRunStatuses+`)
		   AND (r.concurrency_group = '' OR COALESCE(r.spec->'concurrency'->>'cancel_in_progress', 'false') = 'true' OR NOT EXISTS (
		     SELECT 1 FROM cicd_run o WHERE o.concurrency_group = r.concurrency_group AND o.concurrency_group <> '' AND o.id <> r.id AND o.status IN (`+cc.SQLActiveRunStatuses+`)
		       AND (NOT o.held OR (o.create_time, o.id) < (r.create_time, r.id))))
		   ORDER BY r.create_time LIMIT $2 FOR UPDATE OF r SKIP LOCKED)`,
		projectID, n)
	if err != nil {
		return 0, fmt.Errorf("release held cicd runs: %w", err)
	}
	return int(affected), nil
}

// HeldProjects implements biz.RunRepo.
func (r *runRepo) HeldProjects(ctx context.Context) (map[string]int32, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT DISTINCT r.project_id::text, p.max_concurrent FROM cicd_run r JOIN cicd_project p ON p.id = r.project_id WHERE r.held AND r.status IN (`+cc.SQLActiveRunStatuses+`)`)
	if err != nil {
		return nil, fmt.Errorf("list held cicd projects: %w", err)
	}
	defer rows.Close()
	out := map[string]int32{}
	for rows.Next() {
		var id string
		var quota int32
		if err := rows.Scan(&id, &quota); err != nil {
			return nil, err
		}
		out[id] = quota
	}
	return out, rows.Err()
}

// ExpireTimeouts implements biz.RunRepo：超时的运行登记取消、取消空闲作业并结算（每条一个事务，登记与结算一起提交）。
// 时长从开始执行算起（排队 / 暂缓不计）；一直没开始的运行（没有节点可领）另给 24 小时宽限再按超时处理，免得永远占着
// 配额。平台作业正在等待外部结果（审批、变更单）的运行不按超时取消——外部对象仍然活着，取消只会留下「已部署却没有
// 发布记录」的半成品。
func (r *runRepo) ExpireTimeouts(ctx context.Context, limit int) (int, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT id::text FROM cicd_run r WHERE status IN (`+cc.SQLActiveRunStatuses+`) AND NOT cancel_requested
		   AND COALESCE(start_time, create_time + interval '24 hours') + make_interval(secs => timeout_s) < now()
		   AND NOT EXISTS (SELECT 1 FROM cicd_run_job j WHERE j.run_id = r.id AND j.kind = `+sqlJobKindPlat+` AND j.status = `+sqlJobWaitingX+`)
		 ORDER BY create_time LIMIT $1`, limit)
	if err != nil {
		return 0, fmt.Errorf("list timed out cicd runs: %w", err)
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return 0, err
		}
		ids = append(ids, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	n := 0
	for _, id := range ids {
		if err := dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
			changed, err := cancelRunTx(ctx, pgxExecer{tx}, id, "", "运行超时")
			if err != nil {
				return err
			}
			if !changed {
				return nil // 已被别的实例处理或刚结束
			}
			if _, err := tx.Exec(ctx, "UPDATE cicd_run SET error = CASE WHEN error = '' THEN '超过运行时长上限，已取消' ELSE error END WHERE id = $1", id); err != nil {
				return fmt.Errorf("expire cicd run: %w", err)
			}
			n++
			_, err = cc.Settle(ctx, pgxExecer{tx}, id)
			return err
		}); err != nil {
			return n, err
		}
	}
	return n, nil
}

// ClaimUnnotifiedTx implements biz.RunRepo。
func (r *runRepo) ClaimUnnotifiedTx(ctx context.Context, tx biz.Tx, exclude []string) (*biz.Run, error) {
	if exclude == nil {
		exclude = []string{}
	}
	// 谓词写成 status >= 4 与部分索引 idx_cicd_run_notify 一致（规划器推不出 NOT IN (1,2,3) ⇒ >= 4）。
	run, err := scanRun(tx.QueryRow(ctx,
		`WITH picked AS MATERIALIZED (
		   SELECT id FROM cicd_run WHERE notify_time IS NULL AND status >= `+sqlRunSucceeded+` AND id <> ALL($1::uuid[]) AND (notify_after IS NULL OR notify_after <= now())
		   ORDER BY finish_time FOR UPDATE SKIP LOCKED LIMIT 1
		 )
		 UPDATE cicd_run r SET notify_time = now() FROM picked WHERE r.id = picked.id RETURNING `+runColumns, exclude).Scan)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("claim finished cicd run: %w", err)
	}
	return run, nil
}

// RecordNotifyFailure implements biz.RunRepo：收尾失败记一次；达到上限即置为已处理（放弃，不再阻塞后面的运行）。
func (r *runRepo) RecordNotifyFailure(ctx context.Context, runID string, maxAttempts int, backoff time.Duration) (dropped bool, err error) {
	err = r.data.Pool.QueryRow(ctx,
		`UPDATE cicd_run SET notify_attempts = notify_attempts + 1, notify_after = now() + make_interval(secs => $3::float8),
		   notify_time = CASE WHEN notify_attempts + 1 >= $2 THEN now() ELSE notify_time END
		 WHERE id = $1 AND notify_time IS NULL RETURNING notify_time IS NOT NULL`, runID, maxAttempts, backoff.Seconds()).Scan(&dropped)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("record cicd notify failure: %w", err)
	}
	return dropped, nil
}

// ClaimByIDTx implements biz.RunRepo。
func (r *runRepo) ClaimByIDTx(ctx context.Context, tx biz.Tx, runID string) (*biz.Run, error) {
	run, err := scanRun(tx.QueryRow(ctx,
		`WITH picked AS MATERIALIZED (
		   SELECT id FROM cicd_run WHERE id = $1 AND notify_time IS NULL AND status NOT IN (`+cc.SQLActiveRunStatuses+`) FOR UPDATE
		 )
		 UPDATE cicd_run r SET notify_time = now() FROM picked WHERE r.id = picked.id RETURNING `+runColumns, runID).Scan)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("claim finished cicd run: %w", err)
	}
	return run, nil
}

// PurgeCandidates implements biz.RunRepo：逐项目取 finish_time 早于该项目保留期的已结束运行（合并请求触发的用 retention_days_mr）。
// 外层项目、内层按 (project_id, finish_time) 取最早的几条——有 idx_cicd_run_project_finished（迁移 0139）时每个项目只读到过期的行，
// 没有时退回 idx_cicd_run_finished 加过滤，结果相同。
// 仍有制品行的运行先跳过：制品对象只由引擎的清理循环按 cicd_artifact 行删除（到期后删对象 + 行），行没了这里才删运行，
// 否则运行级联删掉制品行会让对象存储里的 tgz 漏删（保留天数短于制品保留期时尤其如此）。
func (r *runRepo) PurgeCandidates(ctx context.Context, limit int, exclude []string) ([]biz.PurgeCandidate, error) {
	if exclude == nil {
		exclude = []string{}
	}
	rows, err := r.data.Pool.Query(ctx,
		`SELECT x.id::text, p.id::text,
		        COALESCE((SELECT array_agg(j.id::text) FROM cicd_run_job j WHERE j.run_id = x.id AND j.log_archived), '{}')
		 FROM cicd_project p CROSS JOIN LATERAL (
		   SELECT r.id FROM cicd_run r
		   WHERE r.project_id = p.id AND r.status >= `+sqlRunSucceeded+`
		     AND r.finish_time < now() - make_interval(days => LEAST(p.retention_days, p.retention_days_mr))
		     AND r.finish_time < now() - make_interval(days => CASE WHEN r.trigger = `+strconv.Itoa(int(cc.TriggerMergeRequest))+` THEN p.retention_days_mr ELSE p.retention_days END)
		     AND NOT EXISTS (SELECT 1 FROM cicd_artifact a WHERE a.run_id = r.id) AND r.id <> ALL($2::uuid[])
		   ORDER BY r.finish_time LIMIT $1
		 ) x LIMIT $1`, limit, exclude)
	if err != nil {
		return nil, fmt.Errorf("list cicd runs to purge: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (biz.PurgeCandidate, error) {
		var c biz.PurgeCandidate
		err := row.Scan(&c.RunID, &c.ProjectID, &c.ArchivedJobs)
		return c, err
	})
	if err != nil {
		return nil, fmt.Errorf("list cicd runs to purge: %w", err)
	}
	return out, nil
}

// PurgeRuns implements biz.RunRepo：删除选出的运行（作业级联；日志先删热表）。已结束与「没有制品行」在这里重判一次。
func (r *runRepo) PurgeRuns(ctx context.Context, runIDs []string) (int, error) {
	tag, err := r.data.Pool.Exec(ctx,
		`WITH old AS (
		   SELECT r.id FROM cicd_run r WHERE r.id = ANY($1::uuid[]) AND r.status >= `+sqlRunSucceeded+`
		     AND NOT EXISTS (SELECT 1 FROM cicd_artifact a WHERE a.run_id = r.id)
		 ), logs AS (DELETE FROM cicd_step_log WHERE job_id IN (SELECT id FROM cicd_run_job WHERE run_id IN (SELECT id FROM old))),
		 debug AS (DELETE FROM cicd_debug_session WHERE run_id IN (SELECT id FROM old))
		 DELETE FROM cicd_run WHERE id IN (SELECT id FROM old)`, runIDs)
	if err != nil {
		return 0, fmt.Errorf("purge cicd runs: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// ByRelease implements biz.RunRepo.
func (r *runRepo) ByRelease(ctx context.Context, releaseID string) (*biz.Run, error) {
	run, err := scanRun(r.data.Pool.QueryRow(ctx, "SELECT "+runColumns+" FROM cicd_run r WHERE r.release_id = $1 ORDER BY r.create_time DESC LIMIT 1", releaseID).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrRunNotFound, "get cicd release run")
	}
	return run, nil
}

// ---------------------------------------------------------------------------
// 平台作业队列
// ---------------------------------------------------------------------------

type platformJobRepo struct {
	data *basedata.Data
}

// NewPlatformJobRepo new a platformJobRepo.
func NewPlatformJobRepo(data *basedata.Data) *platformJobRepo { return &platformJobRepo{data: data} }

// Claim implements biz.PlatformJobRepo：领取到期的平台作业（排队 / 等待外部 / 租约过期的执行中），以 next_time 作租约。
func (r *platformJobRepo) Claim(ctx context.Context, limit int, lease time.Duration) ([]*biz.Job, error) {
	rows, err := r.data.Pool.Query(ctx,
		`UPDATE cicd_run_job j SET attempt = j.attempt + 1, next_time = now() + make_interval(secs => $2::float8)
		 WHERE j.id IN (
		   SELECT p.id FROM cicd_run_job p JOIN cicd_run r ON r.id = p.run_id
		   WHERE p.kind = `+sqlJobKindPlat+` AND p.status IN (`+sqlJobQueued+`, `+sqlJobRunning+`, `+sqlJobWaitingX+`) AND p.next_time <= now() AND NOT r.held
		   ORDER BY p.next_time, p.id LIMIT $1 FOR UPDATE OF p SKIP LOCKED)
		 RETURNING `+jobColumns, limit, lease.Seconds())
	if err != nil {
		return nil, fmt.Errorf("claim cicd platform jobs: %w", err)
	}
	return collectJobs(rows)
}

// Renew implements biz.PlatformJobRepo：续租（仍由本实例持有、未结束时才命中）。
func (r *platformJobRepo) Renew(ctx context.Context, jobID string, attempt int32, lease time.Duration) (bool, error) {
	tag, err := r.data.Pool.Exec(ctx,
		`UPDATE cicd_run_job SET next_time = now() + make_interval(secs => $3::float8) WHERE id = $1 AND attempt = $2 AND status < `+sqlJobSucceeded+` AND next_time > now()`,
		jobID, attempt, lease.Seconds())
	if err != nil {
		return false, fmt.Errorf("renew cicd platform job: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// StartTx implements biz.PlatformJobRepo.
func (r *platformJobRepo) StartTx(ctx context.Context, tx biz.Tx, jobID string) (bool, error) {
	n, err := tx.Exec(ctx, "UPDATE cicd_run_job SET status = $2, start_time = COALESCE(start_time, now()) WHERE id = $1 AND status = $3", jobID, cc.JobRunning, cc.JobQueued)
	if err != nil {
		return false, fmt.Errorf("start cicd platform job: %w", err)
	}
	return n == 1, nil
}

// WaitTx implements biz.PlatformJobRepo.
func (r *platformJobRepo) WaitTx(ctx context.Context, tx biz.Tx, jobID, externalRef string, outputs map[string]string, backoff time.Duration) error {
	var out any
	if outputs != nil {
		raw, err := jsonObject(outputs)
		if err != nil {
			return err
		}
		out = raw
	}
	// 批间等待（batch:<n>）不是轮询：next_time 停在远未来哨兵，Claim（next_time <= now()）永远领不到，只能由 ResumeTx 唤醒。
	next := "now() + make_interval(secs => $5::float8)"
	if strings.HasPrefix(externalRef, cc.BatchExternalRefPrefix) {
		next = "'" + sqlParkedNextTime + "'::timestamptz + make_interval(secs => 0 * $5::float8)"
	}
	if _, err := tx.Exec(ctx,
		`UPDATE cicd_run_job SET status = $2, external_ref = $3, outputs = COALESCE($4::jsonb, outputs), attempt = 0, next_time = `+next+`
		 WHERE id = $1 AND status < `+sqlJobSucceeded, jobID, cc.JobWaitingExternal, externalRef, out, backoff.Seconds()); err != nil {
		return fmt.Errorf("wait cicd platform job: %w", err)
	}
	// 处理期间运行被取消（取消时本作业正被持有，没有被直接置终态）：立刻到期，下一轮领取时由 handle 的取消检查落账，
	// 否则要等到退避结束，批间停放的作业更是永远不会再被领取。锁运行行（顺序「作业 → 运行」，与结算一致）：
	// 取消要么已提交、这里读得到；要么排在本事务之后，它拿到运行锁后的第二遍清理会看到本作业已是空闲等待。
	if _, err := tx.Exec(ctx,
		`UPDATE cicd_run_job SET next_time = now() WHERE id = $1 AND status = `+sqlJobWaitingX+`
		   AND (SELECT r.cancel_requested FROM cicd_run r WHERE r.id = cicd_run_job.run_id FOR UPDATE)`, jobID); err != nil {
		return fmt.Errorf("wake cancelled cicd platform job: %w", err)
	}
	return nil
}

// FinishTx implements biz.PlatformJobRepo.
func (r *platformJobRepo) FinishTx(ctx context.Context, tx biz.Tx, jobID string, status int32, failureClass, errMsg string, outputs map[string]string) error {
	var out any
	if outputs != nil {
		raw, err := jsonObject(outputs)
		if err != nil {
			return err
		}
		out = raw
	}
	if _, err := tx.Exec(ctx,
		`UPDATE cicd_run_job SET status = $2, failure_class = $3, error = $4, outputs = COALESCE($5::jsonb, outputs), finish_time = now(), start_time = COALESCE(start_time, now())
		 WHERE id = $1 AND status < `+sqlJobSucceeded, jobID, status, failureClass, errMsg, out); err != nil {
		return fmt.Errorf("finish cicd platform job: %w", err)
	}
	return nil
}

// Retry implements biz.PlatformJobRepo.
func (r *platformJobRepo) Retry(ctx context.Context, jobID string, backoff time.Duration, reason string) error {
	if len([]rune(reason)) > 1024 {
		reason = string([]rune(reason)[:1024])
	}
	if _, err := r.data.Pool.Exec(ctx, "UPDATE cicd_run_job SET error = $2, next_time = now() + make_interval(secs => $3::float8) WHERE id = $1 AND status < "+sqlJobSucceeded, jobID, reason, backoff.Seconds()); err != nil {
		return fmt.Errorf("retry cicd platform job: %w", err)
	}
	return nil
}

// Release implements biz.PlatformJobRepo.
func (r *platformJobRepo) Release(ctx context.Context, jobID string) error {
	if _, err := r.data.Pool.Exec(ctx, "UPDATE cicd_run_job SET attempt = GREATEST(attempt - 1, 0), next_time = now() WHERE id = $1 AND status < "+sqlJobSucceeded, jobID); err != nil {
		return fmt.Errorf("release cicd platform job: %w", err)
	}
	return nil
}

// RunStartedTx implements biz.PlatformJobRepo.
func (r *platformJobRepo) RunStartedTx(ctx context.Context, tx biz.Tx, runID string) error {
	if _, err := tx.Exec(ctx, cc.SQLRunStarted, runID); err != nil {
		return fmt.Errorf("start cicd run: %w", err)
	}
	return nil
}

// sqlParkedNextTime 批间等待停放的 next_time 哨兵（远未来，Claim 永远领不到）。
const sqlParkedNextTime = "9999-01-01 00:00:00+00"

// ResumeTx implements biz.PlatformJobRepo：批间等待（external_ref 恰为 batchRef）且仍停放（未被领取执行）的作业立刻到期，
// 由平台循环领取继续下一批；引用不符或作业已被领取（next_time 是 5 分钟租约）返回假，重放的放行不会二次唤醒。
func (r *platformJobRepo) ResumeTx(ctx context.Context, tx biz.Tx, jobID, batchRef string) (bool, error) {
	n, err := tx.Exec(ctx,
		"UPDATE cicd_run_job SET next_time = now() WHERE id = $1 AND kind = "+sqlJobKindPlat+" AND status = "+sqlJobWaitingX+" AND external_ref = $2 AND next_time > now() + interval '1 hour'",
		jobID, batchRef)
	if err != nil {
		return false, fmt.Errorf("resume cicd platform job: %w", err)
	}
	return n == 1, nil
}

// ---------------------------------------------------------------------------
// 步骤日志
// ---------------------------------------------------------------------------

type logRepo struct {
	data *basedata.Data
}

// NewLogRepo new a logRepo.
func NewLogRepo(data *basedata.Data) *logRepo { return &logRepo{data: data} }

// logBatch 每批取的块数。
const logBatch = 16

// Read implements biz.LogRepo.
func (r *logRepo) Read(ctx context.Context, jobID string, afterSeq int64, maxBytes int) ([]biz.LogChunk, error) {
	var out []biz.LogChunk
	total := 0
	cursor := afterSeq
	for total < maxBytes {
		rows, err := r.data.Pool.Query(ctx, "SELECT seq, step, content FROM cicd_step_log WHERE job_id = $1 AND seq > $2 ORDER BY seq LIMIT $3", jobID, cursor, logBatch)
		if err != nil {
			return nil, fmt.Errorf("read cicd log: %w", err)
		}
		n := 0
		full := false
		for rows.Next() {
			var c biz.LogChunk
			if err := rows.Scan(&c.Seq, &c.Step, &c.Content); err != nil {
				rows.Close()
				return nil, fmt.Errorf("scan cicd log: %w", err)
			}
			n++
			if full {
				continue // 预算已满：剩下的行留给下一次（游标不越过已返回的块）
			}
			cursor = c.Seq
			total += len(c.Content)
			out = append(out, c)
			if total >= maxBytes {
				full = true
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
		if n < logBatch || full {
			break
		}
	}
	return out, nil
}

// ArchiveCandidates implements biz.LogRepo.
func (r *logRepo) ArchiveCandidates(ctx context.Context, age time.Duration, limit int) ([]*biz.Job, error) {
	rows, err := r.data.Pool.Query(ctx,
		"SELECT "+jobColumns+" FROM cicd_run_job j WHERE j.status >= "+sqlJobSucceeded+" AND NOT j.log_archived AND j.log_seq > 0 AND j.finish_time < now() - make_interval(secs => $1::float8) ORDER BY j.finish_time LIMIT $2",
		age.Seconds(), limit)
	if err != nil {
		return nil, fmt.Errorf("list cicd archive candidates: %w", err)
	}
	return collectJobs(rows)
}

// ArchiveLocked implements biz.LogRepo.
func (r *logRepo) ArchiveLocked(ctx context.Context, jobID string, write func(ctx context.Context) error) (bool, error) {
	done := false
	err := dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		var id string
		err := tx.QueryRow(ctx, "SELECT id FROM cicd_run_job WHERE id = $1 AND NOT log_archived FOR UPDATE SKIP LOCKED", jobID).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("lock cicd job for archive: %w", err)
		}
		if err := write(ctx); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "UPDATE cicd_run_job SET log_archived = true WHERE id = $1", jobID); err != nil {
			return fmt.Errorf("mark cicd log archived: %w", err)
		}
		if _, err := tx.Exec(ctx, "DELETE FROM cicd_step_log WHERE job_id = $1", jobID); err != nil {
			return fmt.Errorf("delete cicd archived log: %w", err)
		}
		done = true
		return nil
	})
	return done, err
}
