package data

import (
	"cmp"
	"context"
	"errors"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/jackc/pgx/v5"
)

var (
	_ biz.RunRepo    = (*runRepo)(nil)
	_ biz.RunLogRepo = (*runRepo)(nil)
)

// runHead 运行的列表列序（r = 运行，s = 栈）；runColumns 追加变更集与差异。租约、围栏令牌等引擎内部列不读出。
const (
	// 模板校验运行不属于栈：stack_id / account_id / revision_id 为 NULL，读出为空串。
	runHead = `r.id::text, COALESCE(r.stack_id::text, ''), COALESCE(s.name, ''), COALESCE(r.account_id::text, ''),
	COALESCE(r.revision_id::text, ''), COALESCE(r.plan_id::text, ''),
	r.kind, r.destroy, r.status, r.outcome, r.applied, r.error, r.result, COALESCE(r.changeset_digest::text, ''),
	r.base_serial, r.recovery_epoch, r.timeout_s, COALESCE(r.creator::text, ''), r.stop_requested,
	COALESCE(r.stop_user::text, ''), COALESCE(r.runner_id::text, ''), r.log_seq, r.event_seq, r.log_truncated,
	COALESCE(r.executor_image, ''), r.create_time, r.start_time, r.finish_time, r.settle_time, COALESCE(s.project_id::text, ''),
	r.revert, r.trigger, COALESCE(r.template_version_id::text, ''), COALESCE(r.ticket_id::text, ''), r.contract`
	runColumns = runHead + `, r.changeset, r.drift`
	// runFrom 左连接：模板校验运行不属于任何栈（stack_id 为空）。
	runFrom = `provision_run r LEFT JOIN provision_stack s ON s.id = r.stack_id`
)

// finishedStatuses 已结束的运行状态（落账循环的领取条件，与部分索引 idx_provision_run_unsettled 的谓词一致）。
const finishedStatuses = `('succeeded', 'failed', 'unknown', 'canceled')`

func scanRun(scan func(dest ...any) error, full bool) (*biz.Run, error) {
	var (
		r         biz.Run
		result    dbx.JSON[*pc.RunResult]
		changeset dbx.JSON[*pc.ChangeSet]
		drift     dbx.JSON[*pc.ChangeSet]
	)
	dest := []any{
		&r.ID, &r.StackID, &r.StackName, &r.AccountID, &r.RevisionID, &r.PlanID, &r.Kind, &r.Destroy, &r.Status, &r.Outcome,
		&r.Applied, &r.Error, &result, &r.ChangeSetDigest, &r.BaseSerial, &r.RecoveryEpoch, &r.TimeoutS, &r.Creator,
		&r.StopRequested, &r.StopUser, &r.RunnerID, &r.LogSeq, &r.EventSeq, &r.LogTruncated, &r.ExecutorImage, &r.CreateTime,
		&r.StartTime, &r.FinishTime, &r.SettleTime, &r.ProjectID, &r.Revert, &r.Trigger,
		&r.TemplateVersionID, &r.TicketID, &r.Contract,
	}
	if full {
		dest = append(dest, &changeset, &drift)
	}
	if err := scan(dest...); err != nil {
		return nil, err
	}
	r.Result, r.ChangeSet, r.Drift = result.V, changeset.V, drift.V
	if result.V != nil {
		// 整体失败原因的归类随结果摘要一起落库（节点给出）；列表页直接显示，不必解开变更集。
		r.ErrorCategory = result.V.ErrorCategory
	}
	return &r, nil
}

type runRepo struct {
	data *basedata.Data
}

// NewRunRepo new a runRepo.
func NewRunRepo(data *basedata.Data) *runRepo { return &runRepo{data: data} }

// List implements biz.RunRepo.
func (r *runRepo) List(ctx context.Context, f biz.RunFilter) ([]*biz.Run, int64, error) {
	// 运行列表只有属于栈的运行；模板校验运行（不属于栈）从模板版本上查看。
	cond := dbx.Where().And("r.stack_id IS NOT NULL")
	if f.StackID != "" {
		cond.And("r.stack_id = ?", f.StackID)
	}
	if f.Kind != "" {
		cond.And("r.kind = ?", f.Kind)
	}
	if f.Status != "" {
		cond.And("r.status = ?", f.Status)
	}
	scopeByStack(cond, "r.stack_id", f.Projects)
	items := make([]*biz.Run, 0, f.PageSize)
	total, err := dbx.Page(ctx, queryer(ctx, r.data), dbx.PageQuery{
		Name: "provision runs", Select: runHead, From: runFrom, CountFrom: "provision_run r", Where: cond,
		Sort: dbx.Sort{"": "r.create_time DESC, r.id DESC"}, Page: f.Page, Size: f.PageSize,
		Scan: func(rows pgx.Rows) error {
			item, err := scanRun(rows.Scan, false)
			if err != nil {
				return err
			}
			items = append(items, item)
			return nil
		},
	})
	return items, total, err
}

// Get implements biz.RunRepo.
func (r *runRepo) Get(ctx context.Context, id string) (*biz.Run, error) {
	item, err := scanRun(queryer(ctx, r.data).QueryRow(ctx, "SELECT "+runColumns+" FROM "+runFrom+" WHERE r.id = $1", id).Scan, true)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrNotFound, "get provision run")
	}
	return item, nil
}

// Insert implements biz.RunRepo。状态恒为 queued：core 不写别的初始状态，领取与推进归引擎。
// 模板校验运行没有栈、云账号与修订：三列写 NULL。Contract 没填（0）按契约 2 兜底——列上有
// CHECK (contract BETWEEN 2 AND 3)，漏填不该让建单失败；需要契约 3 的调用方都显式填写（pc.RunContract）。
func (r *runRepo) Insert(ctx context.Context, tx txrun.Tx, run *biz.Run) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO provision_run (id, stack_id, account_id, revision_id, plan_id, kind, destroy, status, base_serial,
		   recovery_epoch, timeout_s, creator, revert, trigger, template_version_id, ticket_id, contract)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, NULLIF($15, '')::uuid, NULLIF($16, '')::uuid, $17)`,
		run.ID, dbx.NilIfEmpty(run.StackID), dbx.NilIfEmpty(run.AccountID), dbx.NilIfEmpty(run.RevisionID),
		dbx.NilIfEmpty(run.PlanID), run.Kind, run.Destroy, pc.RunQueued,
		run.BaseSerial, run.RecoveryEpoch, run.TimeoutS, dbx.NilIfEmpty(run.Creator), run.Revert, cmp.Or(run.Trigger, pc.TriggerManual),
		run.TemplateVersionID, run.TicketID, cmp.Or(run.Contract, pc.ContractVersion2))
	if err != nil {
		return fmt.Errorf("insert provision run: %w", err)
	}
	return nil
}

// Cancel implements biz.RunRepo。与引擎的领取（同样是对 queued 的条件更新）互斥：两边只有一个生效。
func (r *runRepo) Cancel(ctx context.Context, tx txrun.Tx, id string) (bool, error) {
	n, err := tx.Exec(ctx,
		`UPDATE provision_run SET status = $2, finish_time = now() WHERE id = $1 AND status = $3`,
		id, pc.RunCanceled, pc.RunQueued)
	if err != nil {
		return false, fmt.Errorf("cancel provision run: %w", err)
	}
	return n == 1, nil
}

// CancelQueued implements biz.RunRepo.
func (r *runRepo) CancelQueued(ctx context.Context, tx txrun.Tx) (int64, error) {
	n, err := tx.Exec(ctx,
		`UPDATE provision_run SET status = $1, finish_time = now(), error = $3 WHERE status = $2`,
		pc.RunCanceled, pc.RunQueued, "recovery declared before the run started")
	if err != nil {
		return 0, fmt.Errorf("cancel queued provision runs: %w", err)
	}
	return n, nil
}

// RequestStop implements biz.RunRepo.
func (r *runRepo) RequestStop(ctx context.Context, tx txrun.Tx, id, user string) (bool, error) {
	n, err := tx.Exec(ctx,
		`UPDATE provision_run SET stop_requested = true, stop_user = COALESCE(stop_user, $2::uuid)
		  WHERE id = $1 AND status = $3`, id, dbx.NilIfEmpty(user), pc.RunRunning)
	if err != nil {
		return false, fmt.Errorf("request provision run stop: %w", err)
	}
	return n == 1, nil
}

// ClaimUnsettled implements biz.RunRepo。按结束时间取最早的一条；锁的是栈行（SKIP LOCKED）：栈正被别的事务操作
// （人工提交、另一个实例在落账）时这一条本轮跳过，下一轮再来。模板校验运行没有栈行可锁（FOR UPDATE OF s 对它
// 不锁任何行）：并发的落账由 MarkSettled 的条件更新收口，只有一个实例继续处理。
func (r *runRepo) ClaimUnsettled(ctx context.Context, tx txrun.Tx, exclude []string) (*biz.Run, error) {
	item, err := scanRun(tx.QueryRow(ctx,
		"SELECT "+runColumns+" FROM "+runFrom+
			` WHERE r.settle_time IS NULL AND r.status IN `+finishedStatuses+` AND r.id <> ALL($1::uuid[])
			  ORDER BY r.finish_time, r.id LIMIT 1 FOR UPDATE OF s SKIP LOCKED`, uuids(exclude)).Scan, true)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("claim unsettled provision run: %w", err)
	}
	return item, nil
}

// MarkSettled implements biz.RunRepo.
func (r *runRepo) MarkSettled(ctx context.Context, tx txrun.Tx, id string) (bool, error) {
	n, err := tx.Exec(ctx, `UPDATE provision_run SET settle_time = now() WHERE id = $1 AND settle_time IS NULL`, id)
	if err != nil {
		return false, fmt.Errorf("mark provision run settled: %w", err)
	}
	return n == 1, nil
}

// Logs implements biz.RunLogRepo.
func (r *runRepo) Logs(ctx context.Context, runID string, afterSeq int64, limit int) ([]biz.RunLog, error) {
	rows, err := queryer(ctx, r.data).Query(ctx,
		`SELECT seq, content FROM provision_run_log WHERE run_id = $1 AND seq > $2 ORDER BY seq LIMIT $3`, runID, afterSeq, limit)
	if err != nil {
		return nil, fmt.Errorf("list provision run logs: %w", err)
	}
	defer rows.Close()
	logs := make([]biz.RunLog, 0, limit)
	for rows.Next() {
		var l biz.RunLog
		if err := rows.Scan(&l.Seq, &l.Content); err != nil {
			return nil, fmt.Errorf("scan provision run log: %w", err)
		}
		logs = append(logs, l)
	}
	return logs, rows.Err()
}

// Events implements biz.RunLogRepo.
func (r *runRepo) Events(ctx context.Context, runID string, afterSeq int64, limit int) ([]biz.RunEvent, error) {
	rows, err := queryer(ctx, r.data).Query(ctx,
		`SELECT seq, address, action, phase, message, elapsed_millis, create_time
		   FROM provision_run_event WHERE run_id = $1 AND seq > $2 ORDER BY seq LIMIT $3`, runID, afterSeq, limit)
	if err != nil {
		return nil, fmt.Errorf("list provision run events: %w", err)
	}
	defer rows.Close()
	events := make([]biz.RunEvent, 0, limit)
	for rows.Next() {
		var e biz.RunEvent
		if err := rows.Scan(&e.Seq, &e.Address, &e.Action, &e.Phase, &e.Message, &e.ElapsedMillis, &e.CreateTime); err != nil {
			return nil, fmt.Errorf("scan provision run event: %w", err)
		}
		events = append(events, e)
	}
	return events, rows.Err()
}
