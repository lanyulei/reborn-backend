package data

import (
	"context"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/workq"

	"github.com/jackc/pgx/v5"
)

// SyncQueue 拉取任务表的租约队列 SQL（kit/dbx.LeaseQueue；列名都是缺省的）。导出供积压指标登记。
var SyncQueue = dbx.NewLeaseQueue(dbx.LeaseQueue{Table: "cost_sync_task", Pending: biz.TaskPending})

// syncRepo implements biz.SyncRepo（表 cost_sync_task，调度时读写 cost_account）。
type syncRepo struct {
	data *basedata.Data
}

// NewSyncRepo new a syncRepo.
func NewSyncRepo(data *basedata.Data) *syncRepo { return &syncRepo{data: data} }

// dueAccount 一个到期待调度的账号。
type dueAccount struct {
	id          string
	syncFrom    time.Time
	closedMonth *time.Time
}

// ScheduleDue implements biz.SyncRepo：一个事务里锁住一批到期账号（SKIP LOCKED，别的实例拿别的），逐个登记
// 例行任务、必要时加上月结重拉与补缺，并推后下次调度时间。
func (r *syncRepo) ScheduleDue(ctx context.Context, p biz.SchedulePolicy) (int, error) {
	n := 0
	err := dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		var today time.Time
		if err := tx.QueryRow(ctx, `SELECT (now() AT TIME ZONE $1)::date`, p.Timezone).Scan(&today); err != nil {
			return fmt.Errorf("read billing day: %w", err)
		}
		rows, err := tx.Query(ctx,
			`SELECT id::text, sync_from, closed_month FROM cost_account
			 WHERE delete_time IS NULL AND enabled AND provider <> 'file' AND credential IS NOT NULL AND next_sync_time <= now()
			 ORDER BY next_sync_time LIMIT $1 FOR UPDATE SKIP LOCKED`, p.Batch)
		if err != nil {
			return fmt.Errorf("select due cost accounts: %w", err)
		}
		due, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (dueAccount, error) {
			var a dueAccount
			return a, row.Scan(&a.id, &a.syncFrom, &a.closedMonth)
		})
		if err != nil {
			return fmt.Errorf("scan due cost account: %w", err)
		}
		yesterday := today.AddDate(0, 0, -1)
		prevMonth := biz.MonthStart(today).AddDate(0, -1, 0)
		for _, a := range due {
			from := yesterday.AddDate(0, 0, -(p.Lookback - 1))
			if from.Before(a.syncFrom) {
				from = a.syncFrom
			}
			if _, err := enqueueTasks(ctx, tx, a.id, from, yesterday, biz.ReasonRoutine); err != nil {
				return err
			}
			closed := a.closedMonth
			if today.Day() > p.CloseDay && (closed == nil || closed.Before(prevMonth)) {
				from, to := prevMonth, prevMonth.AddDate(0, 1, -1)
				if from.Before(a.syncFrom) {
					from = a.syncFrom
				}
				if _, err := enqueueTasks(ctx, tx, a.id, from, to, biz.ReasonClose); err != nil {
					return err
				}
				closed = &prevMonth
			}
			// 补缺：例行范围之前、近 GapWindow 天里该有而没有入库的日子（那天的任务重试耗尽了，或服务停了几天）。
			// 最近失败过的日子隔 GapRetry 再试，一轮至多补 GapBatch 天、新的优先。
			if p.GapWindow > 0 && p.GapBatch > 0 {
				gapFrom, gapTo := today.AddDate(0, 0, -p.GapWindow), yesterday.AddDate(0, 0, -p.Lookback)
				if gapFrom.Before(a.syncFrom) {
					gapFrom = a.syncFrom
				}
				gaps, err := gapDays(ctx, tx, a.id, gapFrom, gapTo, p.GapRetry, p.GapBatch)
				if err != nil {
					return err
				}
				if _, err := enqueueDays(ctx, tx, a.id, gaps, biz.ReasonGap); err != nil {
					return err
				}
			}
			if _, err := tx.Exec(ctx,
				`UPDATE cost_account SET next_sync_time = now() + make_interval(secs => $2::float8), closed_month = $3 WHERE id = $1`,
				a.id, p.Interval.Seconds(), closed); err != nil {
				return fmt.Errorf("advance cost account schedule: %w", err)
			}
		}
		n = len(due)
		return nil
	})
	return n, err
}

// gapDays 账号在 [from, to] 内的缺口日（新的在前，至多 limit 天）：没有入库记录、月份没有锁定、没有待处理的任务、
// 最近 retry 之内也没有失败过。
func gapDays(ctx context.Context, tx pgx.Tx, accountID string, from, to time.Time, retry time.Duration, limit int) ([]time.Time, error) {
	if to.Before(from) {
		return nil, nil
	}
	rows, err := tx.Query(ctx,
		`SELECT g.day::date FROM generate_series($2::date::timestamp, $3::date::timestamp, interval '1 day') AS g(day)
		 WHERE NOT EXISTS (SELECT 1 FROM cost_day_state s WHERE s.account_id = $1 AND s.billing_day = g.day::date)
		   AND NOT EXISTS (SELECT 1 FROM cost_period_lock k WHERE k.billing_month = date_trunc('month', g.day)::date)
		   AND NOT EXISTS (SELECT 1 FROM cost_sync_task t WHERE t.account_id = $1 AND t.billing_day = g.day::date
		                     AND (t.status = 1 OR (t.status = 3 AND t.done_time > now() - make_interval(secs => $4::float8))))
		 ORDER BY 1 DESC LIMIT $5`, accountID, from, to, retry.Seconds(), limit)
	if err != nil {
		return nil, fmt.Errorf("list cost gap days: %w", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[time.Time])
	if err != nil {
		return nil, fmt.Errorf("scan cost gap day: %w", err)
	}
	return out, nil
}

// Enqueue implements biz.SyncRepo.
func (r *syncRepo) Enqueue(ctx context.Context, accountID string, from, to time.Time, reason int32) (int64, error) {
	return enqueueTasks(ctx, r.data.Pool, accountID, from, to, reason)
}

// Yesterday implements biz.SyncRepo.
func (r *syncRepo) Yesterday(ctx context.Context, tz string) (time.Time, error) {
	var day time.Time
	if err := r.data.Pool.QueryRow(ctx, yesterdaySQL, tz).Scan(&day); err != nil {
		return time.Time{}, fmt.Errorf("read billing day: %w", err)
	}
	return day, nil
}

func scanClaimedTask(row pgx.CollectableRow) (*biz.Task, error) {
	var (
		t              biz.Task
		reason, status int16
	)
	err := row.Scan(&t.ID, &t.AccountID, &t.BillingDay, &reason, &status, &t.Attempts)
	t.Reason, t.Status = int32(reason), int32(status)
	return &t, err
}

// Claim implements biz.SyncRepo：单条语句领取并把下次可领取时间推后一个租约（SKIP LOCKED）。
func (r *syncRepo) Claim(ctx context.Context, limit int, lease time.Duration) ([]*biz.Task, error) {
	rows, err := SyncQueue.Claim(ctx, r.data.Pool, limit, lease,
		"t.id::text, t.account_id::text, t.billing_day, t.reason, t.status, t.attempts", "")
	if err != nil {
		return nil, fmt.Errorf("claim cost sync tasks: %w", err)
	}
	out, err := pgx.CollectRows(rows, scanClaimedTask)
	if err != nil {
		return nil, fmt.Errorf("scan cost sync task: %w", err)
	}
	return out, nil
}

// Retry implements biz.SyncRepo（围栏：仍是待处理且尝试次数等于领取时的值）。
func (r *syncRepo) Retry(ctx context.Context, t *biz.Task, backoff time.Duration, message string) error {
	return SyncQueue.Retry(ctx, r.data.Pool, t.ID, t.Attempts, backoff, message)
}

// Finish implements biz.SyncRepo：任务置为终态（围栏同 Retry），并同事务刷新账号的最近拉取状态。
func (r *syncRepo) Finish(ctx context.Context, t *biz.Task, status int32, message string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		ok, err := SyncQueue.Finish(ctx, tx, t.ID, t.Attempts, status, message)
		if err != nil {
			return fmt.Errorf("finish cost sync task: %w", err)
		}
		if !ok {
			return workq.ErrFenceLost
		}
		accountStatus := biz.SyncFailed
		if status == biz.TaskDone {
			accountStatus = biz.SyncOK
			if _, err := tx.Exec(ctx, `UPDATE cost_sync_task SET line_count = $2, billed_cost = $3`+microToNumeric+` WHERE id = $1`,
				t.ID, t.LineCount, int64(t.BilledCost)); err != nil {
				return fmt.Errorf("record cost sync result: %w", err)
			}
		}
		// 停用的账号不改状态：它的任务是被动放弃的，不是拉取出了问题。
		if _, err := tx.Exec(ctx,
			`UPDATE cost_account SET last_status = $2, last_error = $3, last_sync_time = now()
			 WHERE id = $1 AND delete_time IS NULL AND enabled`, t.AccountID, accountStatus, message); err != nil {
			return fmt.Errorf("record cost account sync status: %w", err)
		}
		return nil
	})
}

const taskColumns = `t.id::text, t.account_id::text, COALESCE(a.name, ''), t.billing_day, t.reason, t.status, t.attempts, t.last_error,
	t.line_count, (t.billed_cost * 1000000)::bigint, t.create_time, t.done_time`

var taskSort = dbx.Sort{"": "t.create_time DESC, t.id DESC"}

// ListTasks implements biz.SyncRepo.
func (r *syncRepo) ListTasks(ctx context.Context, filter biz.TaskFilter, page, pageSize int64) ([]*biz.Task, int64, error) {
	c := dbx.Where()
	if filter.AccountID != nil {
		c.And("t.account_id = ?", *filter.AccountID)
	}
	if filter.Status != nil {
		c.And("t.status = ?", *filter.Status)
	}
	items := make([]*biz.Task, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "cost sync tasks", Select: taskColumns, From: "cost_sync_task t LEFT JOIN cost_account a ON a.id = t.account_id",
		CountFrom: "cost_sync_task t", Where: c, Sort: taskSort, Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			var (
				t              biz.Task
				reason, status int16
				billed         int64
			)
			if err := rows.Scan(&t.ID, &t.AccountID, &t.AccountName, &t.BillingDay, &reason, &status, &t.Attempts, &t.LastError,
				&t.LineCount, &billed, &t.CreateTime, &t.DoneTime); err != nil {
				return err
			}
			t.Reason, t.Status, t.BilledCost = int32(reason), int32(status), biz.Amount(billed)
			items = append(items, &t)
			return nil
		},
	})
	if err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

// Purge implements biz.SyncRepo.
func (r *syncRepo) Purge(ctx context.Context, keep time.Duration, limit int) (int, error) {
	tag, err := r.data.Pool.Exec(ctx,
		`DELETE FROM cost_sync_task WHERE id IN (
		   SELECT id FROM cost_sync_task WHERE status <> 1 AND done_time < now() - make_interval(secs => $1::float8) LIMIT $2)`,
		keep.Seconds(), limit)
	if err != nil {
		return 0, fmt.Errorf("purge cost sync tasks: %w", err)
	}
	return int(tag.RowsAffected()), nil
}
