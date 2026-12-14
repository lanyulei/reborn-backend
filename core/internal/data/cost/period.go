package data

import (
	"context"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
)

// periodRepo implements biz.PeriodRepo（表 cost_period_lock / cost_period_alloc，缺口统计读 cost_day_state）。
type periodRepo struct {
	data *basedata.Data
}

// NewPeriodRepo new a periodRepo.
func NewPeriodRepo(data *basedata.Data) *periodRepo { return &periodRepo{data: data} }

// missingDaysFrom 「该有而没有入库」的计费日：启用的、按接口拉取的账号（别名 a）在给定范围内逐日展开（g.day），
// 去掉已有入库记录的。调用方给出展开范围的起止表达式。
const missingDaysFrom = `cost_account a
	CROSS JOIN LATERAL generate_series(%s, %s, interval '1 day') AS g(day)
	WHERE a.delete_time IS NULL AND a.enabled AND a.provider <> 'file' AND a.credential IS NOT NULL
	  AND NOT EXISTS (SELECT 1 FROM cost_day_state s WHERE s.account_id = a.id AND s.billing_day = g.day::date)`

// shareAllocState 给规则集状态行加共享锁并读出版本：挡住规则写入与账期的锁定 / 解锁，直到本事务提交。
// 入库、汇总重建、删除账号都先过这一步，再核对月份有没有锁定。
func shareAllocState(ctx context.Context, tx pgx.Tx) (int64, error) {
	var version int64
	if err := tx.QueryRow(ctx, "SELECT version FROM cost_alloc_state WHERE id = 1 FOR SHARE").Scan(&version); err != nil {
		return 0, fmt.Errorf("read cost allocation version: %w", err)
	}
	return version, nil
}

// lockedMonthsOf 这些计费日涉及的月份里已锁定的那些（升序）。
func lockedMonthsOf(ctx context.Context, db dbx.Querier, days []time.Time) ([]time.Time, error) {
	rows, err := db.Query(ctx,
		`SELECT k.billing_month FROM cost_period_lock k
		 WHERE k.billing_month IN (SELECT date_trunc('month', d::timestamp)::date FROM unnest($1::date[]) AS d)
		 ORDER BY 1`, days)
	if err != nil {
		return nil, fmt.Errorf("list locked cost periods: %w", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[time.Time])
	if err != nil {
		return nil, fmt.Errorf("scan locked cost period: %w", err)
	}
	return out, nil
}

// LockedMonths implements biz.PeriodRepo.
func (r *periodRepo) LockedMonths(ctx context.Context, from, to time.Time) ([]time.Time, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT billing_month FROM cost_period_lock
		 WHERE billing_month >= date_trunc('month', $1::date::timestamp)::date AND billing_month <= $2::date ORDER BY 1`, from, to)
	if err != nil {
		return nil, fmt.Errorf("list locked cost periods: %w", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[time.Time])
	if err != nil {
		return nil, fmt.Errorf("scan locked cost period: %w", err)
	}
	return out, nil
}

// MissingDays implements biz.PeriodRepo.
func (r *periodRepo) MissingDays(ctx context.Context, tz string, graceDays int, from, to time.Time) (int64, error) {
	var n int64
	err := r.data.Pool.QueryRow(ctx,
		"SELECT count(*) FROM "+fmt.Sprintf(missingDaysFrom,
			"GREATEST(a.sync_from, $3::date)::timestamp",
			"LEAST($4::date, (now() AT TIME ZONE $1)::date - $2::int)::timestamp"),
		tz, graceDays, from, to).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("count missing cost days: %w", err)
	}
	return n, nil
}

// List implements biz.PeriodRepo：几条按月分组的查询，在内存里拼成每月一行。
func (r *periodRepo) List(ctx context.Context, tz string, graceDays, months int) ([]*biz.Period, int32, error) {
	var (
		today    time.Time
		earliest *time.Time
		locked   int32
	)
	err := r.data.Pool.QueryRow(ctx,
		`SELECT (now() AT TIME ZONE $1)::date,
		        LEAST((SELECT min(billing_day) FROM cost_daily),
		              (SELECT min(sync_from) FROM cost_account WHERE delete_time IS NULL AND provider <> 'file')),
		        (SELECT count(*)::int FROM cost_period_lock)`, tz).Scan(&today, &earliest, &locked)
	if err != nil {
		return nil, 0, fmt.Errorf("read cost period range: %w", err)
	}
	current := biz.MonthStart(today)
	if earliest == nil {
		return nil, locked, nil
	}
	from := current.AddDate(0, -months, 0)
	if first := biz.MonthStart(*earliest); first.After(from) {
		from = first
	}
	last := current.AddDate(0, 0, -1) // 上个月的最后一天
	byMonth := map[time.Time]*biz.Period{}
	var out []*biz.Period
	for m := current.AddDate(0, -1, 0); !m.Before(from); m = m.AddDate(0, -1, 0) {
		p := &biz.Period{Month: m}
		byMonth[m] = p
		out = append(out, p)
	}
	if len(out) == 0 {
		return nil, locked, nil
	}

	// each 跑一条「月份, ...」的查询，把每一行交给 apply（月份不在列表里的行丢掉）。
	each := func(what, sql string, args []any, dest func() []any, apply func(p *biz.Period)) error {
		rows, err := r.data.Pool.Query(ctx, sql, args...)
		if err != nil {
			return fmt.Errorf("list cost period %s: %w", what, err)
		}
		defer rows.Close()
		for rows.Next() {
			var month time.Time
			if err := rows.Scan(append([]any{&month}, dest()...)...); err != nil {
				return fmt.Errorf("scan cost period %s: %w", what, err)
			}
			if p := byMonth[month]; p != nil {
				apply(p)
			}
		}
		return rows.Err()
	}

	var (
		note     string
		lockTime time.Time
		n        int32
		currency string
		billed   int64
		unalloc  int64
	)
	if err := each("locks", `SELECT billing_month, note, lock_time FROM cost_period_lock WHERE billing_month >= $1::date`,
		[]any{from}, func() []any { return []any{&note, &lockTime} },
		func(p *biz.Period) { t := lockTime; p.Locked, p.Note, p.LockTime = true, note, &t }); err != nil {
		return nil, 0, err
	}
	if err := each("totals",
		`SELECT date_trunc('month', d.billing_day::timestamp)::date, d.currency, (sum(d.billed_cost) * 1000000)::bigint,
		        (COALESCE(sum(d.billed_cost) FILTER (WHERE d.dept_key = $3::uuid), 0) * 1000000)::bigint
		 FROM cost_daily d WHERE d.billing_day BETWEEN $1::date AND $2::date GROUP BY 1, 2 ORDER BY 1, 3 DESC, 2`,
		[]any{from, last, biz.UnallocatedKey}, func() []any { return []any{&currency, &billed, &unalloc} },
		func(p *biz.Period) {
			p.Totals = append(p.Totals, biz.PeriodTotal{Currency: currency, Billed: biz.Amount(billed), Unallocated: biz.Amount(unalloc)})
		}); err != nil {
		return nil, 0, err
	}
	if err := each("gaps",
		"SELECT date_trunc('month', g.day)::date, count(*)::int FROM "+fmt.Sprintf(missingDaysFrom,
			"GREATEST(a.sync_from, $3::date)::timestamp",
			"LEAST($4::date, (now() AT TIME ZONE $1)::date - $2::int)::timestamp")+" GROUP BY 1",
		[]any{tz, graceDays, from, last}, func() []any { return []any{&n} },
		func(p *biz.Period) { p.MissingDays = n }); err != nil {
		return nil, 0, err
	}
	if err := each("checks",
		`SELECT c.billing_month, count(*)::int FROM cost_month_check c JOIN cost_account a ON a.id = c.account_id
		 WHERE a.delete_time IS NULL AND c.status = $2 AND c.billing_month >= $1::date GROUP BY 1`,
		[]any{from, biz.CheckMismatch}, func() []any { return []any{&n} },
		func(p *biz.Period) { p.MismatchAccounts = n }); err != nil {
		return nil, 0, err
	}
	if err := each("tasks",
		`SELECT date_trunc('month', t.billing_day::timestamp)::date, count(*)::int FROM cost_sync_task t
		 WHERE t.status = $3 AND t.billing_day BETWEEN $1::date AND $2::date GROUP BY 1`,
		[]any{from, last, biz.TaskPending}, func() []any { return []any{&n} },
		func(p *biz.Period) { p.PendingTasks = n }); err != nil {
		return nil, 0, err
	}
	return out, locked, nil
}

// Lock implements biz.PeriodRepo。排他锁住规则集状态行：等在途的入库 / 重建事务提交，并挡住新的——此刻读到的
// 明细与归属就是定格的内容。
func (r *periodRepo) Lock(ctx context.Context, month time.Time, note, userID string) (int64, error) {
	var resources int64
	err := dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		var version, applied int64
		if err := tx.QueryRow(ctx, "SELECT version, applied_version FROM cost_alloc_state WHERE id = 1 FOR UPDATE").Scan(&version, &applied); err != nil {
			return fmt.Errorf("lock cost allocation state: %w", err)
		}
		var dirty, pending int
		if err := tx.QueryRow(ctx,
			`SELECT (SELECT count(*) FROM cost_account WHERE delete_time IS NULL AND alloc_seq > daily_seq),
			        (SELECT count(*) FROM cost_sync_task WHERE status = $3 AND billing_day BETWEEN $1::date AND $2::date)`,
			month, month.AddDate(0, 1, -1), biz.TaskPending).Scan(&dirty, &pending); err != nil {
			return fmt.Errorf("check cost period: %w", err)
		}
		if version != applied || dirty > 0 {
			return biz.Detail(biz.ErrPeriodBusy, "allocation rule changes are still being applied; try again when it finishes")
		}
		if pending > 0 {
			return biz.Detail(biz.ErrPeriodBusy, "%d bill pull tasks of %s are still pending", pending, biz.FormatMonth(month))
		}
		tag, err := tx.Exec(ctx,
			`INSERT INTO cost_period_lock (billing_month, note, lock_user) VALUES ($1::date, $2, $3)
			 ON CONFLICT (billing_month) DO NOTHING`, month, note, dbx.NilIfEmpty(userID))
		if err != nil {
			return fmt.Errorf("insert cost period lock: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return biz.LockedError([]time.Time{month})
		}
		// 快照：各资源的归属；共享资源把此刻解析出的占比一并存下（锁定月份不随规则改动）。
		shared, err := sharedRulesExist(ctx, tx)
		if err != nil {
			return err
		}
		ctes, join := "", ` LEFT JOIN LATERAL (SELECT NULL::jsonb AS shares) sh ON true`
		if shared {
			ctes, join = shareCTEs("true", "true", "$1", "$1"), ` LEFT JOIN LATERAL (
			  SELECT jsonb_agg(jsonb_build_object('dept_id', x.dept_id, 'frac', x.frac)) AS shares FROM (
			    SELECT fs.dept_id, fs.frac FROM rule_share fs WHERE r.dept_id IS NULL AND fs.rule_id = r.rule_id
			    UNION ALL
			    SELECT ps.dept_id, ps.frac FROM prop_share ps
			    WHERE r.dept_id IS NULL AND ps.rule_id = r.rule_id AND ps.account_id = r.account_id AND ps.m = $1::date
			  ) x) sh ON true`
		}
		tag, err = tx.Exec(ctx,
			withCTEs(ctes)+`INSERT INTO cost_period_alloc (billing_month, resource_ref, dept_id, rule_id, shares)
			 SELECT $1::date, r.id, r.dept_id, r.rule_id, sh.shares FROM cost_resource r`+join+`
			 WHERE EXISTS (SELECT 1 FROM cost_line l WHERE l.resource_ref = r.id AND l.billing_day BETWEEN $1::date AND $2::date)`,
			month, month.AddDate(0, 1, -1))
		if err != nil {
			return fmt.Errorf("snapshot cost period allocations: %w", err)
		}
		resources = tag.RowsAffected()
		return nil
	})
	return resources, err
}

// Unlock implements biz.PeriodRepo。这个月的汇总还是锁定时的归属：把当月有账单的账号标记为待重建，后台按现在的
// 归属重建（与规则变化后的重建是同一条路，中途崩溃不丢）。
func (r *periodRepo) Unlock(ctx context.Context, month time.Time) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		var one int
		if err := tx.QueryRow(ctx, "SELECT 1 FROM cost_alloc_state WHERE id = 1 FOR UPDATE").Scan(&one); err != nil {
			return fmt.Errorf("lock cost allocation state: %w", err)
		}
		// 快照随锁行级联删除。
		tag, err := tx.Exec(ctx, "DELETE FROM cost_period_lock WHERE billing_month = $1::date", month)
		if err != nil {
			return fmt.Errorf("delete cost period lock: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return biz.ErrNotFound
		}
		if _, err := tx.Exec(ctx,
			`UPDATE cost_account a SET alloc_seq = a.alloc_seq + 1
			 WHERE a.delete_time IS NULL AND EXISTS (
			   SELECT 1 FROM cost_daily d WHERE d.account_id = a.id AND d.billing_day BETWEEN $1::date AND $2::date)`,
			month, month.AddDate(0, 1, -1)); err != nil {
			return fmt.Errorf("mark cost accounts for rebuild: %w", err)
		}
		return nil
	})
}
