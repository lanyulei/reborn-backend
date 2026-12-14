package data

import (
	"context"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/idgen"

	"github.com/jackc/pgx/v5"
)

// accountColumns 账号查询列序；密钥不读出，只取是否已保存。
const accountColumns = `a.id::text, a.name, a.provider, a.access_key_id, a.currency, a.enabled, a.description, a.sync_from,
	a.credential IS NOT NULL, a.last_status, a.last_error, a.last_sync_time, a.next_sync_time, a.last_bill_day,
	(SELECT count(*) FROM cost_sync_task t WHERE t.account_id = a.id AND t.status = 1),
	gap.n, gap.first_day, gap.last_day,
	a.version, a.create_time, a.update_time`

// accountFrom 账号查询的 FROM：带上缺口（从起始日到前天还没有成功入库的计费日；停用的、文件导入的账号不算）。
// 时区与宽限天数是代码内常量，不拼用户输入。
var accountFrom = `cost_account a LEFT JOIN LATERAL (
	SELECT count(*)::int AS n, min(g.day)::date AS first_day, max(g.day)::date AS last_day
	FROM generate_series(a.sync_from::timestamp, ((now() AT TIME ZONE '` + biz.BillingTimezone + `')::date - ` + fmt.Sprint(biz.GapGraceDays) + `)::timestamp, interval '1 day') AS g(day)
	WHERE a.enabled AND a.provider <> 'file' AND a.credential IS NOT NULL
	  AND NOT EXISTS (SELECT 1 FROM cost_day_state s WHERE s.account_id = a.id AND s.billing_day = g.day::date)
) gap ON true`

var accountSort = dbx.Sort{"": "a.name, a.id"}

func scanAccount(scan func(dest ...any) error) (*biz.Account, error) {
	var (
		a                biz.Account
		status           int16
		lastDay          *time.Time
		gapFirst, gapEnd *time.Time
	)
	if err := scan(&a.ID, &a.Name, &a.Provider, &a.AccessKeyID, &a.Currency, &a.Enabled, &a.Description, &a.SyncFrom,
		&a.HasSecret, &status, &a.LastError, &a.LastSyncTime, &a.NextSyncTime, &lastDay,
		&a.PendingTasks, &a.MissingDays, &gapFirst, &gapEnd, &a.Version, &a.CreateTime, &a.UpdateTime); err != nil {
		return nil, err
	}
	if gapFirst != nil && gapEnd != nil {
		a.MissingFirst, a.MissingLast = *gapFirst, *gapEnd
	}
	a.LastStatus = int32(status)
	if lastDay != nil {
		a.LastBillDay = *lastDay
	}
	return &a, nil
}

// accountRepo implements biz.AccountRepo（表 cost_account）。
type accountRepo struct {
	data *basedata.Data
}

// NewAccountRepo new an accountRepo.
func NewAccountRepo(data *basedata.Data) *accountRepo { return &accountRepo{data: data} }

// List implements biz.AccountRepo.
func (r *accountRepo) List(ctx context.Context, filter biz.AccountFilter, page, pageSize int64) ([]*biz.Account, int64, error) {
	c := dbx.Where().Alive("a")
	if filter.Keyword != nil {
		c.Keyword([]string{"a.name", "a.access_key_id", "a.description"}, *filter.Keyword)
	}
	if filter.Provider != nil {
		c.And("a.provider = ?", *filter.Provider)
	}
	items := make([]*biz.Account, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "cost accounts", Select: accountColumns, From: accountFrom, CountFrom: "cost_account a",
		Where: c, Sort: accountSort, Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			a, err := scanAccount(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, a)
			return nil
		},
	})
	if err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

// Get implements biz.AccountRepo.
func (r *accountRepo) Get(ctx context.Context, id string) (*biz.Account, error) {
	a, err := scanAccount(r.data.Pool.QueryRow(ctx,
		"SELECT "+accountColumns+" FROM "+accountFrom+" WHERE a.id = $1 AND a.delete_time IS NULL", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrNotFound, "get cost account")
	}
	return a, nil
}

// Secret implements biz.AccountRepo：唯一选出密钥密文的查询。
func (r *accountRepo) Secret(ctx context.Context, id string) ([]byte, error) {
	var sealed []byte
	err := r.data.Pool.QueryRow(ctx, "SELECT credential FROM cost_account WHERE id = $1 AND delete_time IS NULL", id).Scan(&sealed)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrNotFound, "get cost account credential")
	}
	return sealed, nil
}

func accountWriteErr(err error, what string) error {
	if dbx.IsUniqueViolation(err, "uk_cost_account_name") {
		return biz.ErrNameExists
	}
	return fmt.Errorf("%s cost account: %w", what, err)
}

// Create implements biz.AccountRepo：按接口拉取的账号立即到期（下一轮调度就会登记例行任务），并同事务登记
// 从起始日到昨天的回填任务。
func (r *accountRepo) Create(ctx context.Context, a *biz.Account, secret []byte, userID, tz string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx,
			`INSERT INTO cost_account (id, name, provider, access_key_id, credential, currency, enabled, description, sync_from,
			   next_sync_time, create_user, update_user)
			 VALUES ($1, $2, $3::text, $4, $5, $6, $7::boolean, $8, $9::date, CASE WHEN $7::boolean AND $3::text <> 'file' THEN now() END, $10, $10)`,
			a.ID, a.Name, a.Provider, a.AccessKeyID, dbx.NilIfEmptyBytes(secret), a.Currency, a.Enabled, a.Description, a.SyncFrom,
			dbx.NilIfEmpty(userID)); err != nil {
			return accountWriteErr(err, "insert")
		}
		if !a.Syncable() {
			return nil
		}
		var yesterday time.Time
		if err := tx.QueryRow(ctx, yesterdaySQL, tz).Scan(&yesterday); err != nil {
			return fmt.Errorf("read billing day: %w", err)
		}
		_, err := enqueueTasks(ctx, tx, a.ID, a.SyncFrom, yesterday, biz.ReasonBackfill)
		return err
	})
}

// Update implements biz.AccountRepo。云厂商、币种、起始日不可改。启停联动下次调度时间：停用的不再调度，
// 启用（或换了密钥）的立即到期。
func (r *accountRepo) Update(ctx context.Context, a *biz.Account, secret *[]byte, userID string) error {
	var sealed any
	if secret != nil {
		sealed = dbx.NilIfEmptyBytes(*secret)
	}
	tag, err := r.data.Pool.Exec(ctx,
		`UPDATE cost_account SET name = $3, access_key_id = $4, enabled = $5, description = $6,
		   credential = CASE WHEN $7::boolean THEN $8::bytea ELSE credential END,
		   next_sync_time = CASE WHEN NOT $5 OR provider = 'file' THEN NULL
		                         WHEN $7::boolean THEN now() ELSE COALESCE(next_sync_time, now()) END,
		   version = version + 1, update_time = now(), update_user = $9
		 WHERE id = $1 AND version = $2 AND delete_time IS NULL`,
		a.ID, a.Version, a.Name, a.AccessKeyID, a.Enabled, a.Description, secret != nil, sealed, dbx.NilIfEmpty(userID))
	if err != nil {
		return accountWriteErr(err, "update")
	}
	if tag.RowsAffected() == 0 {
		return dbx.MissingOrConflict(ctx, r.data.Pool, "cost_account", a.ID, biz.ErrNotFound, biz.ErrVersionConflict)
	}
	return nil
}

// Delete implements biz.AccountRepo：账号软删，它的账单数据（明细、汇总、资源、任务、对账）物理删除。
// 与入库共用账号锁：正在入库的事务提交之后才删，之后再来的入库会发现账号已不存在。
func (r *accountRepo) Delete(ctx context.Context, id, userID string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", dbx.LockID(accountLock(id))); err != nil {
			return fmt.Errorf("lock cost account: %w", err)
		}
		var used bool
		if err := tx.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM cost_budget WHERE scope_kind = 2 AND scope_id = $1 AND delete_time IS NULL)`, id).Scan(&used); err != nil {
			return fmt.Errorf("check cost account budgets: %w", err)
		}
		if used {
			return biz.ErrAccountInUse
		}
		// 已锁定的月份是定格的结算数字：删掉账号等于改了它。先解锁，或改为停用账号。
		if _, err := shareAllocState(ctx, tx); err != nil {
			return err
		}
		lockedRows, err := tx.Query(ctx,
			`SELECT k.billing_month FROM cost_period_lock k
			 WHERE EXISTS (SELECT 1 FROM cost_daily d WHERE d.account_id = $1
			                 AND d.billing_day >= k.billing_month AND d.billing_day < (k.billing_month + interval '1 month')::date)
			 ORDER BY 1 LIMIT 12`, id)
		if err != nil {
			return fmt.Errorf("check cost account locked periods: %w", err)
		}
		locked, err := pgx.CollectRows(lockedRows, pgx.RowTo[time.Time])
		if err != nil {
			return fmt.Errorf("scan cost account locked period: %w", err)
		}
		if len(locked) > 0 {
			return biz.LockedError(locked)
		}
		tag, err := tx.Exec(ctx,
			`UPDATE cost_account SET delete_time = now(), update_time = now(), update_user = $2, credential = NULL, next_sync_time = NULL
			 WHERE id = $1 AND delete_time IS NULL`, id, dbx.NilIfEmpty(userID))
		if err != nil {
			return fmt.Errorf("delete cost account: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return biz.ErrNotFound
		}
		for _, stmt := range []string{
			"DELETE FROM cost_daily WHERE account_id = $1",
			"DELETE FROM cost_line WHERE account_id = $1",
			"DELETE FROM cost_resource WHERE account_id = $1",
			"DELETE FROM cost_sync_task WHERE account_id = $1",
			"DELETE FROM cost_month_check WHERE account_id = $1",
			"DELETE FROM cost_day_state WHERE account_id = $1",
		} {
			if _, err := tx.Exec(ctx, stmt, id); err != nil {
				return fmt.Errorf("delete cost account data: %w", err)
			}
		}
		return nil
	})
}

// Names implements biz.AccountRepo.
func (r *accountRepo) Names(ctx context.Context, ids []string) (map[string]string, error) {
	out := make(map[string]string, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := r.data.Pool.Query(ctx,
		"SELECT id::text, name FROM cost_account WHERE id = ANY($1::uuid[]) AND delete_time IS NULL", ids)
	if err != nil {
		return nil, fmt.Errorf("list cost account names: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, name string
		if err := rows.Scan(&id, &name); err != nil {
			return nil, fmt.Errorf("scan cost account name: %w", err)
		}
		out[id] = name
	}
	return out, rows.Err()
}

// maxAccountOptions 一次读出的账号选项上限。
const maxAccountOptions = 1000

// Options implements biz.AccountRepo.
func (r *accountRepo) Options(ctx context.Context) ([]biz.Option, error) {
	rows, err := r.data.Pool.Query(ctx,
		"SELECT id::text, name FROM cost_account WHERE delete_time IS NULL ORDER BY name, id LIMIT $1", maxAccountOptions)
	if err != nil {
		return nil, fmt.Errorf("list cost account options: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (biz.Option, error) {
		var o biz.Option
		return o, row.Scan(&o.Key, &o.Name)
	})
	if err != nil {
		return nil, fmt.Errorf("scan cost account option: %w", err)
	}
	return out, nil
}

// FailedCount implements biz.AccountRepo.
func (r *accountRepo) FailedCount(ctx context.Context) (int32, error) {
	var n int32
	err := r.data.Pool.QueryRow(ctx,
		"SELECT count(*)::int FROM cost_account WHERE delete_time IS NULL AND enabled AND last_status = $1", biz.SyncFailed).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("count failed cost accounts: %w", err)
	}
	return n, nil
}

// yesterdaySQL 「昨天」的计费日：数据库时钟按 $1 时区换算。
const yesterdaySQL = `SELECT (now() AT TIME ZONE $1)::date - 1`

// enqueueTasks 给 [from, to] 的每一天登记一条待处理任务（见 enqueueDays）。
func enqueueTasks(ctx context.Context, db dbx.Execer, accountID string, from, to time.Time, reason int32) (int64, error) {
	if to.Before(from) {
		return 0, nil
	}
	n := int(to.Sub(from).Hours()/24) + 1
	days := make([]time.Time, n)
	for i := range n {
		days[i] = from.AddDate(0, 0, i)
	}
	return enqueueDays(ctx, db, accountID, days, reason)
}

// enqueueDays 给这些计费日各登记一条待处理任务；已有待处理任务的日子跳过（部分唯一索引兜底），已锁定月份的日子
// 不登记（锁定的月份不再接受重拉）。新的日子排在前面领取：next_time 按离最晚那天的天数错开 1 毫秒。
func enqueueDays(ctx context.Context, db dbx.Execer, accountID string, days []time.Time, reason int32) (int64, error) {
	if len(days) == 0 {
		return 0, nil
	}
	ids := make([]string, len(days))
	to := days[0]
	for i, day := range days {
		id, err := idgen.NewID()
		if err != nil {
			return 0, err
		}
		ids[i] = id
		if day.After(to) {
			to = day
		}
	}
	tag, err := db.Exec(ctx,
		`INSERT INTO cost_sync_task (id, account_id, billing_day, reason, next_time)
		 SELECT u.id, $1, u.day, $4, now() + ($5::date - u.day) * interval '1 millisecond'
		 FROM unnest($2::uuid[], $3::date[]) AS u(id, day)
		 WHERE NOT EXISTS (SELECT 1 FROM cost_period_lock k WHERE k.billing_month = date_trunc('month', u.day::timestamp)::date)
		 ON CONFLICT (account_id, billing_day) WHERE status = 1 DO NOTHING`,
		accountID, ids, days, reason, to)
	if err != nil {
		return 0, fmt.Errorf("enqueue cost sync tasks: %w", err)
	}
	return tag.RowsAffected(), nil
}
