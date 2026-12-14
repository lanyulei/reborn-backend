package data

import (
	"context"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/jackc/pgx/v5"
)

// budgetRepo implements biz.BudgetRepo（表 cost_budget / cost_budget_alert）。
type budgetRepo struct {
	data *basedata.Data
}

// NewBudgetRepo new a budgetRepo.
func NewBudgetRepo(data *basedata.Data) *budgetRepo { return &budgetRepo{data: data} }

const budgetColumns = `id::text, name, scope_kind, COALESCE(scope_id::text, ''), period, currency, (amount * 1000000)::bigint, thresholds,
	forecast, notify_user_ids::text[], enabled, description, version, update_time`

func scanBudget(scan func(dest ...any) error) (*biz.Budget, error) {
	var (
		b            biz.Budget
		kind, period int16
		amount       int64
	)
	if err := scan(&b.ID, &b.Name, &kind, &b.ScopeID, &period, &b.Currency, &amount, &b.Thresholds, &b.Forecast, &b.NotifyUserIDs,
		&b.Enabled, &b.Description, &b.Version, &b.UpdateTime); err != nil {
		return nil, err
	}
	b.ScopeKind, b.Period, b.Amount = int32(kind), int32(period), biz.Amount(amount)
	return &b, nil
}

// List implements biz.BudgetRepo.
func (r *budgetRepo) List(ctx context.Context) ([]*biz.Budget, error) {
	rows, err := r.data.Pool.Query(ctx,
		"SELECT "+budgetColumns+" FROM cost_budget WHERE delete_time IS NULL ORDER BY name, id LIMIT $1", biz.MaxBudgets)
	if err != nil {
		return nil, fmt.Errorf("list cost budgets: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*biz.Budget, error) { return scanBudget(row.Scan) })
	if err != nil {
		return nil, fmt.Errorf("scan cost budget: %w", err)
	}
	return out, nil
}

// Get implements biz.BudgetRepo.
func (r *budgetRepo) Get(ctx context.Context, id string) (*biz.Budget, error) {
	b, err := scanBudget(r.data.Pool.QueryRow(ctx,
		"SELECT "+budgetColumns+" FROM cost_budget WHERE id = $1 AND delete_time IS NULL", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrNotFound, "get cost budget")
	}
	return b, nil
}

func budgetWriteErr(err error, what string) error {
	if dbx.IsUniqueViolation(err, "uk_cost_budget_name") {
		return biz.ErrNameExists
	}
	return fmt.Errorf("%s cost budget: %w", what, err)
}

// budgetCountLock 新建预算时串行化「计数 + 写入」的事务级建议锁键。
const budgetCountLock = "cost:budget:create"

// Create implements biz.BudgetRepo。
func (r *budgetRepo) Create(ctx context.Context, b *biz.Budget, userID string, limit int) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", dbx.LockID(budgetCountLock)); err != nil {
			return fmt.Errorf("lock cost budgets: %w", err)
		}
		var n int
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM cost_budget WHERE delete_time IS NULL").Scan(&n); err != nil {
			return fmt.Errorf("count cost budgets: %w", err)
		}
		if n >= limit {
			return biz.Detail(biz.ErrInvalidArgument, "at most %d budgets", limit)
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO cost_budget (id, name, scope_kind, scope_id, currency, amount, thresholds, forecast, notify_user_ids, enabled,
			   description, create_user, update_user, period)
			 VALUES ($1, $2, $3, $4, $5, $6`+microToNumeric+`, $7::int[], $8, $9::uuid[], $10, $11, $12, $12, $13)`,
			b.ID, b.Name, b.ScopeKind, dbx.NilIfEmpty(b.ScopeID), b.Currency, int64(b.Amount), nonNilInt32s(b.Thresholds), b.Forecast,
			dbx.TextArray(b.NotifyUserIDs), b.Enabled, b.Description, dbx.NilIfEmpty(userID), b.Period); err != nil {
			return budgetWriteErr(err, "insert")
		}
		return nil
	})
}

// Update implements biz.BudgetRepo（乐观锁；范围、币种与周期不可改）。
func (r *budgetRepo) Update(ctx context.Context, b *biz.Budget, userID string) error {
	tag, err := r.data.Pool.Exec(ctx,
		`UPDATE cost_budget SET name = $3, amount = $4`+microToNumeric+`, thresholds = $5::int[], forecast = $6,
		   notify_user_ids = $7::uuid[], enabled = $8, description = $9, version = version + 1, update_time = now(), update_user = $10
		 WHERE id = $1 AND version = $2 AND delete_time IS NULL`,
		b.ID, b.Version, b.Name, int64(b.Amount), nonNilInt32s(b.Thresholds), b.Forecast, dbx.TextArray(b.NotifyUserIDs), b.Enabled,
		b.Description, dbx.NilIfEmpty(userID))
	if err != nil {
		return budgetWriteErr(err, "update")
	}
	if tag.RowsAffected() == 0 {
		return dbx.MissingOrConflict(ctx, r.data.Pool, "cost_budget", b.ID, biz.ErrNotFound, biz.ErrVersionConflict)
	}
	return nil
}

// Delete implements biz.BudgetRepo（软删；已发出的告警门闩一并清掉）。
func (r *budgetRepo) Delete(ctx context.Context, id, userID string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx,
			`UPDATE cost_budget SET delete_time = now(), update_time = now(), update_user = $2 WHERE id = $1 AND delete_time IS NULL`,
			id, dbx.NilIfEmpty(userID))
		if err != nil {
			return fmt.Errorf("delete cost budget: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return biz.ErrNotFound
		}
		if _, err := tx.Exec(ctx, "DELETE FROM cost_budget_alert WHERE budget_id = $1", id); err != nil {
			return fmt.Errorf("delete cost budget alerts: %w", err)
		}
		return nil
	})
}

// MarkAlert implements biz.BudgetRepo：主键即门闩，插入成功才算第一次。
func (r *budgetRepo) MarkAlert(ctx context.Context, tx txrun.Tx, budgetID string, month time.Time, kind int16, threshold int32, amount biz.Amount) (bool, error) {
	n, err := tx.Exec(ctx,
		`INSERT INTO cost_budget_alert (budget_id, billing_month, kind, threshold, amount)
		 VALUES ($1, $2::date, $3, $4, $5`+microToNumeric+`) ON CONFLICT DO NOTHING`,
		budgetID, month, kind, threshold, int64(amount))
	if err != nil {
		return false, fmt.Errorf("mark cost budget alert: %w", err)
	}
	return n == 1, nil
}

// CurrentMonth implements biz.BudgetRepo.
func (r *budgetRepo) CurrentMonth(ctx context.Context, tz string) (time.Time, error) {
	var month time.Time
	err := r.data.Pool.QueryRow(ctx, `SELECT date_trunc('month', (now() AT TIME ZONE $1))::date`, tz).Scan(&month)
	if err != nil {
		return time.Time{}, fmt.Errorf("read billing month: %w", err)
	}
	return month, nil
}

// nonNilInt32s nil 切片换成空切片（数组列 NOT NULL，nil 会被编码成 NULL）。
func nonNilInt32s(v []int32) []int32 {
	if v == nil {
		return []int32{}
	}
	return v
}
