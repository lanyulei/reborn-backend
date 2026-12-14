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

// digestRepo implements biz.ReportPlanRepo（表 cost_report_plan）。
type digestRepo struct {
	data *basedata.Data
}

// NewDigestRepo new a digestRepo.
func NewDigestRepo(data *basedata.Data) *digestRepo { return &digestRepo{data: data} }

const planColumns = `id::text, name, period, scope_kind, COALESCE(scope_id::text, ''), currency, recipient_ids::text[], enabled,
	description, last_period, last_send_time, version, update_time`

func scanPlan(scan func(dest ...any) error) (*biz.ReportPlan, error) {
	var (
		p             biz.ReportPlan
		period, scope int16
		last          *time.Time
	)
	if err := scan(&p.ID, &p.Name, &period, &scope, &p.ScopeID, &p.Currency, &p.Recipients, &p.Enabled, &p.Description, &last,
		&p.LastSendTime, &p.Version, &p.UpdateTime); err != nil {
		return nil, err
	}
	p.Period, p.ScopeKind = int32(period), int32(scope)
	if last != nil {
		p.LastPeriod = *last
	}
	return &p, nil
}

// List implements biz.ReportPlanRepo.
func (r *digestRepo) List(ctx context.Context) ([]*biz.ReportPlan, error) {
	rows, err := r.data.Pool.Query(ctx,
		"SELECT "+planColumns+" FROM cost_report_plan WHERE delete_time IS NULL ORDER BY name, id LIMIT $1", biz.MaxReportPlans)
	if err != nil {
		return nil, fmt.Errorf("list cost report plans: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*biz.ReportPlan, error) { return scanPlan(row.Scan) })
	if err != nil {
		return nil, fmt.Errorf("scan cost report plan: %w", err)
	}
	return out, nil
}

// Get implements biz.ReportPlanRepo.
func (r *digestRepo) Get(ctx context.Context, id string) (*biz.ReportPlan, error) {
	p, err := scanPlan(r.data.Pool.QueryRow(ctx,
		"SELECT "+planColumns+" FROM cost_report_plan WHERE id = $1 AND delete_time IS NULL", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrNotFound, "get cost report plan")
	}
	return p, nil
}

func planWriteErr(err error, what string) error {
	if dbx.IsUniqueViolation(err, "uk_cost_report_plan_name") {
		return biz.ErrNameExists
	}
	return fmt.Errorf("%s cost report plan: %w", what, err)
}

// planCountLock 新建计划时串行化「计数 + 写入」的事务级建议锁键。
const planCountLock = "cost:report-plan:create"

// Create implements biz.ReportPlanRepo。
func (r *digestRepo) Create(ctx context.Context, p *biz.ReportPlan, userID string, limit int) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", dbx.LockID(planCountLock)); err != nil {
			return fmt.Errorf("lock cost report plans: %w", err)
		}
		var n int
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM cost_report_plan WHERE delete_time IS NULL").Scan(&n); err != nil {
			return fmt.Errorf("count cost report plans: %w", err)
		}
		if n >= limit {
			return biz.Detail(biz.ErrInvalidArgument, "at most %d report plans", limit)
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO cost_report_plan (id, name, period, scope_kind, scope_id, currency, recipient_ids, enabled, description,
			   create_user, update_user)
			 VALUES ($1, $2, $3, $4, $5, $6, $7::uuid[], $8, $9, $10, $10)`,
			p.ID, p.Name, p.Period, p.ScopeKind, dbx.NilIfEmpty(p.ScopeID), p.Currency, dbx.TextArray(p.Recipients), p.Enabled,
			p.Description, dbx.NilIfEmpty(userID)); err != nil {
			return planWriteErr(err, "insert")
		}
		return nil
	})
}

// Update implements biz.ReportPlanRepo（乐观锁）。周期或范围变了时清掉已发周期的记录：新口径从下一个周期开始算。
func (r *digestRepo) Update(ctx context.Context, p *biz.ReportPlan, userID string) error {
	tag, err := r.data.Pool.Exec(ctx,
		`UPDATE cost_report_plan SET name = $3, period = $4, scope_kind = $5, scope_id = $6, currency = $7, recipient_ids = $8::uuid[],
		   enabled = $9, description = $10, version = version + 1, update_time = now(), update_user = $11,
		   last_period = CASE WHEN period = $4 THEN last_period END
		 WHERE id = $1 AND version = $2 AND delete_time IS NULL`,
		p.ID, p.Version, p.Name, p.Period, p.ScopeKind, dbx.NilIfEmpty(p.ScopeID), p.Currency, dbx.TextArray(p.Recipients), p.Enabled,
		p.Description, dbx.NilIfEmpty(userID))
	if err != nil {
		return planWriteErr(err, "update")
	}
	if tag.RowsAffected() == 0 {
		return dbx.MissingOrConflict(ctx, r.data.Pool, "cost_report_plan", p.ID, biz.ErrNotFound, biz.ErrVersionConflict)
	}
	return nil
}

// Delete implements biz.ReportPlanRepo（软删）。
func (r *digestRepo) Delete(ctx context.Context, id, userID string) error {
	tag, err := r.data.Pool.Exec(ctx,
		`UPDATE cost_report_plan SET delete_time = now(), update_time = now(), update_user = $2 WHERE id = $1 AND delete_time IS NULL`,
		id, dbx.NilIfEmpty(userID))
	if err != nil {
		return fmt.Errorf("delete cost report plan: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrNotFound
	}
	return nil
}

// Claim implements biz.ReportPlanRepo（条件 UPDATE 即门闩）。
func (r *digestRepo) Claim(ctx context.Context, tx txrun.Tx, id string, period time.Time) (bool, error) {
	n, err := tx.Exec(ctx,
		`UPDATE cost_report_plan SET last_period = $2::date, last_send_time = now()
		 WHERE id = $1 AND enabled AND delete_time IS NULL AND (last_period IS NULL OR last_period < $2::date)`, id, period)
	if err != nil {
		return false, fmt.Errorf("claim cost report period: %w", err)
	}
	return n == 1, nil
}

// Clock implements biz.ReportPlanRepo.
func (r *digestRepo) Clock(ctx context.Context, tz string) (time.Time, int, error) {
	var (
		today time.Time
		hour  int
	)
	err := r.data.Pool.QueryRow(ctx,
		`SELECT (now() AT TIME ZONE $1)::date, extract(hour FROM now() AT TIME ZONE $1)::int`, tz).Scan(&today, &hour)
	if err != nil {
		return time.Time{}, 0, fmt.Errorf("read billing clock: %w", err)
	}
	return today, hour, nil
}
