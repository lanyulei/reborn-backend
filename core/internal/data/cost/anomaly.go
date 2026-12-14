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

// anomalyDetectLock 异常检测的会话级建议锁键（全局一把）。
const anomalyDetectLock = "cost:anomaly:detect"

// anomalyRepo implements biz.AnomalyRepo（表 cost_anomaly / cost_anomaly_setting）。
type anomalyRepo struct {
	data *basedata.Data
}

// NewAnomalyRepo new an anomalyRepo.
func NewAnomalyRepo(data *basedata.Data) *anomalyRepo { return &anomalyRepo{data: data} }

// Setting implements biz.AnomalyRepo.
func (r *anomalyRepo) Setting(ctx context.Context) (*biz.AnomalySetting, error) {
	var (
		s      biz.AnomalySetting
		amount int64
		last   *time.Time
	)
	err := r.data.Pool.QueryRow(ctx,
		`SELECT enabled, dims, baseline_days, threshold_percent, (min_amount * 1000000)::bigint, notify, notify_user_ids::text[],
		        last_detect_day, version, update_time
		 FROM cost_anomaly_setting WHERE id`).
		Scan(&s.Enabled, &s.Dims, &s.BaselineDays, &s.ThresholdPercent, &amount, &s.Notify, &s.NotifyUserIDs, &last, &s.Version, &s.UpdateTime)
	if err != nil {
		return nil, fmt.Errorf("read cost anomaly setting: %w", err)
	}
	s.MinAmount = biz.Amount(amount)
	if last != nil {
		s.LastDetectDay = *last
	}
	return &s, nil
}

// UpdateSetting implements biz.AnomalyRepo（乐观锁）。
func (r *anomalyRepo) UpdateSetting(ctx context.Context, s *biz.AnomalySetting, userID string) error {
	tag, err := r.data.Pool.Exec(ctx,
		`UPDATE cost_anomaly_setting SET enabled = $2, dims = $3::int[], baseline_days = $4, threshold_percent = $5,
		   min_amount = $6`+microToNumeric+`, notify = $7, notify_user_ids = $8::uuid[], version = version + 1, update_time = now(),
		   update_user = $9
		 WHERE id AND version = $1`,
		s.Version, s.Enabled, nonNilInt32s(s.Dims), s.BaselineDays, s.ThresholdPercent, int64(s.MinAmount), s.Notify,
		dbx.TextArray(s.NotifyUserIDs), dbx.NilIfEmpty(userID))
	if err != nil {
		return fmt.Errorf("update cost anomaly setting: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrVersionConflict
	}
	return nil
}

// TryLock implements biz.AnomalyRepo.
func (r *anomalyRepo) TryLock(ctx context.Context) (func(), bool, error) {
	return dbx.TryAdvisoryLock(ctx, r.data.Pool, anomalyDetectLock)
}

// anomalyKey 维度 → cost_daily 上的分组表达式与名称表达式（代码内常量，不拼用户输入）。
func anomalyKey(dim int32) (key, name string, ok bool) {
	switch dim {
	case biz.DimAccount:
		return "d.account_id::text", "''", true
	case biz.DimService:
		return "d.service_code", "max(d.service_name)", true
	case biz.DimDept:
		return "d.dept_key::text", "''", true
	}
	return "", "", false
}

// Detect implements biz.AnomalyRepo。
//
// 一条语句：把 [day - N, day] 的日金额按取值聚合 → 取值在窗口里首次出现的日子 → 之前 N 天（没有费用的日子按 0）
// 的中位数作基线 → 当天金额与基线比较 → 命中的插入（唯一键冲突 = 已检出过，跳过）并带回。
// 中位数用 percentile_cont，对一次性的购买 / 退款不敏感。
func (r *anomalyRepo) Detect(ctx context.Context, tx txrun.Tx, day time.Time, dim int32, s *biz.AnomalySetting, complete bool) ([]biz.Anomaly, error) {
	key, name, ok := anomalyKey(dim)
	if !ok {
		return nil, biz.Detail(biz.ErrInvalidArgument, "unknown anomaly dim %d", dim)
	}
	var items dbx.JSON[[]anomalyRow]
	err := tx.QueryRow(ctx,
		`WITH agg AS (
		   SELECT `+key+` AS k, `+name+` AS n, d.currency, d.billing_day, sum(d.billed_cost) AS v
		   FROM cost_daily d
		   WHERE d.billing_day BETWEEN $1::date - $2::int AND $1::date
		   GROUP BY 1, 3, 4
		 ), keys AS (
		   SELECT k, currency, max(n) AS n, min(billing_day) AS first_day FROM agg GROUP BY 1, 2
		 ), days AS (
		   SELECT generate_series($1::date - $2::int, $1::date - 1, interval '1 day')::date AS day
		 ), base AS (
		   SELECT k.k, k.currency, percentile_cont(0.5) WITHIN GROUP (ORDER BY COALESCE(a.v, 0)) AS med
		   FROM keys k CROSS JOIN days dd
		   LEFT JOIN agg a ON a.k = k.k AND a.currency = k.currency AND a.billing_day = dd.day
		   GROUP BY 1, 2
		 ), cur AS (
		   SELECT k.k, k.currency, k.n, COALESCE(a.v, 0) AS actual, b.med AS expected
		   FROM keys k
		   JOIN base b ON b.k = k.k AND b.currency = k.currency
		   LEFT JOIN agg a ON a.k = k.k AND a.currency = k.currency AND a.billing_day = $1::date
		   WHERE k.first_day <= $1::date - $3::int
		 ), hit AS (
		   SELECT c.*,
		          CASE WHEN c.actual > c.expected THEN 1 ELSE 2 END AS direction,
		          CASE WHEN c.expected > 0
		               THEN GREATEST(-100000, LEAST(100000, round((c.actual - c.expected) / c.expected * 100)))::int
		               ELSE 0 END AS pct
		   FROM cur c
		   WHERE abs(c.actual - c.expected) >= $4::bigint * 0.000001
		     AND ((c.actual > c.expected AND c.actual >= c.expected * (1 + $5::int / 100.0))
		          OR ($6::bool AND c.actual < c.expected AND c.actual <= c.expected * (1 - $5::int / 100.0)))
		 ), ins AS (
		   INSERT INTO cost_anomaly (id, billing_day, dim, dim_key, dim_name, currency, actual, expected, deviation_percent, direction)
		   SELECT gen_random_uuid(), $1::date, $7::smallint, h.k, left(COALESCE(h.n, ''), 128), h.currency, h.actual, h.expected, h.pct, h.direction
		   FROM hit h
		   ON CONFLICT (billing_day, dim, dim_key, currency) DO NOTHING
		   RETURNING id, dim_key, dim_name, currency, actual, expected, deviation_percent, direction, detect_time
		 )
		 SELECT COALESCE(jsonb_agg(jsonb_build_object(
		   'id', id, 'key', dim_key, 'name', dim_name, 'currency', currency, 'actual', (actual * 1000000)::bigint,
		   'expected', (expected * 1000000)::bigint, 'percent', deviation_percent, 'direction', direction, 'detect_time', detect_time
		 ) ORDER BY abs(actual - expected) DESC, dim_key), '[]'::jsonb) FROM ins`,
		day, s.BaselineDays, anomalyMinHistoryDays, int64(s.MinAmount), s.ThresholdPercent, complete, dim).Scan(&items)
	if err != nil {
		return nil, fmt.Errorf("detect cost anomalies: %w", err)
	}
	out := make([]biz.Anomaly, len(items.V))
	for i, it := range items.V {
		out[i] = biz.Anomaly{
			ID: it.ID, BillingDay: day, Dim: dim, Key: it.Key, Name: it.Name, Currency: it.Currency, Actual: biz.Amount(it.Actual),
			Expected: biz.Amount(it.Expected), DeviationPercent: it.Percent, Direction: it.Direction, Status: biz.AnomalyOpen,
			DetectTime: it.DetectTime,
		}
	}
	return out, nil
}

// anomalyRow Detect 里 jsonb_build_object 的行（键名是这条语句自己的约定，不落库；事务句柄只有 QueryRow，多行以 JSON 带回）。
type anomalyRow struct {
	ID         string    `json:"id"`
	Key        string    `json:"key"`
	Name       string    `json:"name"`
	Currency   string    `json:"currency"`
	Actual     int64     `json:"actual"`
	Expected   int64     `json:"expected"`
	Percent    int32     `json:"percent"`
	Direction  int32     `json:"direction"`
	DetectTime time.Time `json:"detect_time"`
}

// anomalyMinHistoryDays 一个取值至少在基线窗口里出现这么多天后才参与检测：新出现的产品 / 部门头几天没有可比的基线。
const anomalyMinHistoryDays = 7

// MarkDetected implements biz.AnomalyRepo.
func (r *anomalyRepo) MarkDetected(ctx context.Context, tx txrun.Tx, day time.Time) error {
	if _, err := tx.Exec(ctx,
		`UPDATE cost_anomaly_setting SET last_detect_day = $1::date WHERE id AND (last_detect_day IS NULL OR last_detect_day < $1::date)`,
		day); err != nil {
		return fmt.Errorf("mark cost anomaly detected: %w", err)
	}
	return nil
}

// anomalyWhere 把查询条件拼成 cost_anomaly（别名 a）上的 WHERE（不含状态）。
func anomalyWhere(q biz.AnomalyQuery) *dbx.Cond {
	c := dbx.Where().And("a.billing_day BETWEEN ?::date AND ?::date", q.Start, q.End)
	if len(q.Dims) > 0 {
		c.And("a.dim = ANY(?::int[])", q.Dims)
	}
	if q.DeptKeys != nil {
		// 非 nil 的空集合 = 什么都看不到；账号 / 产品维度的异常不在任何部门名下。
		c.And("a.dim = ?", biz.DimDept).And("a.dim_key = ANY(?::text[])", q.DeptKeys)
	}
	return c
}

const anomalyColumns = `a.id::text, a.billing_day, a.dim, a.dim_key, a.dim_name, a.currency, (a.actual * 1000000)::bigint,
	(a.expected * 1000000)::bigint, a.deviation_percent, a.direction, a.status, a.detect_time, a.handle_note, a.handle_time`

func scanAnomaly(scan func(dest ...any) error, extra ...any) (*biz.Anomaly, error) {
	var (
		a                      biz.Anomaly
		dim, direction, status int16
		actual, expected       int64
		handleTime             *time.Time
	)
	dest := append([]any{
		&a.ID, &a.BillingDay, &dim, &a.Key, &a.Name, &a.Currency, &actual, &expected, &a.DeviationPercent, &direction, &status,
		&a.DetectTime, &a.HandleNote, &handleTime,
	}, extra...)
	if err := scan(dest...); err != nil {
		return nil, err
	}
	a.Dim, a.Direction, a.Status, a.Actual, a.Expected, a.HandleTime = int32(dim), int32(direction), int32(status), biz.Amount(actual), biz.Amount(expected), handleTime
	return &a, nil
}

// List implements biz.AnomalyRepo。总数与待处理数用窗口函数随页数据一起取。
func (r *anomalyRepo) List(ctx context.Context, q biz.AnomalyQuery, page, pageSize int64) ([]*biz.Anomaly, int64, int64, error) {
	// 待处理数不受状态筛选影响，单独数一次。
	openQ := q
	openQ.Status = biz.AnomalyOpen
	open, err := r.Count(ctx, openQ)
	if err != nil {
		return nil, 0, 0, err
	}
	c := anomalyWhere(q)
	if q.Status != 0 {
		c.And("a.status = ?", q.Status)
	}
	where, _ := c.Build()
	if page < 1 {
		page = 1
	}
	limit, offset := c.Add(pageSize), c.Add((page-1)*pageSize)
	rows, err := r.data.Pool.Query(ctx,
		"SELECT "+anomalyColumns+", count(*) OVER () FROM cost_anomaly a WHERE "+where+
			" ORDER BY a.billing_day DESC, abs(a.actual - a.expected) DESC, a.id LIMIT "+limit+" OFFSET "+offset, c.Args()...)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("list cost anomalies: %w", err)
	}
	var total int64
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*biz.Anomaly, error) { return scanAnomaly(row.Scan, &total) })
	if err != nil {
		return nil, 0, 0, fmt.Errorf("scan cost anomaly: %w", err)
	}
	if len(out) == 0 && page > 1 {
		// 翻过了头：窗口函数没有行可带出总数，单独数一次。
		if err := r.data.Pool.QueryRow(ctx, "SELECT count(*) FROM cost_anomaly a WHERE "+where, c.Args()[:len(c.Args())-2]...).Scan(&total); err != nil {
			return nil, 0, 0, fmt.Errorf("count cost anomalies: %w", err)
		}
	}
	return out, total, open, nil
}

// Count implements biz.AnomalyRepo.
func (r *anomalyRepo) Count(ctx context.Context, q biz.AnomalyQuery) (int64, error) {
	c := anomalyWhere(q)
	if q.Status != 0 {
		c.And("a.status = ?", q.Status)
	}
	where, args := c.Build()
	var n int64
	if err := r.data.Pool.QueryRow(ctx, "SELECT count(*) FROM cost_anomaly a WHERE "+where, args...).Scan(&n); err != nil {
		return 0, fmt.Errorf("count cost anomalies: %w", err)
	}
	return n, nil
}

// Get implements biz.AnomalyRepo.
func (r *anomalyRepo) Get(ctx context.Context, id string) (*biz.Anomaly, error) {
	a, err := scanAnomaly(r.data.Pool.QueryRow(ctx, "SELECT "+anomalyColumns+" FROM cost_anomaly a WHERE a.id = $1", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrNotFound, "get cost anomaly")
	}
	return a, nil
}

// SetStatus implements biz.AnomalyRepo（条件 UPDATE：只在待处理与已处理之间切换）。
func (r *anomalyRepo) SetStatus(ctx context.Context, id string, status int32, note, userID string) (bool, error) {
	from := biz.AnomalyOpen
	if status == biz.AnomalyOpen {
		from, note, userID = biz.AnomalyHandled, "", ""
	}
	tag, err := r.data.Pool.Exec(ctx,
		`UPDATE cost_anomaly SET status = $3::smallint, handle_note = $4, handle_user = $5,
		   handle_time = CASE WHEN $3::smallint = 2 THEN now() END
		 WHERE id = $1 AND status = $2`, id, from, status, note, dbx.NilIfEmpty(userID))
	if err != nil {
		return false, fmt.Errorf("set cost anomaly status: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}
