package data

import (
	"context"
	"errors"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
)

const (
	// optionWindowDays 筛选项只看最近这些天出现过的取值（整表去重太贵，也没有意义）。
	optionWindowDays = 92
	// maxOptionRows 一次读出的取值组合上限。
	maxOptionRows = 20000
	// maxSeriesRows 走势查询一次读出的行上限（周期数 × 维度取值数）。
	maxSeriesRows = 200000
)

// reportRepo implements biz.ReportRepo。除资源明细（cost_line）外都查按天汇总表 cost_daily。
type reportRepo struct {
	data *basedata.Data
}

// NewReportRepo new a reportRepo.
func NewReportRepo(data *basedata.Data) *reportRepo { return &reportRepo{data: data} }

// metricColumn 金额口径 → 列名（代码内常量，不拼用户输入）。
func metricColumn(metric int32) string {
	if metric == biz.MetricList {
		return "list_cost"
	}
	return "billed_cost"
}

// dimColumn 维度 → 分组表达式（表别名 d）；DimNone 返回空。
func dimColumn(dim int32) string {
	switch dim {
	case biz.DimAccount:
		return "d.account_id::text"
	case biz.DimService:
		return "d.service_code"
	case biz.DimRegion:
		return "d.region"
	case biz.DimProject:
		return "d.project"
	case biz.DimDept:
		return "d.dept_key::text"
	case biz.DimCharge:
		return "d.charge_category::text"
	case biz.DimPricing:
		return "d.pricing_category::text"
	}
	return ""
}

// dimName 维度取值自带的名称表达式（只有产品有）。
func dimName(dim int32) string {
	if dim == biz.DimService {
		return "max(d.service_name)"
	}
	return "''"
}

// dailyWhere 把查询条件拼成 cost_daily（别名 d）上的 WHERE。
func dailyWhere(q biz.Query) *dbx.Cond {
	c := dbx.Where().
		And("d.billing_day BETWEEN ?::date AND ?::date", q.Start, q.End).
		And("d.currency = ?", q.Currency)
	c.UUIDs("d.account_id", q.Accounts)
	if len(q.Services) > 0 {
		c.And("d.service_code = ANY(?::text[])", q.Services)
	}
	if len(q.Regions) > 0 {
		c.And("d.region = ANY(?::text[])", q.Regions)
	}
	if len(q.Projects) > 0 {
		c.And("d.project = ANY(?::text[])", q.Projects)
	}
	if q.DeptKeys != nil {
		// 非 nil 的空集合 = 什么都看不到：= ANY('{}') 恒假。
		c.And("d.dept_key = ANY(?::uuid[])", q.DeptKeys)
	}
	if q.ChargeUsageOnly {
		c.And("d.charge_category = ?", biz.ChargeUsage)
	}
	return c
}

// Today implements biz.ReportRepo.
func (r *reportRepo) Today(ctx context.Context, tz string) (time.Time, error) {
	var day time.Time
	if err := r.data.Pool.QueryRow(ctx, `SELECT (now() AT TIME ZONE $1)::date`, tz).Scan(&day); err != nil {
		return time.Time{}, fmt.Errorf("read billing day: %w", err)
	}
	return day, nil
}

// Currencies implements biz.ReportRepo.
func (r *reportRepo) Currencies(ctx context.Context) ([]string, error) {
	rows, err := r.data.Pool.Query(ctx,
		"SELECT currency FROM cost_account WHERE delete_time IS NULL GROUP BY currency ORDER BY count(*) DESC, currency")
	if err != nil {
		return nil, fmt.Errorf("list cost currencies: %w", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("scan cost currency: %w", err)
	}
	return out, nil
}

// LastDay implements biz.ReportRepo.
func (r *reportRepo) LastDay(ctx context.Context, q biz.Query) (time.Time, error) {
	where, args := dailyWhere(q).Build()
	var day *time.Time
	if err := r.data.Pool.QueryRow(ctx, "SELECT max(d.billing_day) FROM cost_daily d WHERE "+where, args...).Scan(&day); err != nil {
		return time.Time{}, fmt.Errorf("read cost last day: %w", err)
	}
	if day == nil {
		return time.Time{}, nil
	}
	return *day, nil
}

// Sum implements biz.ReportRepo.
func (r *reportRepo) Sum(ctx context.Context, q biz.Query) (biz.Amount, error) {
	where, args := dailyWhere(q).Build()
	var total int64
	err := r.data.Pool.QueryRow(ctx,
		"SELECT (COALESCE(sum(d."+metricColumn(q.Metric)+"), 0) * 1000000)::bigint FROM cost_daily d WHERE "+where, args...).Scan(&total)
	if err != nil {
		return 0, fmt.Errorf("sum cost: %w", err)
	}
	return biz.Amount(total), nil
}

// Series implements biz.ReportRepo.
func (r *reportRepo) Series(ctx context.Context, q biz.Query, granularity, dim int32) ([]biz.SeriesRow, error) {
	period := "d.billing_day"
	if granularity == biz.GranularityMonth {
		period = "date_trunc('month', d.billing_day)::date"
	}
	key := dimColumn(dim)
	if key == "" {
		key = "''"
	}
	c := dailyWhere(q)
	where, _ := c.Build()
	limit := c.Add(maxSeriesRows)
	rows, err := r.data.Pool.Query(ctx,
		"SELECT "+period+", "+key+", "+dimName(dim)+", (sum(d."+metricColumn(q.Metric)+") * 1000000)::bigint FROM cost_daily d WHERE "+where+
			" GROUP BY 1, 2 ORDER BY 1, 2 LIMIT "+limit, c.Args()...)
	if err != nil {
		return nil, fmt.Errorf("query cost series: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (biz.SeriesRow, error) {
		var (
			s      biz.SeriesRow
			amount int64
		)
		err := row.Scan(&s.Period, &s.Key, &s.Name, &amount)
		s.Amount = biz.Amount(amount)
		return s, err
	})
	if err != nil {
		return nil, fmt.Errorf("scan cost series: %w", err)
	}
	return out, nil
}

// Breakdown implements biz.ReportRepo.
func (r *reportRepo) Breakdown(ctx context.Context, q biz.Query, dim int32, limit int) ([]biz.KeyAmount, biz.Amount, error) {
	key := dimColumn(dim)
	if key == "" {
		return nil, 0, biz.Detail(biz.ErrInvalidArgument, "a breakdown needs a dimension")
	}
	total, err := r.Sum(ctx, q)
	if err != nil {
		return nil, 0, err
	}
	c := dailyWhere(q)
	where, _ := c.Build()
	lim := c.Add(limit)
	rows, err := r.data.Pool.Query(ctx,
		"SELECT "+key+", "+dimName(dim)+", (sum(d."+metricColumn(q.Metric)+") * 1000000)::bigint FROM cost_daily d WHERE "+where+
			" GROUP BY 1 ORDER BY 3 DESC, 1 LIMIT "+lim, c.Args()...)
	if err != nil {
		return nil, 0, fmt.Errorf("query cost breakdown: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (biz.KeyAmount, error) {
		var (
			k      biz.KeyAmount
			amount int64
		)
		err := row.Scan(&k.Key, &k.Name, &amount)
		k.Amount = biz.Amount(amount)
		return k, err
	})
	if err != nil {
		return nil, 0, fmt.Errorf("scan cost breakdown: %w", err)
	}
	return out, total, nil
}

// SumByKeys implements biz.ReportRepo.
func (r *reportRepo) SumByKeys(ctx context.Context, q biz.Query, dim int32, keys []string) (map[string]biz.Amount, error) {
	out := make(map[string]biz.Amount, len(keys))
	key := dimColumn(dim)
	if key == "" || len(keys) == 0 {
		return out, nil
	}
	c := dailyWhere(q).And(key+" = ANY(?::text[])", keys)
	where, args := c.Build()
	rows, err := r.data.Pool.Query(ctx,
		"SELECT "+key+", (sum(d."+metricColumn(q.Metric)+") * 1000000)::bigint FROM cost_daily d WHERE "+where+" GROUP BY 1", args...)
	if err != nil {
		return nil, fmt.Errorf("query cost by keys: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			k      string
			amount int64
		)
		if err := rows.Scan(&k, &amount); err != nil {
			return nil, fmt.Errorf("scan cost by key: %w", err)
		}
		out[k] = biz.Amount(amount)
	}
	return out, rows.Err()
}

// Compare implements biz.ReportRepo：一次扫描两个期间，按维度各算一个金额，变化额的绝对值大的在前。两个期间可能
// 重叠（上月同期、范围超过一个月时），用 CASE 各自计数即可。
func (r *reportRepo) Compare(ctx context.Context, q, base biz.Query, dim int32, limit int) ([]biz.CompareRow, error) {
	key := dimColumn(dim)
	if key == "" {
		return nil, biz.Detail(biz.ErrInvalidArgument, "a comparison needs a dimension")
	}
	span := q
	span.Start, span.End = minTime(q.Start, base.Start), maxTime(q.End, base.End)
	c := dailyWhere(span)
	c.Raw("(d.billing_day BETWEEN " + c.Add(q.Start) + "::date AND " + c.Add(q.End) + "::date OR d.billing_day BETWEEN " +
		c.Add(base.Start) + "::date AND " + c.Add(base.End) + "::date)")
	cur := "sum(CASE WHEN d.billing_day BETWEEN " + c.Add(q.Start) + "::date AND " + c.Add(q.End) + "::date THEN d." + metricColumn(q.Metric) + " ELSE 0 END)"
	prev := "sum(CASE WHEN d.billing_day BETWEEN " + c.Add(base.Start) + "::date AND " + c.Add(base.End) + "::date THEN d." + metricColumn(q.Metric) + " ELSE 0 END)"
	where, _ := c.Build()
	lim := c.Add(limit)
	rows, err := r.data.Pool.Query(ctx,
		"SELECT "+key+", "+dimName(dim)+", ("+cur+" * 1000000)::bigint, ("+prev+" * 1000000)::bigint FROM cost_daily d WHERE "+where+
			" GROUP BY 1 ORDER BY abs("+cur+" - "+prev+") DESC, 1 LIMIT "+lim, c.Args()...)
	if err != nil {
		return nil, fmt.Errorf("query cost compare: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (biz.CompareRow, error) {
		var (
			k            biz.CompareRow
			amount, prev int64
		)
		err := row.Scan(&k.Key, &k.Name, &amount, &prev)
		k.Amount, k.Base = biz.Amount(amount), biz.Amount(prev)
		return k, err
	})
	if err != nil {
		return nil, fmt.Errorf("scan cost compare: %w", err)
	}
	return out, nil
}

func minTime(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

func maxTime(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// effAlloc 明细行（别名 l，资源 r）的生效归属：计费日所在的月份已锁定就取锁定时的快照（k / pa），否则取资源现在的。
// 与 lineAllocJoin 配套使用。
const (
	lineAllocJoin = ` LEFT JOIN cost_period_lock k ON k.billing_month = date_trunc('month', l.billing_day::timestamp)::date
		LEFT JOIN cost_period_alloc pa ON pa.billing_month = k.billing_month AND pa.resource_ref = l.resource_ref`
	effDept = `(CASE WHEN k.billing_month IS NOT NULL THEN pa.dept_id ELSE r.dept_id END)`
	effRule = `(CASE WHEN k.billing_month IS NOT NULL THEN pa.rule_id ELSE r.rule_id END)`
)

// Resources implements biz.ReportRepo：按（资源, 生效归属）汇总明细，金额从高到低。总数用窗口函数随页数据一起取，
// 明细只扫一遍。范围跨已锁定与未锁定的月份、而资源在两边归属不同时，同一个资源按归属各占一行——这样按部门
// 筛选得到的合计与按天汇总（部门视图）一致。共享资源按占比拆成一个部门一行（share.go），金额是分到的部分。
func (r *reportRepo) Resources(ctx context.Context, q biz.Query, keyword string, page, pageSize int64) ([]*biz.ResourceCost, int64, error) {
	shared, err := sharedRulesExist(ctx, r.data.Pool)
	if err != nil {
		return nil, 0, err
	}
	c := dbx.Where().
		And("l.billing_day BETWEEN ?::date AND ?::date", q.Start, q.End).
		And("a.currency = ?", q.Currency).
		Raw("a.delete_time IS NULL")
	c.UUIDs("l.account_id", q.Accounts)
	if len(q.Services) > 0 {
		c.And("r.service_code = ANY(?::text[])", q.Services)
	}
	if len(q.Regions) > 0 {
		c.And("r.region = ANY(?::text[])", q.Regions)
	}
	if len(q.Projects) > 0 {
		c.And("r.project = ANY(?::text[])", q.Projects)
	}
	if q.DeptKeys != nil {
		c.And("COALESCE("+effDeptShared+", ?::uuid) = ANY(?::uuid[])", biz.UnallocatedKey, q.DeptKeys)
	}
	c.Keyword([]string{"r.resource_id", "r.resource_name"}, keyword)
	where, _ := c.Build()
	ctes, join := "", shareJoinNone
	if shared {
		from, to := c.Add(q.Start), c.Add(q.End)
		accounts := "true"
		if len(q.Accounts) > 0 {
			accounts = "a.id = ANY(" + c.Add(q.Accounts) + "::uuid[])"
		}
		ctes, join = shareCTEs("true", accounts, from, to), shareJoinEff
	}
	if page < 1 {
		page = 1
	}
	limit, offset := c.Add(pageSize), c.Add((page-1)*pageSize)
	grouped := `SELECT l.resource_ref, ` + effDeptShared + ` AS dept_id, ` + effRule + ` AS rule_id, sum(l.` + metricColumn(q.Metric) + ` * ` + shareFrac + `) AS amount
		   FROM cost_line l JOIN cost_resource r ON r.id = l.resource_ref JOIN cost_account a ON a.id = l.account_id` + lineAllocJoin + join + `
		   WHERE ` + where + ` GROUP BY 1, 2, 3`
	rows, err := r.data.Pool.Query(ctx,
		withCTEs(ctes, `t AS (`+grouped+`)`)+`, p AS (
		   SELECT t.*, count(*) OVER () AS total FROM t
		   ORDER BY t.amount DESC, t.resource_ref, t.dept_id NULLS LAST LIMIT `+limit+` OFFSET `+offset+`
		 )
		 SELECT r.id::text, r.account_id::text, a.name, r.service_code, r.service_name, r.region, r.project, r.resource_id, r.resource_name,
		        r.sub_account, r.tags, COALESCE(r.ci_id::text, ''), COALESCE(p.dept_id::text, ''), COALESCE(p.rule_id::text, ''),
		        COALESCE(ar.name, ''), (p.amount * 1000000)::bigint, p.total
		 FROM p JOIN cost_resource r ON r.id = p.resource_ref JOIN cost_account a ON a.id = r.account_id
		 LEFT JOIN cost_alloc_rule ar ON ar.id = p.rule_id AND ar.delete_time IS NULL
		 ORDER BY p.amount DESC, p.resource_ref, p.dept_id NULLS LAST`, c.Args()...)
	if err != nil {
		return nil, 0, fmt.Errorf("query cost resources: %w", err)
	}
	defer rows.Close()
	var (
		items = make([]*biz.ResourceCost, 0, min(pageSize, 1024))
		total int64
	)
	for rows.Next() {
		var (
			rc     biz.ResourceCost
			tags   dbx.JSON[map[string]string]
			amount int64
		)
		if err := rows.Scan(&rc.ID, &rc.AccountID, &rc.AccountName, &rc.ServiceCode, &rc.ServiceName, &rc.Region, &rc.Project,
			&rc.ResourceID, &rc.ResourceName, &rc.SubAccount, &tags, &rc.CIID, &rc.DeptID, &rc.RuleID, &rc.RuleName, &amount, &total); err != nil {
			return nil, 0, fmt.Errorf("scan cost resource: %w", err)
		}
		rc.Tags, rc.Amount = tags.V, biz.Amount(amount)
		items = append(items, &rc)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("query cost resources: %w", err)
	}
	if len(items) == 0 && page > 1 {
		// 页码越过末页：窗口函数没有行可带总数，补一次计数。
		if err := r.data.Pool.QueryRow(ctx, withCTEs(ctes)+`SELECT count(*) FROM (`+grouped+`) t`, c.Args()[:len(c.Args())-2]...).Scan(&total); err != nil {
			return nil, 0, fmt.Errorf("count cost resources: %w", err)
		}
	}
	return items, total, nil
}

// CIMonthly implements biz.ReportRepo。一个 CMDB 资源可能对上多个账单资源（同一台机器的实例、磁盘、带宽各一行）；
// 跨币种时只取金额行数最多的那个币种。有没有关联按资源现在的归属判断；各月的金额按生效归属裁剪（已锁定的月份
// 用锁定时的归属）。
func (r *reportRepo) CIMonthly(ctx context.Context, ciID string, from time.Time, deptKeys []string) ([]biz.SeriesRow, string, bool, error) {
	shared, err := sharedRulesExist(ctx, r.data.Pool)
	if err != nil {
		return nil, "", false, err
	}
	// 可见：资源归在可见部门，或共享给可见部门之一。
	c := dbx.Where().And("r.ci_id = ?", ciID).Raw("a.delete_time IS NULL")
	if deptKeys != nil {
		c.And(`(COALESCE(r.dept_id, ?::uuid) = ANY(?::uuid[]) OR EXISTS (
		         SELECT 1 FROM cost_alloc_rule ar CROSS JOIN LATERAL jsonb_array_elements(ar.shares) s
		         WHERE ar.id = r.rule_id AND r.dept_id IS NULL AND (s->>'dept_id')::uuid = ANY(?::uuid[])))`,
			biz.UnallocatedKey, deptKeys, deptKeys)
	}
	where, args := c.Build()
	var currency string
	err = r.data.Pool.QueryRow(ctx,
		`SELECT a.currency FROM cost_resource r JOIN cost_account a ON a.id = r.account_id WHERE `+where+
			` GROUP BY a.currency ORDER BY count(*) DESC, a.currency LIMIT 1`, args...).Scan(&currency)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, "", false, nil
		}
		return nil, "", false, fmt.Errorf("find cost resources of ci: %w", err)
	}
	lc := dbx.Where().And("r.ci_id = ?", ciID).Raw("a.delete_time IS NULL").
		And("a.currency = ?", currency).And("l.billing_day >= ?::date", from)
	if deptKeys != nil {
		// 只看部门范围的人只看到分给这些部门的部分。
		lc.And("COALESCE("+effDeptShared+", ?::uuid) = ANY(?::uuid[])", biz.UnallocatedKey, deptKeys)
	}
	where, _ = lc.Build()
	ctes, join := "", shareJoinNone
	if shared {
		ctes, join = shareCTEs("true", "true", lc.Add(from), "CURRENT_DATE"), shareJoinEff
	}
	rows, err := r.data.Pool.Query(ctx,
		withCTEs(ctes)+`SELECT date_trunc('month', l.billing_day)::date, (sum(l.billed_cost * `+shareFrac+`) * 1000000)::bigint
		 FROM cost_resource r JOIN cost_account a ON a.id = r.account_id JOIN cost_line l ON l.resource_ref = r.id`+lineAllocJoin+join+`
		 WHERE `+where+` GROUP BY 1 ORDER BY 1`, lc.Args()...)
	if err != nil {
		return nil, "", false, fmt.Errorf("query cost of ci: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (biz.SeriesRow, error) {
		var (
			s      biz.SeriesRow
			amount int64
		)
		err := row.Scan(&s.Period, &amount)
		s.Amount = biz.Amount(amount)
		return s, err
	})
	if err != nil {
		return nil, "", false, fmt.Errorf("scan cost of ci: %w", err)
	}
	return out, currency, true, nil
}

// Options implements biz.ReportRepo：一次分组查询取出近期出现过的取值组合，在内存里各自去重。
func (r *reportRepo) Options(ctx context.Context, deptKeys []string) ([]biz.Option, []string, []string, []string, error) {
	c := dbx.Where().And("d.billing_day >= CURRENT_DATE - ?::int", optionWindowDays)
	if deptKeys != nil {
		c.And("d.dept_key = ANY(?::uuid[])", deptKeys)
	}
	where, _ := c.Build()
	limit := c.Add(maxOptionRows)
	rows, err := r.data.Pool.Query(ctx,
		`SELECT d.service_code, max(d.service_name), d.region, d.project, d.dept_key::text FROM cost_daily d WHERE `+where+
			` GROUP BY d.service_code, d.region, d.project, d.dept_key ORDER BY 1, 3, 4, 5 LIMIT `+limit, c.Args()...)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("list cost filter options: %w", err)
	}
	defer rows.Close()
	var (
		services                 []biz.Option
		regions, projects, depts []string
		seenService              = map[string]int{}
		seenRegion               = map[string]bool{}
		seenProject              = map[string]bool{}
		seenDept                 = map[string]bool{}
	)
	for rows.Next() {
		var code, name, region, project, dept string
		if err := rows.Scan(&code, &name, &region, &project, &dept); err != nil {
			return nil, nil, nil, nil, fmt.Errorf("scan cost filter option: %w", err)
		}
		if i, ok := seenService[code]; !ok {
			seenService[code] = len(services)
			services = append(services, biz.Option{Key: code, Name: name})
		} else if services[i].Name == "" {
			services[i].Name = name
		}
		if region != "" && !seenRegion[region] {
			seenRegion[region] = true
			regions = append(regions, region)
		}
		if project != "" && !seenProject[project] {
			seenProject[project] = true
			projects = append(projects, project)
		}
		if dept != biz.UnallocatedKey && !seenDept[dept] {
			seenDept[dept] = true
			depts = append(depts, dept)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, nil, nil, nil, fmt.Errorf("list cost filter options: %w", err)
	}
	return services, regions, projects, depts, nil
}

// UnallocatedTagKeys implements biz.ReportRepo：先按明细圈出范围内有费用、生效归属为空的资源（去重），再展开标签键计数。
// 归属口径与 Resources 一致：已锁定的月份取锁定时的快照。
func (r *reportRepo) UnallocatedTagKeys(ctx context.Context, q biz.Query, limit int) ([]biz.TagKeyCount, error) {
	c := dbx.Where().
		And("l.billing_day BETWEEN ?::date AND ?::date", q.Start, q.End).
		And("a.currency = ?", q.Currency).
		Raw("a.delete_time IS NULL").
		Raw(effDept + " IS NULL").
		Raw(effRule + " IS NULL").
		Raw("r.tags <> '{}'::jsonb")
	c.UUIDs("l.account_id", q.Accounts)
	where, _ := c.Build()
	lim := c.Add(max(limit, 1))
	rows, err := r.data.Pool.Query(ctx,
		`WITH u AS (
		   SELECT DISTINCT r.id, r.tags
		   FROM cost_line l JOIN cost_resource r ON r.id = l.resource_ref JOIN cost_account a ON a.id = l.account_id`+lineAllocJoin+`
		   WHERE `+where+`
		 )
		 SELECT t.key, count(*) FROM u CROSS JOIN LATERAL jsonb_object_keys(u.tags) AS t(key)
		 GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT `+lim, c.Args()...)
	if err != nil {
		return nil, fmt.Errorf("query unallocated tag keys: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (biz.TagKeyCount, error) {
		var t biz.TagKeyCount
		return t, row.Scan(&t.Key, &t.Resources)
	})
	if err != nil {
		return nil, fmt.Errorf("scan unallocated tag keys: %w", err)
	}
	return out, nil
}
