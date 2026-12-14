package data

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/jackc/pgx/v5"
)

// advisorScanLock 到期与闲置扫描的会话级建议锁键（全局一把）。
const advisorScanLock = "cost:advisor:scan"

// advisorRepo implements biz.AdvisorRepo（表 cost_finding / cost_advisor_setting；归属部门从 cost_resource 实时取）。
type advisorRepo struct {
	data *basedata.Data
}

// NewAdvisorRepo new an advisorRepo.
func NewAdvisorRepo(data *basedata.Data) *advisorRepo { return &advisorRepo{data: data} }

// Setting implements biz.AdvisorRepo.
func (r *advisorRepo) Setting(ctx context.Context) (*biz.AdvisorSetting, error) {
	var s biz.AdvisorSetting
	err := r.data.Pool.QueryRow(ctx,
		`SELECT expire_days, idle_days, kinds, notify, notify_user_ids::text[], COALESCE(util_datasource_id::text, ''),
		        util_cpu_percent, util_days, util_expr, util_label, last_scan_time, version, update_time
		 FROM cost_advisor_setting WHERE id`).
		Scan(&s.ExpireDays, &s.IdleDays, &s.Kinds, &s.Notify, &s.NotifyUserIDs, &s.UtilDatasourceID, &s.UtilCPUPercent, &s.UtilDays,
			&s.UtilExpr, &s.UtilLabel, &s.LastScanTime, &s.Version, &s.UpdateTime)
	if err != nil {
		return nil, fmt.Errorf("read cost advisor setting: %w", err)
	}
	return &s, nil
}

// UpdateSetting implements biz.AdvisorRepo（乐观锁）。
func (r *advisorRepo) UpdateSetting(ctx context.Context, s *biz.AdvisorSetting, userID string) error {
	tag, err := r.data.Pool.Exec(ctx,
		`UPDATE cost_advisor_setting SET expire_days = $2::int[], idle_days = $3, kinds = $4::int[], notify = $5,
		   notify_user_ids = $6::uuid[], util_datasource_id = $8::uuid, util_cpu_percent = $9, util_days = $10, util_expr = $11,
		   util_label = $12, version = version + 1, update_time = now(), update_user = $7
		 WHERE id AND version = $1`,
		s.Version, nonNilInt32s(s.ExpireDays), s.IdleDays, nonNilInt32s(s.Kinds), s.Notify, dbx.TextArray(s.NotifyUserIDs),
		dbx.NilIfEmpty(userID), dbx.NilIfEmpty(s.UtilDatasourceID), s.UtilCPUPercent, s.UtilDays, s.UtilExpr, s.UtilLabel)
	if err != nil {
		return fmt.Errorf("update cost advisor setting: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrVersionConflict
	}
	return nil
}

// TryLock implements biz.AdvisorRepo.
func (r *advisorRepo) TryLock(ctx context.Context) (func(), bool, error) {
	return dbx.TryAdvisoryLock(ctx, r.data.Pool, advisorScanLock)
}

// BeginScan implements biz.AdvisorRepo.
func (r *advisorRepo) BeginScan(ctx context.Context) (int64, time.Time, error) {
	var (
		seq int64
		now time.Time
	)
	err := r.data.Pool.QueryRow(ctx,
		`UPDATE cost_advisor_setting SET scan_seq = scan_seq + 1 WHERE id RETURNING scan_seq, now()`).Scan(&seq, &now)
	if err != nil {
		return 0, time.Time{}, fmt.Errorf("begin cost advisor scan: %w", err)
	}
	return seq, now, nil
}

// CostByCI implements biz.AdvisorRepo。一个 CMDB 资源在账单里可能对应多条（计算、快照等分属不同产品）：同一币种的
// 加在一起，取金额最大的币种；ResourceRef 是该币种里金额最大的那条（归属部门跟它走）。
func (r *advisorRepo) CostByCI(ctx context.Context, tz string, days int, ciIDs []string) (map[string]biz.CICostRef, error) {
	out := make(map[string]biz.CICostRef, len(ciIDs))
	if len(ciIDs) == 0 {
		return out, nil
	}
	rows, err := r.data.Pool.Query(ctx,
		`SELECT r.ci_id::text, r.id::text, a.currency, (COALESCE(sum(l.billed_cost), 0) * 1000000)::bigint
		 FROM cost_resource r
		 JOIN cost_account a ON a.id = r.account_id AND a.delete_time IS NULL
		 LEFT JOIN cost_line l ON l.resource_ref = r.id AND l.billing_day >= (now() AT TIME ZONE $1)::date - $2::int
		 WHERE r.ci_id = ANY($3::uuid[])
		 GROUP BY r.ci_id, r.id, a.currency
		 ORDER BY r.ci_id, a.currency, 4 DESC, r.id`, tz, days, ciIDs)
	if err != nil {
		return nil, fmt.Errorf("query cost by ci: %w", err)
	}
	defer rows.Close()
	type key struct{ ci, currency string }
	var (
		order []key
		sums  = map[key]biz.CICostRef{}
	)
	for rows.Next() {
		var (
			ci, ref, currency string
			amount            int64
		)
		if err := rows.Scan(&ci, &ref, &currency, &amount); err != nil {
			return nil, fmt.Errorf("scan cost by ci: %w", err)
		}
		k := key{ci, currency}
		cur, seen := sums[k]
		if !seen {
			// 同一（资源, 币种）里按金额降序读出：第一条就是金额最大的。
			cur.ResourceRef, cur.Currency = ref, currency
			order = append(order, k)
		}
		cur.Amount += biz.Amount(amount)
		sums[k] = cur
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("scan cost by ci: %w", err)
	}
	for _, k := range order {
		if best, ok := out[k.ci]; !ok || sums[k].Amount > best.Amount {
			out[k.ci] = sums[k]
		}
	}
	return out, nil
}

// Upsert implements biz.AdvisorRepo。一条语句写一页：已解决的条目重新打开时，观察期、提醒档位、忽略信息都从头来；
// 到期时间往后延了（续费了一小段、仍在窗口内）提醒档位也从头来。
func (r *advisorRepo) Upsert(ctx context.Context, seq int64, rows []biz.FindingInput) error {
	if len(rows) == 0 {
		return nil
	}
	n := len(rows)
	var (
		ids, cis, names, models, providers, regions, externals = make([]string, n), make([]string, n), make([]string, n), make([]string, n), make([]string, n), make([]string, n), make([]string, n)
		envs, owners, states, charges, refs, currencies        = make([]string, n), make([]string, n), make([]string, n), make([]string, n), make([]string, n), make([]string, n)
		kinds                                                  = make([]int32, n)
		costs                                                  = make([]int64, n)
		expires                                                = make([]*time.Time, n)
		utils                                                  = make([]*float64, n)
	)
	for i := range rows {
		f := &rows[i]
		ids[i], kinds[i], cis[i], names[i], models[i], providers[i], regions[i] = f.ID, f.Kind, f.CIID, f.Name, f.Model, f.Provider, f.Region
		externals[i], envs[i], owners[i], states[i], charges[i] = f.ExternalID, f.Env, f.Owner, f.State, f.ChargeType
		refs[i], costs[i], currencies[i], utils[i] = f.ResourceRef, int64(f.MonthlyCost), f.Currency, f.UtilPercent
		if f.Kind == biz.FindingExpiring && !f.ExpireAt.IsZero() {
			expires[i] = &f.ExpireAt
		}
	}
	_, err := r.data.Pool.Exec(ctx,
		`INSERT INTO cost_finding (id, kind, ci_id, ci_name, model_code, provider, region, external_id, env, owner, state,
		   charge_type, expire_at, resource_ref, monthly_cost, currency, scan_seq, util_percent)
		 SELECT u.id, u.kind, u.ci_id, u.name, u.model, u.provider, u.region, u.external_id, u.env, u.owner, u.state,
		        u.charge_type, u.expire_at, NULLIF(u.resource_ref, '')::uuid,
		        CASE WHEN u.resource_ref <> '' THEN u.cost * 0.000001 END, u.currency, $17, u.util
		 FROM unnest($1::uuid[], $2::int[], $3::uuid[], $4::text[], $5::text[], $6::text[], $7::text[], $8::text[], $9::text[],
		             $10::text[], $11::text[], $12::text[], $13::timestamptz[], $14::text[], $15::bigint[], $16::text[],
		             $18::float8[])
		   AS u(id, kind, ci_id, name, model, provider, region, external_id, env, owner, state, charge_type, expire_at,
		        resource_ref, cost, currency, util)
		 ON CONFLICT (kind, ci_id) DO UPDATE SET
		   ci_name = EXCLUDED.ci_name, model_code = EXCLUDED.model_code, provider = EXCLUDED.provider, region = EXCLUDED.region,
		   external_id = EXCLUDED.external_id, env = EXCLUDED.env, owner = EXCLUDED.owner, state = EXCLUDED.state,
		   charge_type = EXCLUDED.charge_type, expire_at = EXCLUDED.expire_at, resource_ref = EXCLUDED.resource_ref,
		   monthly_cost = EXCLUDED.monthly_cost, currency = EXCLUDED.currency, scan_seq = EXCLUDED.scan_seq, last_seen_time = now(),
		   util_percent = EXCLUDED.util_percent,
		   status = CASE WHEN cost_finding.status = 3 THEN 1 ELSE cost_finding.status END,
		   first_seen_time = CASE WHEN cost_finding.status = 3 THEN now() ELSE cost_finding.first_seen_time END,
		   notified_level = CASE WHEN cost_finding.status = 3
		                           OR (cost_finding.kind = 1 AND EXCLUDED.expire_at > cost_finding.expire_at + interval '1 day')
		                         THEN 0 ELSE cost_finding.notified_level END,
		   ignore_reason = CASE WHEN cost_finding.status = 3 THEN '' ELSE cost_finding.ignore_reason END,
		   ignore_user = CASE WHEN cost_finding.status = 3 THEN NULL ELSE cost_finding.ignore_user END,
		   ignore_time = CASE WHEN cost_finding.status = 3 THEN NULL ELSE cost_finding.ignore_time END,
		   resolved_time = NULL`,
		ids, kinds, cis, names, models, providers, regions, externals, envs, owners, states, charges, expires, refs, costs, currencies, seq, utils)
	if err != nil {
		return fmt.Errorf("upsert cost findings: %w", err)
	}
	return nil
}

// FinishScan implements biz.AdvisorRepo.
func (r *advisorRepo) FinishScan(ctx context.Context, seq int64, retainDays int, keepKinds []int32) (int64, error) {
	var resolved int64
	err := dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx,
			`UPDATE cost_finding SET status = 3, resolved_time = now()
			 WHERE status IN (1, 2) AND scan_seq < $1 AND NOT (kind = ANY($2::int[]))`, seq, nonNilInt32s(keepKinds))
		if err != nil {
			return fmt.Errorf("resolve cost findings: %w", err)
		}
		resolved = tag.RowsAffected()
		if _, err := tx.Exec(ctx,
			`DELETE FROM cost_finding WHERE status = 3 AND resolved_time < now() - make_interval(days => $1::int)`, retainDays); err != nil {
			return fmt.Errorf("purge cost findings: %w", err)
		}
		if _, err := tx.Exec(ctx, `UPDATE cost_advisor_setting SET last_scan_time = now() WHERE id`); err != nil {
			return fmt.Errorf("mark cost advisor scan: %w", err)
		}
		return nil
	})
	return resolved, err
}

// maxExpireDays 提前天数里最大的一档（列表的窗口）；没有配置时为 0。
func maxExpireDays(days []int32) int32 {
	if len(days) == 0 {
		return 0
	}
	return slices.Max(days)
}

// confirmedExpr 「看得见」的口径（表别名 f）：到期类在窗口内到期，闲置类已满观察期。占位符由 c 登记。
func confirmedExpr(c *dbx.Cond, w biz.FindingWindow) string {
	return "((f.kind = 1 AND f.expire_at <= now() + make_interval(days => " + c.Add(maxExpireDays(w.ExpireDays)) + "::int))" +
		" OR (f.kind <> 1 AND f.first_seen_time <= now() - make_interval(days => " + c.Add(w.IdleDays) + "::int)))"
}

// scopeWhere 类型与数据范围（表别名 f / r）。
func scopeWhere(q biz.FindingQuery) *dbx.Cond {
	c := dbx.Where().And("f.kind = ANY(?::int[])", nonNilInt32s(q.Kinds))
	if q.DeptKeys != nil {
		// 非 nil 的空集合 = 什么都看不到；账单里没有、或未分摊的资源（dept_id 为空）不在任何部门名下。
		c.And("r.dept_id = ANY(?::uuid[])", q.DeptKeys)
	}
	return c
}

// daysLeftExpr 距到期的自然日数（计费时区）：今天到期为 0，明天为 1，昨天为 -1。时区是代码内常量，不拼用户输入。
func daysLeftExpr(col string) string {
	return "((" + col + " AT TIME ZONE '" + biz.BillingTimezone + "')::date - (now() AT TIME ZONE '" + biz.BillingTimezone + "')::date)"
}

const findingFrom = ` FROM cost_finding f LEFT JOIN cost_resource r ON r.id = f.resource_ref `

var findingColumns = `f.id::text, f.kind, f.status, f.ci_id::text, f.ci_name, f.model_code, f.provider, f.region, f.external_id, f.env,
	f.owner, f.state, f.charge_type, f.expire_at,
	COALESCE(` + daysLeftExpr("f.expire_at") + `, 0),
	floor(extract(epoch FROM now() - f.first_seen_time) / 86400)::int, f.first_seen_time,
	f.monthly_cost IS NOT NULL, (COALESCE(f.monthly_cost, 0) * 1000000)::bigint, f.currency, COALESCE(r.dept_id::text, ''),
	f.ignore_reason, f.ignore_time, f.util_percent::float8`

func scanFinding(scan func(dest ...any) error, extra ...any) (*biz.Finding, error) {
	var (
		f            biz.Finding
		kind, status int16
		cost         int64
	)
	dest := append([]any{
		&f.ID, &kind, &status, &f.CIID, &f.CIName, &f.Model, &f.Provider, &f.Region, &f.ExternalID, &f.Env, &f.Owner, &f.State,
		&f.ChargeType, &f.ExpireAt, &f.DaysLeft, &f.IdleDays, &f.FirstSeenTime, &f.HasCost, &cost, &f.Currency, &f.DeptID,
		&f.IgnoreReason, &f.IgnoreTime, &f.UtilPercent,
	}, extra...)
	if err := scan(dest...); err != nil {
		return nil, err
	}
	f.Kind, f.Status, f.MonthlyCost = int32(kind), int32(status), biz.Amount(cost)
	return &f, nil
}

// List implements biz.AdvisorRepo.
func (r *advisorRepo) List(ctx context.Context, q biz.FindingQuery, page, pageSize int64) ([]*biz.Finding, int64, error) {
	c := scopeWhere(q).And("f.status = ?", q.Status)
	c.Raw(confirmedExpr(c, q.Window))
	if q.Provider != "" {
		c.And("f.provider = ?", q.Provider)
	}
	c.Keyword([]string{"f.ci_name", "f.external_id"}, q.Keyword)
	where, _ := c.Build()
	if page < 1 {
		page = 1
	}
	order := "f.monthly_cost DESC NULLS LAST, f.first_seen_time, f.id"
	if q.ByExpiry {
		order = "f.expire_at, f.id"
	}
	limit, offset := c.Add(pageSize), c.Add((page-1)*pageSize)
	rows, err := r.data.Pool.Query(ctx,
		"SELECT "+findingColumns+", count(*) OVER ()"+findingFrom+"WHERE "+where+" ORDER BY "+order+" LIMIT "+limit+" OFFSET "+offset,
		c.Args()...)
	if err != nil {
		return nil, 0, fmt.Errorf("list cost findings: %w", err)
	}
	var total int64
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*biz.Finding, error) { return scanFinding(row.Scan, &total) })
	if err != nil {
		return nil, 0, fmt.Errorf("scan cost finding: %w", err)
	}
	if len(out) == 0 && page > 1 {
		// 翻过了头：窗口函数没有行可带出总数，单独数一次。
		if err := r.data.Pool.QueryRow(ctx, "SELECT count(*)"+findingFrom+"WHERE "+where, c.Args()[:len(c.Args())-2]...).Scan(&total); err != nil {
			return nil, 0, fmt.Errorf("count cost findings: %w", err)
		}
	}
	return out, total, nil
}

// Summary implements biz.AdvisorRepo。
func (r *advisorRepo) Summary(ctx context.Context, q biz.FindingQuery, soonDays int) (*biz.FindingSummary, error) {
	sum := &biz.FindingSummary{IdleKinds: map[int32]int64{}}
	c := scopeWhere(q).Raw("f.status IN (1, 2)")
	vis := confirmedExpr(c, q.Window)
	// args 是第二条查询用的实参快照；第一条多一个「近期」天数，用 c.Args()。
	where, args := c.Build()
	soon := c.Add(soonDays)
	err := r.data.Pool.QueryRow(ctx,
		`SELECT count(*) FILTER (WHERE f.status = 1 AND f.kind = 1 AND `+vis+`),
		        count(*) FILTER (WHERE f.status = 1 AND f.kind = 1 AND `+vis+` AND f.expire_at <= now() + make_interval(days => `+soon+`::int)),
		        count(*) FILTER (WHERE f.status = 1 AND f.kind = 1 AND `+vis+` AND f.expire_at <= now()),
		        count(*) FILTER (WHERE f.status = 1 AND f.kind <> 1 AND `+vis+`),
		        count(*) FILTER (WHERE f.status = 1 AND f.kind <> 1 AND NOT `+vis+`),
		        count(*) FILTER (WHERE f.status = 2 AND `+vis+`)`+findingFrom+`WHERE `+where, c.Args()...).
		Scan(&sum.Expiring, &sum.ExpiringSoon, &sum.Expired, &sum.Idle, &sum.Observing, &sum.Ignored)
	if err != nil {
		return nil, fmt.Errorf("summarize cost findings: %w", err)
	}
	// 各类闲置的数量，以及按币种的费用合计（取金额最大的币种）。
	rows, err := r.data.Pool.Query(ctx,
		`SELECT f.kind, f.currency, count(*), (COALESCE(sum(f.monthly_cost), 0) * 1000000)::bigint`+findingFrom+
			`WHERE `+where+` AND f.status = 1 AND f.kind <> 1 AND `+vis+` GROUP BY f.kind, f.currency`, args...)
	if err != nil {
		return nil, fmt.Errorf("summarize idle cost findings: %w", err)
	}
	defer rows.Close()
	byCurrency := map[string]biz.Amount{}
	for rows.Next() {
		var (
			kind     int16
			currency string
			n, cost  int64
		)
		if err := rows.Scan(&kind, &currency, &n, &cost); err != nil {
			return nil, fmt.Errorf("scan idle cost findings: %w", err)
		}
		sum.IdleKinds[int32(kind)] += n
		if currency != "" {
			byCurrency[currency] += biz.Amount(cost)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("scan idle cost findings: %w", err)
	}
	for currency, amount := range byCurrency {
		if amount > sum.IdleCost || (amount == sum.IdleCost && (sum.Currency == "" || currency < sum.Currency)) {
			sum.IdleCost, sum.Currency = amount, currency
		}
	}
	return sum, nil
}

// Get implements biz.AdvisorRepo.
func (r *advisorRepo) Get(ctx context.Context, id string) (*biz.Finding, error) {
	f, err := scanFinding(r.data.Pool.QueryRow(ctx,
		"SELECT "+findingColumns+findingFrom+"WHERE f.id = $1 AND f.status IN (1, 2)", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrNotFound, "get cost finding")
	}
	return f, nil
}

// SetIgnored implements biz.AdvisorRepo（条件 UPDATE：只在待处理与已忽略之间切换）。
func (r *advisorRepo) SetIgnored(ctx context.Context, id string, ignored bool, reason, userID string) (bool, error) {
	from, to := biz.FindingIgnored, biz.FindingOpen
	if ignored {
		from, to = biz.FindingOpen, biz.FindingIgnored
	} else {
		reason, userID = "", ""
	}
	tag, err := r.data.Pool.Exec(ctx,
		`UPDATE cost_finding SET status = $3::smallint, ignore_reason = $4, ignore_user = $5,
		   ignore_time = CASE WHEN $3::smallint = 2 THEN now() END
		 WHERE id = $1 AND status = $2`, id, from, to, reason, dbx.NilIfEmpty(userID))
	if err != nil {
		return false, fmt.Errorf("set cost finding ignored: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// ClaimDigest implements biz.AdvisorRepo。
//
// 两步都在调用方的事务里：先以条件 UPDATE 认领今天（今天没发过、已到钟点），再把「该提醒的档位高于已提醒档位」的
// 条目推到新档位并带回。并发的另一个实例在第一步等行锁，等到后条件不再成立，什么也不做。
// 到期类该提醒的档位 = 已经越过的提前天数档数 + 是否已过期；闲置类满观察期后为 1。
func (r *advisorRepo) ClaimDigest(ctx context.Context, tx txrun.Tx, tz string, hour int, w biz.FindingWindow) ([]biz.DigestItem, string, bool, error) {
	var day string
	err := tx.QueryRow(ctx,
		`UPDATE cost_advisor_setting SET last_digest_day = (now() AT TIME ZONE $1)::date
		 WHERE id AND (last_digest_day IS NULL OR last_digest_day < (now() AT TIME ZONE $1)::date)
		   AND extract(hour FROM now() AT TIME ZONE $1) >= $2::int
		 RETURNING to_char(last_digest_day, 'YYYY-MM-DD')`, tz, hour).Scan(&day)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, "", false, nil
	}
	if err != nil {
		return nil, "", false, fmt.Errorf("claim cost advisor digest: %w", err)
	}
	c := dbx.WhereArgs(tz).And("f.kind = ANY(?::int[])", nonNilInt32s(w.Kinds)).Raw("f.status = 1")
	c.Raw(confirmedExpr(c, w))
	days := c.Add(nonNilInt32s(w.ExpireDays))
	where, args := c.Build()
	var items dbx.JSON[[]digestRow]
	err = tx.QueryRow(ctx,
		`WITH due AS (
		   SELECT f.id, CASE WHEN f.kind = 1
		     THEN (SELECT count(*) FROM unnest(`+days+`::int[]) AS d WHERE f.expire_at <= now() + make_interval(days => d))::int
		          + (f.expire_at <= now())::int
		     ELSE 1 END AS lvl
		   FROM cost_finding f WHERE `+where+`
		 ), upd AS (
		   UPDATE cost_finding f SET notified_level = due.lvl FROM due
		   WHERE f.id = due.id AND f.status = 1 AND f.notified_level < due.lvl
		   RETURNING f.kind, f.ci_name, f.model_code, f.provider, f.region, f.external_id, f.expire_at, f.first_seen_time,
		             f.monthly_cost, f.currency, f.util_percent
		 )
		 SELECT COALESCE(jsonb_agg(jsonb_build_object(
		   'kind', kind, 'name', ci_name, 'model', model_code, 'provider', provider, 'region', region, 'external_id', external_id,
		   'days_left', COALESCE(`+daysLeftExpr("expire_at")+`, 0),
		   'expire_day', COALESCE(to_char(expire_at AT TIME ZONE $1, 'YYYY-MM-DD'), ''),
		   'idle_days', floor(extract(epoch FROM now() - first_seen_time) / 86400)::int,
		   'has_cost', monthly_cost IS NOT NULL, 'cost', (COALESCE(monthly_cost, 0) * 1000000)::bigint, 'currency', currency,
		   'util_percent', util_percent
		 )), '[]'::jsonb) FROM upd`, args...).Scan(&items)
	if err != nil {
		return nil, "", false, fmt.Errorf("claim cost findings to notify: %w", err)
	}
	out := make([]biz.DigestItem, len(items.V))
	for i, it := range items.V {
		out[i] = biz.DigestItem{
			Kind: it.Kind, Name: it.Name, Model: it.Model, Provider: it.Provider, Region: it.Region, ExternalID: it.ExternalID,
			DaysLeft: it.DaysLeft, ExpireDay: it.ExpireDay, IdleDays: it.IdleDays, HasCost: it.HasCost, Cost: biz.Amount(it.Cost),
			Currency: it.Currency, UtilPercent: it.UtilPercent,
		}
	}
	return out, day, true, nil
}

// digestRow ClaimDigest 里 jsonb_build_object 的行（键名是这条语句自己的约定，不落库）。
type digestRow struct {
	Kind        int32    `json:"kind"`
	Name        string   `json:"name"`
	Model       string   `json:"model"`
	Provider    string   `json:"provider"`
	Region      string   `json:"region"`
	ExternalID  string   `json:"external_id"`
	DaysLeft    int32    `json:"days_left"`
	ExpireDay   string   `json:"expire_day"`
	IdleDays    int32    `json:"idle_days"`
	HasCost     bool     `json:"has_cost"`
	Cost        int64    `json:"cost"`
	Currency    string   `json:"currency"`
	UtilPercent *float64 `json:"util_percent"`
}
