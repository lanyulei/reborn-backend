package data

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/idgen"

	"github.com/jackc/pgx/v5"
)

const (
	// resourceChunk / lineChunk 一条语句批量写入的资源数 / 明细数（数组实参，单条语句的大小有界）。
	resourceChunk = 5000
	lineChunk     = 10000
)

// billRepo implements biz.BillRepo（表 cost_resource / cost_line / cost_daily / cost_month_check）。
type billRepo struct {
	data *basedata.Data
}

// NewBillRepo new a billRepo.
func NewBillRepo(data *basedata.Data) *billRepo { return &billRepo{data: data} }

// linePartitions 明细表的月分区维护（迁移 0170；kit/dbx.Partitioner：独立建表 + CHECK、属主对齐父表、短事务 ATTACH）。
// 分区键是 date 列，Partitioner 的时间戳字面量按 date 解释（'2026-02-01 00:00:00+00' → 2026-02-01）。
var linePartitions = dbx.Partitioner{Table: "cost_line", Column: "billing_day", Granularity: dbx.Monthly}

// linePurgeBatch DEFAULT 分区里过期行一轮至多删的行数（正常情况下 DEFAULT 分区是空的）。
const linePurgeBatch = 10000

// EnsureLinePartitions implements biz.BillRepo。「当月」按数据库时钟取，与写入同一时钟源。
func (r *billRepo) EnsureLinePartitions(ctx context.Context, ahead int) error {
	now, err := linePartitions.Current(ctx, r.data.Pool)
	if err != nil {
		return err
	}
	return linePartitions.EnsureAhead(ctx, r.data.Pool, now, ahead)
}

// DropLinesBefore implements biz.BillRepo：整月都早于 cutoff 的分区整个删掉（快，不产生死元组），再清 DEFAULT 分区里
// 分区维护失效期间落进去、又已过保留期的行（不会再有分区为它们建出来）。保留期边界所在月份的分区整体保留。
func (r *billRepo) DropLinesBefore(ctx context.Context, cutoff time.Time) (int, error) {
	n, err := linePartitions.DropBefore(ctx, r.data.Pool, cutoff)
	if err != nil {
		return n, err
	}
	_, err = linePartitions.PurgeDefault(ctx, r.data.Pool, cutoff, linePurgeBatch)
	return n, err
}

// mergedResource 一次入库里的一个资源：属性取最后一个计费日的，首末计费日取出现的范围。
type mergedResource struct {
	dim         *biz.ResourceDim
	first, last time.Time
}

// mergeResources 把多天账单里的资源按自然键合并（bills 已按计费日升序，后面的覆盖前面的）。
func mergeResources(bills []*biz.DayBill) []*mergedResource {
	byKey := make(map[biz.ResourceKey]*mergedResource)
	out := make([]*mergedResource, 0, 256)
	for _, b := range bills {
		for _, d := range b.Resources {
			m := byKey[d.ResourceKey]
			if m == nil {
				m = &mergedResource{first: b.Day}
				byKey[d.ResourceKey] = m
				out = append(out, m)
			}
			m.dim, m.last = d, b.Day
		}
	}
	return out
}

// upsertResourcesSQL 批量写入资源并返回每个资源的 ID 与「已有资源的归属部门是否变了」。
//
// 已有的行：属性只在这次的计费日不早于已记录的最新计费日时刷新（重拉旧日子不拿旧属性盖掉新的），空值不覆盖；
// 归属（CMDB 关联、部门、规则）只在这次的规则集版本不低于行上的版本时写入。old 取的是语句开始前的快照。
const upsertResourcesSQL = `
WITH input AS (
  SELECT * FROM unnest($2::uuid[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[], $8::text[], $9::text[], $10::text[],
                       $11::text[], $12::text[], $13::text[], $14::date[], $15::date[])
    AS u(id, service_code, region, resource_id, service_name, resource_name, sub_account, project, tags, ci_id, dept_id, rule_id, first_day, last_day)
), old AS (
  SELECT r.service_code, r.region, r.resource_id, r.dept_id
  FROM cost_resource r JOIN input i ON i.service_code = r.service_code AND i.region = r.region AND i.resource_id = r.resource_id
  WHERE r.account_id = $1
), up AS (
  INSERT INTO cost_resource AS r (id, account_id, service_code, region, resource_id, service_name, resource_name, sub_account, project,
                                  tags, ci_id, dept_id, rule_id, alloc_version, first_day, last_day)
  SELECT i.id, $1, i.service_code, i.region, i.resource_id, i.service_name, i.resource_name, i.sub_account, i.project,
         i.tags::jsonb, NULLIF(i.ci_id, '')::uuid, NULLIF(i.dept_id, '')::uuid, NULLIF(i.rule_id, '')::uuid, $16, i.first_day, i.last_day
  FROM input i
  ON CONFLICT (account_id, service_code, region, resource_id) DO UPDATE SET
    service_name  = CASE WHEN EXCLUDED.last_day >= r.last_day AND EXCLUDED.service_name <> '' THEN EXCLUDED.service_name ELSE r.service_name END,
    resource_name = CASE WHEN EXCLUDED.last_day >= r.last_day AND EXCLUDED.resource_name <> '' THEN EXCLUDED.resource_name ELSE r.resource_name END,
    sub_account   = CASE WHEN EXCLUDED.last_day >= r.last_day AND EXCLUDED.sub_account <> '' THEN EXCLUDED.sub_account ELSE r.sub_account END,
    project       = CASE WHEN EXCLUDED.last_day >= r.last_day AND EXCLUDED.project <> '' THEN EXCLUDED.project ELSE r.project END,
    tags          = CASE WHEN EXCLUDED.last_day >= r.last_day AND EXCLUDED.tags <> '{}'::jsonb THEN EXCLUDED.tags ELSE r.tags END,
    ci_id         = CASE WHEN EXCLUDED.alloc_version >= r.alloc_version THEN EXCLUDED.ci_id ELSE r.ci_id END,
    dept_id       = CASE WHEN EXCLUDED.alloc_version >= r.alloc_version THEN EXCLUDED.dept_id ELSE r.dept_id END,
    rule_id       = CASE WHEN EXCLUDED.alloc_version >= r.alloc_version THEN EXCLUDED.rule_id ELSE r.rule_id END,
    alloc_version = GREATEST(r.alloc_version, EXCLUDED.alloc_version),
    first_day     = LEAST(r.first_day, EXCLUDED.first_day),
    last_day      = GREATEST(r.last_day, EXCLUDED.last_day),
    update_time   = now()
  RETURNING r.id, r.service_code, r.region, r.resource_id, r.dept_id
)
SELECT up.id::text, up.service_code, up.region, up.resource_id,
       (old.service_code IS NOT NULL AND old.dept_id IS DISTINCT FROM up.dept_id)
FROM up LEFT JOIN old ON old.service_code = up.service_code AND old.region = up.region AND old.resource_id = up.resource_id`

// upsertResources 写入一批资源，把 自然键 → 资源 ID 填进 refs；返回有没有已有资源的归属部门变了。
func upsertResources(ctx context.Context, tx pgx.Tx, accountID string, chunk []*mergedResource, allocVersion int64, refs map[biz.ResourceKey]string) (bool, error) {
	n := len(chunk)
	ids := make([]string, n)
	cols := make([][]string, 11)
	for i := range cols {
		cols[i] = make([]string, n)
	}
	first, last := make([]time.Time, n), make([]time.Time, n)
	for i, m := range chunk {
		id, err := idgen.NewID()
		if err != nil {
			return false, err
		}
		d := m.dim
		tags := "{}"
		if len(d.Tags) > 0 {
			bs, err := json.Marshal(d.Tags)
			if err != nil {
				return false, fmt.Errorf("encode resource tags: %w", err)
			}
			tags = string(bs)
		}
		ci := ""
		if d.CI != nil {
			ci = d.CI.ID
		}
		ids[i] = id
		for j, v := range []string{d.ServiceCode, d.Region, d.ResourceID, d.ServiceName, d.ResourceName, d.SubAccount, d.Project, tags, ci, d.DeptID, d.RuleID} {
			cols[j][i] = v
		}
		first[i], last[i] = m.first, m.last
	}
	rows, err := tx.Query(ctx, upsertResourcesSQL, accountID, ids,
		cols[0], cols[1], cols[2], cols[3], cols[4], cols[5], cols[6], cols[7], cols[8], cols[9], cols[10], first, last, allocVersion)
	if err != nil {
		return false, fmt.Errorf("upsert cost resources: %w", err)
	}
	defer rows.Close()
	moved := false
	for rows.Next() {
		var (
			id      string
			key     biz.ResourceKey
			changed bool
		)
		if err := rows.Scan(&id, &key.ServiceCode, &key.Region, &key.ResourceID, &changed); err != nil {
			return false, fmt.Errorf("scan cost resource: %w", err)
		}
		refs[key] = id
		moved = moved || changed
	}
	return moved, rows.Err()
}

// insertLines 批量写入一批明细。
func insertLines(ctx context.Context, tx pgx.Tx, accountID string, days []time.Time, refs []string, charge, pricing []int16, billed, list []int64, items []int32) error {
	if _, err := tx.Exec(ctx,
		`INSERT INTO cost_line (account_id, billing_day, resource_ref, charge_category, pricing_category, billed_cost, list_cost, item_count)
		 SELECT $1, u.day, u.ref, u.charge, u.pricing, u.billed * 0.000001, u.list * 0.000001, u.items
		 FROM unnest($2::date[], $3::uuid[], $4::smallint[], $5::smallint[], $6::bigint[], $7::bigint[], $8::int[])
		   AS u(day, ref, charge, pricing, billed, list, items)`,
		accountID, days, refs, charge, pricing, billed, list, items); err != nil {
		return fmt.Errorf("insert cost lines: %w", err)
	}
	return nil
}

// rebuildDaily 按现在的明细与资源归属重建一个账号 [from, to] 的按天汇总（调用方已持有账号锁）。共享资源的费用按
// 规则的占比拆给各部门（share.go）；拆出来的金额各自按 6 位小数入库，几个部门之和与资源原额之间可能有微单位级的舍入差。
func rebuildDaily(ctx context.Context, tx pgx.Tx, accountID, currency string, from, to time.Time) error {
	if _, err := tx.Exec(ctx, `DELETE FROM cost_daily WHERE account_id = $1 AND billing_day BETWEEN $2::date AND $3::date`,
		accountID, from, to); err != nil {
		return fmt.Errorf("clear cost daily: %w", err)
	}
	shared, err := sharedRulesExist(ctx, tx)
	if err != nil {
		return err
	}
	ctes, join := "", shareJoinNone
	if shared {
		ctes, join = shareCTEs("l.account_id = $1", "a.id = $1", "$2", "$3"), shareJoinLive
	}
	if _, err := tx.Exec(ctx,
		withCTEs(ctes)+`INSERT INTO cost_daily (billing_day, account_id, service_code, region, project, dept_key, charge_category, pricing_category,
		                         currency, service_name, billed_cost, list_cost)
		 SELECT l.billing_day, l.account_id, r.service_code, r.region, r.project, COALESCE(sh.dept_id, r.dept_id, $5::uuid),
		        l.charge_category, l.pricing_category, $4, max(r.service_name),
		        sum(l.billed_cost * COALESCE(sh.frac, 1)), sum(l.list_cost * COALESCE(sh.frac, 1))
		 FROM cost_line l JOIN cost_resource r ON r.id = l.resource_ref`+join+`
		 WHERE l.account_id = $1 AND l.billing_day BETWEEN $2::date AND $3::date
		 GROUP BY l.billing_day, l.account_id, r.service_code, r.region, r.project, COALESCE(sh.dept_id, r.dept_id, $5::uuid),
		          l.charge_category, l.pricing_category`,
		accountID, from, to, currency, biz.UnallocatedKey); err != nil {
		return fmt.Errorf("rebuild cost daily: %w", err)
	}
	return nil
}

// lockAccount 取账号的事务级建议锁并确认账号还在；返回账号的币种。
func lockAccount(ctx context.Context, tx pgx.Tx, accountID string) (string, error) {
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", dbx.LockID(accountLock(accountID))); err != nil {
		return "", fmt.Errorf("lock cost account: %w", err)
	}
	var currency string
	err := tx.QueryRow(ctx, "SELECT currency FROM cost_account WHERE id = $1 AND delete_time IS NULL", accountID).Scan(&currency)
	if err != nil {
		return "", dbx.OrNotFoundf(err, biz.ErrNotFound, "get cost account")
	}
	return currency, nil
}

// ReplaceDays implements biz.BillRepo.
func (r *billRepo) ReplaceDays(ctx context.Context, a *biz.Account, bills []*biz.DayBill, allocVersion int64) error {
	if len(bills) == 0 {
		return nil
	}
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		currency, err := lockAccount(ctx, tx, a.ID)
		if err != nil {
			return err
		}
		// 共享锁挡住规则集版本的推进直到本事务提交：版本升上去之后才提交的入库，一定是按新规则算的。
		// 同一把锁也挡住账期的锁定：核对过没锁的月份，在本事务提交之前不会被锁上。
		version, err := shareAllocState(ctx, tx)
		if err != nil {
			return err
		}
		if version != allocVersion {
			return biz.ErrStaleRules
		}
		days := make([]time.Time, len(bills))
		counts := make([]int32, len(bills))
		for i, b := range bills {
			days[i], counts[i] = b.Day, int32(min(len(b.Lines), 1<<31-1))
		}
		locked, err := lockedMonthsOf(ctx, tx, days)
		if err != nil {
			return err
		}
		if len(locked) > 0 {
			return biz.LockedError(locked)
		}

		merged := mergeResources(bills)
		refs := make(map[biz.ResourceKey]string, len(merged))
		moved := false
		for chunk := range slices.Chunk(merged, resourceChunk) {
			changed, err := upsertResources(ctx, tx, a.ID, chunk, allocVersion, refs)
			if err != nil {
				return err
			}
			moved = moved || changed
		}

		if _, err := tx.Exec(ctx, "DELETE FROM cost_line WHERE account_id = $1 AND billing_day = ANY($2::date[])", a.ID, days); err != nil {
			return fmt.Errorf("clear cost lines: %w", err)
		}
		var (
			lineDays        = make([]time.Time, 0, lineChunk)
			lineRefs        = make([]string, 0, lineChunk)
			charge, pricing = make([]int16, 0, lineChunk), make([]int16, 0, lineChunk)
			billed, list    = make([]int64, 0, lineChunk), make([]int64, 0, lineChunk)
			items           = make([]int32, 0, lineChunk)
		)
		flush := func() error {
			if len(lineDays) == 0 {
				return nil
			}
			err := insertLines(ctx, tx, a.ID, lineDays, lineRefs, charge, pricing, billed, list, items)
			lineDays, lineRefs, charge, pricing, billed, list, items = lineDays[:0], lineRefs[:0], charge[:0], pricing[:0], billed[:0], list[:0], items[:0]
			return err
		}
		for _, b := range bills {
			for _, l := range b.Lines {
				ref, ok := refs[l.ResourceKey]
				if !ok {
					return fmt.Errorf("cost line references an unknown resource %q", l.ResourceID)
				}
				lineDays, lineRefs = append(lineDays, b.Day), append(lineRefs, ref)
				charge, pricing = append(charge, l.Charge), append(pricing, l.Pricing)
				billed, list, items = append(billed, int64(l.Billed)), append(list, int64(l.List)), append(items, l.Items)
				if len(lineDays) == lineChunk {
					if err := flush(); err != nil {
						return err
					}
				}
			}
		}
		if err := flush(); err != nil {
			return err
		}

		// 这些天按新明细重建汇总。计费日可能不连续（文件导入），逐段连续的日子重建。有按直接成本比例分的规则时，
		// 一天的明细会改变整月的占比：按整月重建（这些月份上面已确认没锁定）。
		spans := daySpans(days)
		if proportional, err := proportionalRulesExist(ctx, tx); err != nil {
			return err
		} else if proportional {
			spans = monthSpans(days)
		}
		for _, span := range spans {
			if err := rebuildDaily(ctx, tx, a.ID, currency, span[0], span[1]); err != nil {
				return err
			}
		}
		// 记下这些天已经成功入库（没有费用的日子也记）：缺口检测据此判断哪些日子还没拉到。
		if _, err := tx.Exec(ctx,
			`INSERT INTO cost_day_state (account_id, billing_day, line_count)
			 SELECT $1, u.day, u.n FROM unnest($2::date[], $3::int[]) AS u(day, n)
			 ON CONFLICT (account_id, billing_day) DO UPDATE SET line_count = EXCLUDED.line_count, sync_time = now()`,
			a.ID, days, counts); err != nil {
			return fmt.Errorf("record cost day state: %w", err)
		}
		// 已有资源的归属部门变了（它在 CMDB 里的属性变了）：它别的日子的汇总也要按新归属重算，交给后台整体重建。
		if _, err := tx.Exec(ctx,
			`UPDATE cost_account SET last_bill_day = GREATEST(COALESCE(last_bill_day, $2::date), $2::date),
			   alloc_seq = alloc_seq + $3::int WHERE id = $1`, a.ID, days[len(days)-1], boolInt(moved)); err != nil {
			return fmt.Errorf("refresh cost account bill day: %w", err)
		}
		return nil
	})
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// monthSpans 把升序的计费日所在的月份各作为一个区间 [月初, 月末]（去重）。
func monthSpans(days []time.Time) [][2]time.Time {
	var out [][2]time.Time
	for _, d := range days {
		m := biz.MonthStart(d)
		if n := len(out); n > 0 && out[n-1][0].Equal(m) {
			continue
		}
		out = append(out, [2]time.Time{m, m.AddDate(0, 1, -1)})
	}
	return out
}

// daySpans 把升序的计费日切成连续的区间 [from, to]。
func daySpans(days []time.Time) [][2]time.Time {
	var out [][2]time.Time
	for _, d := range days {
		if n := len(out); n > 0 && out[n-1][1].AddDate(0, 0, 1).Equal(d) {
			out[n-1][1] = d
			continue
		}
		out = append(out, [2]time.Time{d, d})
	}
	return out
}

// LineTotal implements biz.BillRepo：汇总表与明细同事务维护，合计相同，查汇总更省。
func (r *billRepo) LineTotal(ctx context.Context, accountID string, from, to time.Time) (biz.Amount, error) {
	var total int64
	err := r.data.Pool.QueryRow(ctx,
		`SELECT (COALESCE(sum(billed_cost), 0) * 1000000)::bigint FROM cost_daily
		 WHERE account_id = $1 AND billing_day BETWEEN $2::date AND $3::date`, accountID, from, to).Scan(&total)
	if err != nil {
		return 0, fmt.Errorf("sum cost lines: %w", err)
	}
	return biz.Amount(total), nil
}

// MonthsToCheck implements biz.BillRepo.
func (r *billRepo) MonthsToCheck(ctx context.Context, tz string, closeDay, limit int) ([]biz.MonthRef, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT a.id::text, m.month::date
		 FROM cost_account a
		 CROSS JOIN LATERAL generate_series(
		   date_trunc('month', a.sync_from + interval '1 month' - interval '1 day'),
		   date_trunc('month', ((now() AT TIME ZONE $1)::date - $2::int)::timestamp) - interval '1 month',
		   interval '1 month') AS m(month)
		 LEFT JOIN cost_month_check c ON c.account_id = a.id AND c.billing_month = m.month::date
		 WHERE a.delete_time IS NULL AND a.enabled AND a.provider <> 'file' AND a.credential IS NOT NULL
		   AND NOT EXISTS (SELECT 1 FROM cost_sync_task t WHERE t.account_id = a.id AND t.status = 1
		                     AND t.billing_day >= m.month::date AND t.billing_day < (m.month + interval '1 month')::date)
		   AND (c.account_id IS NULL
		        OR (c.status = 3 AND c.check_time < now() - interval '1 day')
		        OR EXISTS (SELECT 1 FROM cost_sync_task t WHERE t.account_id = a.id AND t.status = 2
		                     AND t.billing_day >= m.month::date AND t.billing_day < (m.month + interval '1 month')::date
		                     AND t.done_time > c.check_time))
		 ORDER BY m.month DESC, a.id LIMIT $3`, tz, closeDay, limit)
	if err != nil {
		return nil, fmt.Errorf("list cost months to check: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (biz.MonthRef, error) {
		var m biz.MonthRef
		return m, row.Scan(&m.AccountID, &m.Month)
	})
	if err != nil {
		return nil, fmt.Errorf("scan cost month: %w", err)
	}
	return out, nil
}

// SaveMonthCheck implements biz.BillRepo（按主键覆盖：重复核对同一个月只留最新结果）。
func (r *billRepo) SaveMonthCheck(ctx context.Context, c *biz.MonthCheck) error {
	var provider any
	if c.ProviderTotal != nil {
		provider = int64(*c.ProviderTotal)
	}
	_, err := r.data.Pool.Exec(ctx,
		`INSERT INTO cost_month_check (account_id, billing_month, provider_total, line_total, status, message, check_time)
		 SELECT a.id, $2::date, $3`+microToNumeric+`, $4`+microToNumeric+`, $5, $6, now()
		 FROM cost_account a WHERE a.id = $1 AND a.delete_time IS NULL
		 ON CONFLICT (account_id, billing_month) DO UPDATE SET provider_total = EXCLUDED.provider_total,
		   line_total = EXCLUDED.line_total, status = EXCLUDED.status, message = EXCLUDED.message, check_time = now()`,
		c.AccountID, c.Month, provider, int64(c.LineTotal), c.Status, c.Message)
	if err != nil {
		return fmt.Errorf("save cost month check: %w", err)
	}
	return nil
}

// ListMonthChecks implements biz.BillRepo.
func (r *billRepo) ListMonthChecks(ctx context.Context, accountID string, limit int) ([]*biz.MonthCheck, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT account_id::text, billing_month, (provider_total * 1000000)::bigint, (line_total * 1000000)::bigint, status, message, check_time
		 FROM cost_month_check WHERE account_id = $1 ORDER BY billing_month DESC LIMIT $2`, accountID, limit)
	if err != nil {
		return nil, fmt.Errorf("list cost month checks: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*biz.MonthCheck, error) {
		var (
			c        biz.MonthCheck
			provider *int64
			line     int64
			status   int16
		)
		if err := row.Scan(&c.AccountID, &c.Month, &provider, &line, &status, &c.Message, &c.CheckTime); err != nil {
			return nil, err
		}
		c.LineTotal, c.Status = biz.Amount(line), int32(status)
		if provider != nil {
			v := biz.Amount(*provider)
			c.ProviderTotal = &v
		}
		return &c, nil
	})
	if err != nil {
		return nil, fmt.Errorf("scan cost month check: %w", err)
	}
	return out, nil
}
