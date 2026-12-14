package data

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// rowQuerier 单行查询（*pgxpool.Pool 与 pgx.Tx 都满足）。
type rowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// 共享成本（迁移 0172）：share_mode = 1 的规则把资源的费用按固定权重分给几个部门，share_mode = 2 按这些部门在同一账号、
// 同一账单月份里的直接成本（单一归属资源的费用）比例分；分到的金额 = 明细金额 × 占比。这里是把占比解析出来的 SQL 片段，
// 按天汇总重建、资源成本、CMDB 资源成本与账期锁定快照共用，各处分到的数字才一致。
//
// 没有共享规则时（绝大多数部署）不拼这些片段：主查询的结构不变，只多一个恒空的 LATERAL（见 shareJoinNone）。

// shareCTEs 解析占比的三段 CTE（调用方拼进 WITH，见 withCTEs）：
//   - rule_share：固定比例规则各部门的占比（权重归一化）；
//   - direct：候选账号各账单月份里各部门的直接成本（负数按 0）；
//   - prop_share：按比例规则在各（账号, 月份）里各部门的占比；该月候选部门都没有直接成本时平均分。
//
// lineAccount 限定 direct 里明细账号的条件（别名 l，如 "l.account_id = $1"），accountFilter 限定枚举月份的账号（别名 a），
// from / to 是日期占位符（范围按整月对齐）。
func shareCTEs(lineAccount, accountFilter, from, to string) string {
	return `rule_share AS (
	  SELECT ar.id AS rule_id, (s->>'dept_id')::uuid AS dept_id,
	         (s->>'weight')::numeric / sum((s->>'weight')::numeric) OVER (PARTITION BY ar.id) AS frac
	  FROM cost_alloc_rule ar CROSS JOIN LATERAL jsonb_array_elements(ar.shares) s
	  WHERE ar.share_mode = 1 AND ar.delete_time IS NULL
	), direct AS (
	  SELECT l.account_id, date_trunc('month', l.billing_day::timestamp)::date AS m, r.dept_id, GREATEST(sum(l.billed_cost), 0) AS amount
	  FROM cost_line l JOIN cost_resource r ON r.id = l.resource_ref
	  WHERE ` + lineAccount + ` AND r.dept_id IS NOT NULL
	    AND l.billing_day BETWEEN date_trunc('month', ` + from + `::date::timestamp)::date
	                          AND (date_trunc('month', ` + to + `::date::timestamp) + interval '1 month - 1 day')::date
	  GROUP BY 1, 2, 3
	), prop_share AS (
	  SELECT ar.id AS rule_id, am.account_id, am.m, (s->>'dept_id')::uuid AS dept_id,
	         CASE WHEN sum(COALESCE(d.amount, 0)) OVER (PARTITION BY ar.id, am.account_id, am.m) > 0
	              THEN COALESCE(d.amount, 0) / sum(COALESCE(d.amount, 0)) OVER (PARTITION BY ar.id, am.account_id, am.m)
	              ELSE 1::numeric / count(*) OVER (PARTITION BY ar.id, am.account_id, am.m) END AS frac
	  FROM cost_alloc_rule ar
	  CROSS JOIN LATERAL jsonb_array_elements(ar.shares) s
	  CROSS JOIN (SELECT a.id AS account_id, g.m::date AS m FROM cost_account a
	              CROSS JOIN generate_series(date_trunc('month', ` + from + `::date::timestamp),
	                                         date_trunc('month', ` + to + `::date::timestamp), interval '1 month') AS g(m)
	              WHERE ` + accountFilter + `) am
	  LEFT JOIN direct d ON d.account_id = am.account_id AND d.m = am.m AND d.dept_id = (s->>'dept_id')::uuid
	  WHERE ar.share_mode = 2 AND ar.delete_time IS NULL
	)`
}

// shareJoinLive 对（明细 l、资源 r）按现在的规则展开共享占比：共享资源出一行一个部门，非共享资源不出行
// （LEFT JOIN … ON true 之后 sh 为空，调用方用 COALESCE(sh.dept_id, …) / COALESCE(sh.frac, 1)）。
const shareJoinLive = ` LEFT JOIN LATERAL (
	  SELECT fs.dept_id, fs.frac FROM rule_share fs WHERE r.dept_id IS NULL AND fs.rule_id = r.rule_id
	  UNION ALL
	  SELECT ps.dept_id, ps.frac FROM prop_share ps
	  WHERE r.dept_id IS NULL AND ps.rule_id = r.rule_id AND ps.account_id = l.account_id
	    AND ps.m = date_trunc('month', l.billing_day::timestamp)::date
	) sh ON true`

// shareJoinEff 同 shareJoinLive，但已锁定的月份（lineAllocJoin 的 k / pa 别名）用锁定时快照的占比。
const shareJoinEff = ` LEFT JOIN LATERAL (
	  SELECT x.dept_id, x.frac FROM jsonb_to_recordset(COALESCE(pa.shares, '[]'::jsonb)) AS x(dept_id uuid, frac numeric)
	  WHERE k.billing_month IS NOT NULL
	  UNION ALL
	  SELECT fs.dept_id, fs.frac FROM rule_share fs WHERE k.billing_month IS NULL AND r.dept_id IS NULL AND fs.rule_id = r.rule_id
	  UNION ALL
	  SELECT ps.dept_id, ps.frac FROM prop_share ps
	  WHERE k.billing_month IS NULL AND r.dept_id IS NULL AND ps.rule_id = r.rule_id AND ps.account_id = l.account_id
	    AND ps.m = date_trunc('month', l.billing_day::timestamp)::date
	) sh ON true`

// shareJoinNone 没有共享规则时的占位：恒为空的 LATERAL，让主查询的 sh 引用照常成立。
const shareJoinNone = ` LEFT JOIN LATERAL (SELECT NULL::uuid AS dept_id, NULL::numeric AS frac WHERE false) sh ON true`

// 生效归属（含共享）与占比：共享资源取展开的部门，否则取 effDept；非共享资源占比 1。
const (
	effDeptShared = `COALESCE(sh.dept_id, ` + effDept + `)`
	shareFrac     = `COALESCE(sh.frac, 1)`
)

// sharedRulesExist 报告现在有没有共享规则（没有就走不带 CTE 的快路径）。
func sharedRulesExist(ctx context.Context, db rowQuerier) (bool, error) {
	var ok bool
	if err := db.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM cost_alloc_rule WHERE share_mode <> 0 AND delete_time IS NULL)").Scan(&ok); err != nil {
		return false, fmt.Errorf("check shared cost rules: %w", err)
	}
	return ok, nil
}

// proportionalRulesExist 报告有没有按直接成本比例分的规则：有的话一个月里任何一天的入库都会改变整月的占比，
// 汇总要按整月重建。
func proportionalRulesExist(ctx context.Context, db rowQuerier) (bool, error) {
	var ok bool
	if err := db.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM cost_alloc_rule WHERE share_mode = 2 AND delete_time IS NULL)").Scan(&ok); err != nil {
		return false, fmt.Errorf("check proportional cost rules: %w", err)
	}
	return ok, nil
}

// withCTEs 把非空的 CTE 片段拼成 WITH 子句（都为空时返回空串）。
func withCTEs(parts ...string) string {
	out := ""
	for _, p := range parts {
		if p == "" {
			continue
		}
		if out == "" {
			out = "WITH " + p
		} else {
			out += ", " + p
		}
	}
	if out != "" {
		out += " "
	}
	return out
}
