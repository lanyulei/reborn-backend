//go:build integration

package data

import (
	"context"
	"errors"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
)

// deptAmounts 按部门分组的金额（键是部门 ID；未分摊用 biz.KeyUnallocated）。
func deptAmounts(t *testing.T, e *costEnv, ctx context.Context, day time.Time, accountID string) map[string]biz.Amount {
	t.Helper()
	bd, err := e.reports.Breakdown(ctx, e.admin, day, day, biz.DimDept, 0, biz.Filter{Accounts: []string{accountID}})
	if err != nil {
		t.Fatalf("Breakdown(dept) error = %v", err)
	}
	out := make(map[string]biz.Amount, len(bd.Items))
	for _, it := range bd.Items {
		out[it.Key] = it.Amount
	}
	return out
}

// 共享成本：固定比例、按直接成本比例、改占比后的重算、锁定月份的占比快照、部门范围裁剪。
// 每天的明细：i-1 = 10（两条计费项）、rm-2 = 5、support = 1。
func TestIntegration_CostSharedAllocation(t *testing.T) {
	e := newCostEnv(t)
	ctx := context.Background()
	suffix := itID(t)[24:]
	yesterday, err := e.syncRepo.Yesterday(ctx, biz.BillingTimezone)
	if err != nil {
		t.Fatal(err)
	}
	prevMonth := biz.MonthStart(yesterday.AddDate(0, 0, 1)).AddDate(0, -1, 0)
	acct, err := e.accounts.Create(ctx, e.admin, &biz.Account{Name: "it-shared-" + suffix, Provider: biz.ProviderAliyun, AccessKeyID: "k", Enabled: true, SyncFrom: prevMonth}, "it-secret")
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	t.Cleanup(func() { e.purge(acct.ID) })
	t.Cleanup(func() {
		_, _ = e.d.Pool.Exec(ctx, "DELETE FROM cost_period_lock WHERE billing_month = $1", prevMonth)
		_, _ = e.d.Pool.Exec(ctx, "DELETE FROM cost_alloc_rule WHERE name LIKE $1", "it-sh-%-"+suffix)
	})
	e.drain(ctx)

	deptA, deptB, deptC := itID(t), itID(t), itID(t)
	e.depts.add(deptA, "A-"+suffix)
	e.depts.add(deptB, "B-"+suffix)
	e.depts.add(deptC, "C-"+suffix)
	// 校验：共享规则要 2 个以上部门、部门不重复、固定比例要权重、不能同时填单一部门。
	for name, bad := range map[string]*biz.AllocRule{
		"one share":   {ShareMode: biz.ShareFixed, Shares: []biz.Share{{DeptID: deptB, Weight: 1}}},
		"dup dept":    {ShareMode: biz.ShareFixed, Shares: []biz.Share{{DeptID: deptB, Weight: 1}, {DeptID: deptB, Weight: 1}}},
		"no weight":   {ShareMode: biz.ShareFixed, Shares: []biz.Share{{DeptID: deptB}, {DeptID: deptC, Weight: 1}}},
		"with dept":   {ShareMode: biz.ShareProportional, DeptID: deptA, Shares: []biz.Share{{DeptID: deptB}, {DeptID: deptC}}},
		"single+shrs": {ShareMode: biz.ShareSingle, DeptID: deptA, Shares: []biz.Share{{DeptID: deptB}, {DeptID: deptC}}},
		"unknown":     {ShareMode: biz.ShareFixed, Shares: []biz.Share{{DeptID: deptB, Weight: 1}, {DeptID: itID(t), Weight: 1}}},
	} {
		bad.Name, bad.Priority, bad.Enabled = "it-sh-bad-"+suffix, 1, true
		bad.Conditions = []biz.Condition{{Field: biz.FieldService, Op: biz.OpIn, Values: []string{"rds"}}}
		if _, err := e.alloc.Create(ctx, e.admin, bad); !errors.Is(err, biz.ErrInvalidArgument) {
			t.Errorf("Create(%s): error = %v, want ErrInvalidArgument", name, err)
		}
	}

	direct, err := e.alloc.Create(ctx, e.admin, &biz.AllocRule{
		Name: "it-sh-direct-" + suffix, Priority: 1, Enabled: true, DeptID: deptA,
		Conditions: []biz.Condition{{Field: biz.FieldAccount, Op: biz.OpIn, Values: []string{acct.ID}}, {Field: biz.FieldResourceID, Op: biz.OpIn, Values: []string{"i-1"}}},
	})
	if err != nil {
		t.Fatalf("Create(direct) error = %v", err)
	}
	shared, err := e.alloc.Create(ctx, e.admin, &biz.AllocRule{
		Name: "it-sh-shared-" + suffix, Priority: 5, Enabled: true, ShareMode: biz.ShareFixed,
		Shares:     []biz.Share{{DeptID: deptB, Weight: 3}, {DeptID: deptC, Weight: 1}},
		Conditions: []biz.Condition{{Field: biz.FieldAccount, Op: biz.OpIn, Values: []string{acct.ID}}, {Field: biz.FieldService, Op: biz.OpIn, Values: []string{"rds"}}},
	})
	if err != nil {
		t.Fatalf("Create(shared) error = %v", err)
	}
	if shared.DeptID != "" || len(shared.Shares) != 2 || shared.Shares[0].DeptName != "B-"+suffix {
		t.Errorf("created shared rule = %+v", shared)
	}
	if _, err := e.alloc.Reallocate(ctx); err != nil {
		t.Fatal(err)
	}
	// 固定比例 3:1：rm-2 的 5 块拆成 3.75 / 1.25；support 没人要，仍是未分摊。
	got := deptAmounts(t, e, ctx, yesterday, acct.ID)
	if got[deptA] != units(10) || got[deptB] != biz.Amount(3_750_000) || got[deptC] != biz.Amount(1_250_000) || got[biz.KeyUnallocated] != units(1) {
		t.Fatalf("fixed 3:1 by department = %v", got)
	}
	if n := e.scalar(ctx, "SELECT count(*) FROM cost_resource WHERE account_id = $1 AND dept_id IS NULL AND rule_id IS NULL", acct.ID); n != 1 {
		t.Errorf("unallocated resources = %d, want 1 (support only; shared resources are allocated)", n)
	}
	if ua, err := e.reports.Unallocated(ctx, e.admin, yesterday, yesterday, "CNY", 5); err != nil || ua.Total != units(1) {
		t.Errorf("Unallocated() = %+v, %v; want 1.00 (support)", ua, err)
	}
	// 资源成本：共享资源按部门各占一行；按部门筛选只见分到的部分；部门范围的人只看到自己部门的那份。
	if _, rows, total, err := e.reports.Resources(ctx, e.admin, yesterday, yesterday, biz.Filter{Accounts: []string{acct.ID}}, "", 1, 10); err != nil || total != 4 || len(rows) != 4 {
		t.Errorf("Resources(all) = %d rows / %d, %v; want 4 (i-1, rm-2 x2, support)", len(rows), total, err)
	}
	if _, rows, _, err := e.reports.Resources(ctx, e.admin, yesterday, yesterday, biz.Filter{Accounts: []string{acct.ID}, Depts: []string{deptC}}, "rm-2", 1, 10); err != nil ||
		len(rows) != 1 || rows[0].DeptID != deptC || rows[0].Amount != biz.Amount(1_250_000) || rows[0].RuleID != shared.ID {
		t.Errorf("Resources(dept C) = %+v, %v; want rm-2 at 1.25", rows, err)
	}
	e.depts.visible = []string{deptC}
	if _, rows, _, err := e.reports.Resources(ctx, e.member, yesterday, yesterday, biz.Filter{}, "rm-2", 1, 10); err != nil || len(rows) != 1 || rows[0].Amount != biz.Amount(1_250_000) {
		t.Errorf("Resources(member of C) = %+v, %v; want only C's share", rows, err)
	}
	if ov, err := e.reports.Overview(ctx, e.member, biz.MonthStart(yesterday), "CNY"); err != nil || !ov.Restricted || ov.MonthToDate <= 0 {
		t.Errorf("Overview(member of C) = %+v, %v", ov, err)
	}

	// 改成按直接成本比例分给 A 与 B：A 有直接成本（i-1）、B 没有 → rm-2 全归 A。归属没变只有占比变，Update 要让汇总重建。
	edit := *shared
	edit.ShareMode, edit.Shares = biz.ShareProportional, []biz.Share{{DeptID: deptA}, {DeptID: deptB}}
	if shared, err = e.alloc.Update(ctx, e.admin, &edit); err != nil {
		t.Fatalf("Update(proportional A/B) error = %v", err)
	}
	if _, err := e.alloc.Reallocate(ctx); err != nil {
		t.Fatal(err)
	}
	got = deptAmounts(t, e, ctx, yesterday, acct.ID)
	if got[deptA] != units(15) || got[deptB] != 0 || got[deptC] != 0 {
		t.Fatalf("proportional A/B by department = %v; want A 15", got)
	}
	// B 与 C 都没有直接成本 → 平均分。
	edit = *shared
	edit.Shares = []biz.Share{{DeptID: deptB}, {DeptID: deptC}}
	if shared, err = e.alloc.Update(ctx, e.admin, &edit); err != nil {
		t.Fatalf("Update(proportional B/C) error = %v", err)
	}
	if _, err := e.alloc.Reallocate(ctx); err != nil {
		t.Fatal(err)
	}
	got = deptAmounts(t, e, ctx, yesterday, acct.ID)
	if got[deptB] != biz.Amount(2_500_000) || got[deptC] != biz.Amount(2_500_000) {
		t.Fatalf("proportional B/C by department = %v; want 2.5 each", got)
	}
	// CMDB 资源成本：rm-2 关联到一个 CI，C 的成员看到的是分给 C 的部分。
	ci := itID(t)
	if _, err := e.d.Pool.Exec(ctx, "UPDATE cost_resource SET ci_id = $2 WHERE account_id = $1 AND resource_id = 'rm-2'", acct.ID, ci); err != nil {
		t.Fatal(err)
	}
	thisMonth := biz.MonthStart(yesterday.AddDate(0, 0, 1))
	days := e.scalar(ctx, "SELECT count(DISTINCT billing_day) FROM cost_line WHERE account_id = $1 AND billing_day >= $2", acct.ID, thisMonth)
	if cc, err := e.reports.CICost(ctx, e.member, ci, 1); err != nil || !cc.Linked || cc.Total != biz.Amount(2_500_000)*biz.Amount(days) {
		t.Errorf("CICost(member of C) = %+v, %v; want %d days x 2.5", cc, err, days)
	}

	// 锁定上个月：快照里带着此刻的占比；之后改权重只影响没锁的月份。
	if _, err := e.periods.Lock(ctx, e.admin, prevMonth, "月结"); err != nil {
		t.Fatalf("Lock() error = %v", err)
	}
	var snapshot string
	if err := e.d.Pool.QueryRow(ctx,
		`SELECT pa.shares::text FROM cost_period_alloc pa JOIN cost_resource r ON r.id = pa.resource_ref
		 WHERE pa.billing_month = $1 AND r.account_id = $2 AND r.resource_id = 'rm-2'`, prevMonth, acct.ID).Scan(&snapshot); err != nil {
		t.Fatalf("snapshot of rm-2: %v", err)
	}
	if snapshot == "" || snapshot == "null" {
		t.Errorf("locked snapshot of rm-2 has no shares: %q", snapshot)
	}
	edit = *shared
	edit.ShareMode, edit.Shares = biz.ShareFixed, []biz.Share{{DeptID: deptB, Weight: 1}, {DeptID: deptC, Weight: 4}}
	if _, err = e.alloc.Update(ctx, e.admin, &edit); err != nil {
		t.Fatalf("Update(fixed 1:4) error = %v", err)
	}
	if _, err := e.alloc.Reallocate(ctx); err != nil {
		t.Fatal(err)
	}
	lockedDay := prevMonth.AddDate(0, 0, 10)
	if got = deptAmounts(t, e, ctx, lockedDay, acct.ID); got[deptB] != biz.Amount(2_500_000) || got[deptC] != biz.Amount(2_500_000) {
		t.Errorf("locked day by department = %v; want the snapshot's 2.5 each", got)
	}
	if got = deptAmounts(t, e, ctx, yesterday, acct.ID); got[deptB] != units(1) || got[deptC] != units(4) {
		t.Errorf("unlocked day by department = %v; want 1 / 4", got)
	}
	if _, rows, _, err := e.reports.Resources(ctx, e.admin, lockedDay, lockedDay, biz.Filter{Accounts: []string{acct.ID}, Depts: []string{deptB}}, "rm-2", 1, 10); err != nil ||
		len(rows) != 1 || rows[0].Amount != biz.Amount(2_500_000) {
		t.Errorf("Resources(locked day, dept B) = %+v, %v; want the snapshot's 2.5", rows, err)
	}
	if err := e.alloc.Delete(ctx, e.admin, direct.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := e.alloc.Reallocate(ctx); err != nil {
		t.Fatal(err)
	}
}
