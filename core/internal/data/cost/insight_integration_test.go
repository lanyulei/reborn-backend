//go:build integration

package data

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	"github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 费用异常检测 → 列表与数据范围 → 处理；期间对比；定期报告的计划与发送。
func TestIntegration_CostInsight(t *testing.T) {
	e := newCostEnv(t)
	ctx := context.Background()
	suffix := itID(t)[24:]
	yesterday, err := e.syncRepo.Yesterday(ctx, biz.BillingTimezone)
	if err != nil {
		t.Fatal(err)
	}
	// 可检测的最后一天是前天（today - GapGraceDays）。
	latest := yesterday.AddDate(0, 0, -1)
	spike, drop, gap := latest.AddDate(0, 0, -1), latest.AddDate(0, 0, -5), latest
	syncFrom := latest.AddDate(0, 0, -40)
	e.source.scale[biz.FormatDay(spike)] = 5
	e.source.scale[biz.FormatDay(drop)] = 0
	e.source.failDays = map[string]error{biz.FormatDay(gap): biz.Detail(biz.ErrProviderRejected, "aliyun: boom")}

	acct, err := e.accounts.Create(ctx, e.admin, &biz.Account{Name: "it-insight-" + suffix, Provider: biz.ProviderAliyun, AccessKeyID: "k", Enabled: true, SyncFrom: syncFrom}, "it-secret")
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	deptA := itID(t)
	e.depts.add(deptA, "A-"+suffix)
	e.depts.visible = []string{deptA}
	t.Cleanup(func() {
		e.purge(acct.ID)
		for _, stmt := range []string{
			"DELETE FROM cost_anomaly WHERE (dim = 5 AND dim_key = ANY($1::text[])) OR (dim = 2 AND dim_key IN ('ecs', 'rds', 'support'))",
			"DELETE FROM cost_alloc_rule WHERE name LIKE '%-" + suffix + "' AND $1::text[] IS NOT NULL",
			"DELETE FROM cost_report_plan WHERE name LIKE '%-" + suffix + "' AND $1::text[] IS NOT NULL",
			"UPDATE cost_anomaly_setting SET enabled = true, dims = '{1,2,5}', baseline_days = 28, threshold_percent = 30, min_amount = 100, notify = true, notify_user_ids = '{}', last_detect_day = NULL WHERE $1::text[] IS NOT NULL",
		} {
			if _, err := e.d.Pool.Exec(ctx, stmt, []string{deptA, biz.UnallocatedKey}); err != nil {
				t.Errorf("cleanup: %v", err)
			}
		}
	})
	// ecs 归到部门 A，其余未分摊。
	if _, err := e.alloc.Create(ctx, e.admin, &biz.AllocRule{
		Name: "it-insight-" + suffix, Priority: 10, Enabled: true, DeptID: deptA,
		Conditions: []biz.Condition{{Field: biz.FieldAccount, Op: biz.OpIn, Values: []string{acct.ID}}, {Field: biz.FieldService, Op: biz.OpIn, Values: []string{"ecs"}}},
	}); err != nil {
		t.Fatal(err)
	}
	e.drain(ctx)
	if _, err := e.alloc.Reallocate(ctx); err != nil {
		t.Fatal(err)
	}

	// ---- 异常检测 ----
	setting, err := e.anomaly.Setting(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.d.Pool.Exec(ctx, "UPDATE cost_anomaly_setting SET last_detect_day = NULL"); err != nil {
		t.Fatal(err)
	}
	setting.Enabled, setting.Dims, setting.MinAmount, setting.ThresholdPercent, setting.Notify = true, []int32{biz.DimAccount, biz.DimService, biz.DimDept}, units(10), 30, true
	setting.NotifyUserIDs = []string{e.admin}
	if setting, err = e.anomaly.UpdateSetting(ctx, e.admin, setting); err != nil {
		t.Fatalf("UpdateSetting() error = %v", err)
	}
	if setting.MinAmount != units(10) || setting.Version < 2 {
		t.Errorf("setting after update = %+v", setting)
	}
	before := len(e.notifier.notices)
	n, err := e.anomaly.Detect(ctx)
	if err != nil {
		t.Fatalf("Detect() error = %v", err)
	}
	// 每天的金额：ecs 10 / rds 5 / support 1（单位）。spike 日 ×5：账号 80 vs 16、ecs 50 vs 10、rds 25 vs 5、部门 A 50 vs 10、
	// 未分摊 30 vs 6 → 5 条；drop 日 ×0：账号 0 vs 16、ecs 0 vs 10、部门 A 0 vs 10 → 3 条（rds / 未分摊的差额不足 10）。
	if n != 8 {
		t.Errorf("Detect() = %d anomalies, want 8", n)
	}
	if got, _ := e.anomaly.Setting(ctx); !got.LastDetectDay.Equal(latest.AddDate(0, 0, -1)) {
		t.Errorf("watermark = %s, want %s (the gap day is not complete yet)", biz.FormatDay(got.LastDetectDay), biz.FormatDay(latest.AddDate(0, 0, -1)))
	}
	if got := len(e.notifier.notices) - before; got != 2 {
		t.Errorf("anomaly digests = %d, want 2 (one per day with findings)", got)
	} else {
		last := e.notifier.notices[len(e.notifier.notices)-1]
		p, ok := last.Payload.(events.CostAnomalyDigest)
		if !ok || p.Day != biz.FormatDay(spike) || p.Count != 5 || p.UpCount != 5 || !strings.Contains(p.Summary, "A-"+suffix) ||
			!strings.Contains(p.Summary, "未分摊") || last.DedupKey != "cost.anomaly.digest."+biz.FormatDay(spike) || len(last.Recipients) != 1 {
			t.Errorf("spike digest = %+v (dedup %s, recipients %v)", last.Payload, last.DedupKey, last.Recipients)
		}
	}
	// 再检一遍：水位之后没有新的一天（gap 日还没齐），什么也不写。
	if n, err := e.anomaly.Detect(ctx); err != nil || n != 0 {
		t.Errorf("second Detect() = %d, %v; want 0", n, err)
	}
	// 补上 gap 日后水位推到它；那天是正常的一天，没有新异常。
	e.source.failDays = nil
	if _, err := e.d.Pool.Exec(ctx, "UPDATE cost_sync_task SET done_time = now() - interval '2 days' WHERE account_id = $1 AND status = 3", acct.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := e.accounts.Sync(ctx, acct.ID, gap, gap); err != nil {
		t.Fatal(err)
	}
	e.drain(ctx)
	if n, err := e.anomaly.Detect(ctx); err != nil || n != 0 {
		t.Errorf("Detect() after filling the gap = %d, %v; want 0", n, err)
	}
	if got, _ := e.anomaly.Setting(ctx); !got.LastDetectDay.Equal(latest) {
		t.Errorf("watermark after the gap was filled = %s, want %s", biz.FormatDay(got.LastDetectDay), biz.FormatDay(latest))
	}

	// 列表：管理员看全部；普通成员只看部门 A 的部门维度异常，按账号维度查被拒。
	list, total, open, restricted, _, err := e.anomaly.List(ctx, e.admin, 0, 0, drop, spike, 1, 50)
	if err != nil || total != 8 || open != 8 || restricted || len(list) != 8 {
		t.Fatalf("List(admin) = %d items total %d open %d restricted %v, %v", len(list), total, open, restricted, err)
	}
	if list[0].BillingDay != spike || list[0].Dim != biz.DimAccount || list[0].Name != acct.Name || list[0].Direction != biz.AnomalyUp ||
		list[0].Actual != units(80) || list[0].Expected != units(16) || list[0].DeviationPercent != 400 {
		t.Errorf("first anomaly = %+v, want the account spike (80 vs 16, +400%%)", list[0])
	}
	var deptUp, unallocatedUp string
	for _, a := range list {
		if a.Dim == biz.DimDept && a.BillingDay.Equal(spike) {
			switch a.Key {
			case deptA:
				deptUp = a.ID
				if a.Name != "A-"+suffix {
					t.Errorf("dept anomaly name = %q", a.Name)
				}
			case biz.UnallocatedKey:
				unallocatedUp = a.ID
			}
		}
	}
	if deptUp == "" || unallocatedUp == "" {
		t.Fatalf("dept anomalies not found in %+v", list)
	}
	memberList, memberTotal, _, memberRestricted, _, err := e.anomaly.List(ctx, e.member, 0, 0, drop, spike, 1, 50)
	if err != nil || memberTotal != 2 || !memberRestricted || len(memberList) != 2 {
		t.Errorf("List(member) = %d items total %d restricted %v, %v; want the 2 dept-A anomalies", len(memberList), memberTotal, memberRestricted, err)
	}
	if _, _, _, _, _, err := e.anomaly.List(ctx, e.member, 0, biz.DimAccount, drop, spike, 1, 50); !errors.Is(err, biz.ErrForbidden) {
		t.Errorf("List(member, account dim) error = %v, want ErrForbidden", err)
	}
	// 处理：成员能处理自己部门的，处理不了未分摊的；处理后待处理数减一；重新打开又回来。
	if err := e.anomaly.SetHandled(ctx, e.member, deptUp, true, "扩容"); err != nil {
		t.Errorf("SetHandled(member, own dept) error = %v", err)
	}
	if err := e.anomaly.SetHandled(ctx, e.member, unallocatedUp, true, "x"); !errors.Is(err, biz.ErrForbidden) {
		t.Errorf("SetHandled(member, unallocated) error = %v, want ErrForbidden", err)
	}
	if _, _, open, _, _, err = e.anomaly.List(ctx, e.admin, biz.AnomalyHandled, 0, drop, spike, 1, 50); err != nil || open != 7 {
		t.Errorf("open after handling one = %d, %v; want 7", open, err)
	}
	if got, _ := e.anomalyRepo.Get(ctx, deptUp); got.Status != biz.AnomalyHandled || got.HandleNote != "扩容" || got.HandleTime == nil {
		t.Errorf("handled anomaly = %+v", got)
	}
	if err := e.anomaly.SetHandled(ctx, e.admin, deptUp, false, ""); err != nil {
		t.Errorf("reopen error = %v", err)
	}
	if got, _ := e.anomalyRepo.Get(ctx, deptUp); got.Status != biz.AnomalyOpen || got.HandleNote != "" {
		t.Errorf("reopened anomaly = %+v", got)
	}
	// 概览里的异常数按月、按范围。
	month := biz.MonthStart(spike)
	want := e.scalar(ctx, "SELECT count(*) FROM cost_anomaly WHERE status = 1 AND billing_day BETWEEN $1 AND $2 AND (dim_key IN ($3::text, $4::text, $5::text) OR dim = 2)",
		month, month.AddDate(0, 1, -1), acct.ID, deptA, biz.UnallocatedKey)
	if ov, err := e.reports.Overview(ctx, e.admin, month, ""); err != nil || ov.Anomalies != want {
		t.Errorf("Overview(admin).Anomalies = %d, %v; want %d", ov.Anomalies, err, want)
	}
	wantMember := e.scalar(ctx, "SELECT count(*) FROM cost_anomaly WHERE status = 1 AND billing_day BETWEEN $1 AND $2 AND dim = 5 AND dim_key = $3::text",
		month, month.AddDate(0, 1, -1), deptA)
	if ov, err := e.reports.Overview(ctx, e.member, month, ""); err != nil || ov.Anomalies != wantMember {
		t.Errorf("Overview(member).Anomalies = %d, %v; want %d", ov.Anomalies, err, wantMember)
	}

	// ---- 期间对比 ----
	start, end := spike.AddDate(0, 0, -6), spike
	cmpr, err := e.reports.Compare(ctx, e.admin, start, end, biz.DimService, biz.ComparePrevious, 1, biz.Filter{Accounts: []string{acct.ID}})
	if err != nil {
		t.Fatalf("Compare() error = %v", err)
	}
	q := biz.Query{Start: start, End: end, Currency: "CNY", Metric: biz.MetricBilled, Accounts: []string{acct.ID}}
	reportRepo := NewReportRepo(e.d)
	total7, _ := reportRepo.Sum(ctx, q)
	prev := q
	prev.Start, prev.End = start.AddDate(0, 0, -7), start.AddDate(0, 0, -1)
	base7, _ := reportRepo.Sum(ctx, prev)
	if cmpr.Total != total7 || cmpr.BaseTotal != base7 || !cmpr.BaseStart.Equal(prev.Start) || !cmpr.BaseEnd.Equal(prev.End) {
		t.Errorf("Compare totals = %s / %s [%s, %s], want %s / %s [%s, %s]", cmpr.Total, cmpr.BaseTotal, biz.FormatDay(cmpr.BaseStart), biz.FormatDay(cmpr.BaseEnd),
			total7, base7, biz.FormatDay(prev.Start), biz.FormatDay(prev.End))
	}
	// limit 1：变化最大的是 ecs（spike 日 +40、drop 日 -10），其余并成「其它」，各项之和恒等于合计。
	if len(cmpr.Items) != 2 || cmpr.Items[0].Key != "ecs" || cmpr.Items[0].Name != "云服务器" || cmpr.Items[1].Key != biz.KeyOther {
		t.Fatalf("Compare items = %+v", cmpr.Items)
	}
	if cmpr.Items[0].Amount-cmpr.Items[0].Base != units(30) || cmpr.Items[0].Amount+cmpr.Items[1].Amount != cmpr.Total || cmpr.Items[0].Base+cmpr.Items[1].Base != cmpr.BaseTotal {
		t.Errorf("Compare items = %+v (total %s / %s)", cmpr.Items, cmpr.Total, cmpr.BaseTotal)
	}
	// 上月同期：起止各往前一个月。
	lm, err := e.reports.Compare(ctx, e.admin, start, end, biz.DimService, biz.CompareLastMonth, 0, biz.Filter{Accounts: []string{acct.ID}})
	if err != nil || !lm.BaseStart.Equal(start.AddDate(0, -1, 0)) && start.Day() <= 28 {
		t.Errorf("Compare(last month) base = [%s, %s], %v", biz.FormatDay(lm.BaseStart), biz.FormatDay(lm.BaseEnd), err)
	}
	if _, err := e.reports.Compare(ctx, e.member, start, end, biz.DimAccount, 0, 0, biz.Filter{}); !errors.Is(err, biz.ErrForbidden) {
		t.Errorf("Compare(member, account dim) error = %v, want ErrForbidden", err)
	}

	// ---- 定期报告 ----
	plan, err := e.digest.Create(ctx, e.admin, &biz.ReportPlan{Name: "it-weekly-" + suffix, Period: biz.ReportWeekly, ScopeKind: biz.ReportScopeAll, Recipients: []string{e.admin}, Enabled: true})
	if err != nil {
		t.Fatalf("Create(plan) error = %v", err)
	}
	if plan.Currency != "CNY" || plan.NextPeriod.IsZero() || plan.NextSendDay.Weekday() != time.Tuesday || plan.NextPeriod.Weekday() != time.Monday {
		t.Errorf("plan = %+v", plan)
	}
	if _, err := e.digest.Create(ctx, e.admin, &biz.ReportPlan{Name: "it-weekly-" + suffix, Period: biz.ReportWeekly, ScopeKind: biz.ReportScopeAll}); !errors.Is(err, biz.ErrNameExists) {
		t.Errorf("duplicate plan name error = %v, want ErrNameExists", err)
	}
	if _, err := e.digest.Create(ctx, e.admin, &biz.ReportPlan{Name: "it-bad-" + suffix, Period: biz.ReportMonthly, ScopeKind: biz.ReportScopeDept, ScopeID: itID(t)}); !errors.Is(err, biz.ErrInvalidArgument) {
		t.Errorf("plan with an unknown dept error = %v, want ErrInvalidArgument", err)
	}
	before = len(e.notifier.notices)
	period, text, err := e.digest.SendNow(ctx, e.admin, plan.ID)
	if err != nil {
		t.Fatalf("SendNow() error = %v", err)
	}
	if period.Weekday() != time.Monday || text != biz.FormatDay(period)+" ~ "+biz.FormatDay(period.AddDate(0, 0, 6)) {
		t.Errorf("SendNow() period = %s %q", biz.FormatDay(period), text)
	}
	if got := len(e.notifier.notices) - before; got != 1 {
		t.Fatalf("report notices = %d, want 1", got)
	}
	notice := e.notifier.notices[len(e.notifier.notices)-1]
	p, ok := notice.Payload.(events.CostReportDigest)
	if !ok || p.PlanID != plan.ID || p.ScopeText != "全部成本" || p.Currency != "CNY" || !strings.HasPrefix(p.Title, "成本周报：") ||
		!strings.Contains(p.Summary, "未分摊金额") || !strings.Contains(notice.DedupKey, ".manual.") || len(notice.Recipients) != 1 {
		t.Errorf("report payload = %+v (dedup %s)", notice.Payload, notice.DedupKey)
	}
	// 手动发送不占用例行的周期；例行发送的认领是条件更新：同一周期只认领一次。
	if got, _ := e.digest.List(ctx); len(got) == 0 || !got[len(got)-1].LastPeriod.IsZero() && got[len(got)-1].ID == plan.ID {
		for _, g := range got {
			if g.ID == plan.ID && !g.LastPeriod.IsZero() {
				t.Errorf("manual send advanced last_period to %s", biz.FormatDay(g.LastPeriod))
			}
		}
	}
	repo := NewDigestRepo(e.d)
	claimed := 0
	for range 2 {
		err := basedata.NewTxManager(e.d).WithinTx(ctx, func(tx txrun.Tx) error {
			ok, err := repo.Claim(ctx, tx, plan.ID, period)
			if ok {
				claimed++
			}
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if claimed != 1 {
		t.Errorf("Claim() succeeded %d times, want 1", claimed)
	}
	// 部门范围的月报：标题带部门名，没有未分摊一段。
	deptPlan, err := e.digest.Create(ctx, e.admin, &biz.ReportPlan{Name: "it-monthly-" + suffix, Period: biz.ReportMonthly, ScopeKind: biz.ReportScopeDept, ScopeID: deptA, Enabled: true})
	if err != nil {
		t.Fatalf("Create(dept plan) error = %v", err)
	}
	if deptPlan.ScopeName != "A-"+suffix || deptPlan.NextSendDay.Day() != 7 {
		t.Errorf("dept plan = %+v", deptPlan)
	}
	if _, text, err := e.digest.SendNow(ctx, e.admin, deptPlan.ID); err != nil || len(text) != 7 {
		t.Errorf("SendNow(dept plan) = %q, %v", text, err)
	}
	notice = e.notifier.notices[len(e.notifier.notices)-1]
	if p, ok := notice.Payload.(events.CostReportDigest); !ok || !strings.Contains(p.Title, "成本月报：部门 A-"+suffix) || strings.Contains(p.Summary, "未分摊金额") || len(notice.Recipients) != 0 {
		t.Errorf("dept report payload = %+v (recipients %v)", notice.Payload, notice.Recipients)
	}
	// 修改与删除。
	deptPlan.Enabled = false
	if updated, err := e.digest.Update(ctx, e.admin, deptPlan); err != nil || updated.Enabled || updated.Version != deptPlan.Version+1 {
		t.Errorf("Update(plan) = %+v, %v", updated, err)
	}
	if err := e.digest.Delete(ctx, e.admin, deptPlan.ID); err != nil {
		t.Errorf("Delete(plan) error = %v", err)
	}
	if err := e.digest.Delete(ctx, e.admin, deptPlan.ID); !errors.Is(err, biz.ErrNotFound) {
		t.Errorf("Delete(plan) twice error = %v, want ErrNotFound", err)
	}
}
