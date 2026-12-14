//go:build integration

package data

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	"github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// fakeAssets 内存里的云上资源；一页只给两条（不管要多少），好走到翻页；failAt > 0 时第几次调用返回错误。
type fakeAssets struct {
	list   []biz.CloudAsset
	calls  int
	failAt int
}

func (a *fakeAssets) List(_ context.Context, afterID string, _ int) ([]biz.CloudAsset, error) {
	a.calls++
	if a.failAt > 0 && a.calls == a.failAt {
		return nil, errors.New("cmdb is unavailable")
	}
	sorted := slices.Clone(a.list)
	slices.SortFunc(sorted, func(x, y biz.CloudAsset) int {
		switch {
		case x.CIID < y.CIID:
			return -1
		case x.CIID > y.CIID:
			return 1
		}
		return 0
	})
	var out []biz.CloudAsset
	for _, x := range sorted {
		if x.CIID > afterID && len(out) < 2 {
			out = append(out, x)
		}
	}
	return out, nil
}

func (a *fakeAssets) set(ciID string, fn func(*biz.CloudAsset)) {
	for i := range a.list {
		if a.list[i].CIID == ciID {
			fn(&a.list[i])
		}
	}
}

// 到期与闲置的整条链路：扫描（翻页、配账单费用）→ 观察期与到期窗口 → 列表 / 汇总 / 数据范围 → 忽略 → 设置 →
// 每日提醒的门闩与档位 → 资源恢复后自动解决、再次命中重新开始 → 扫描中途失败不误解决。
func TestIntegration_CostAdvisor(t *testing.T) {
	e := newCostEnv(t)
	ctx := context.Background()
	suffix := itID(t)[24:]
	reset := func() {
		for _, stmt := range []string{
			"DELETE FROM cost_finding",
			`UPDATE cost_advisor_setting SET expire_days = '{30,7,1}', idle_days = 7, kinds = '{1,2,3,4}', notify = true,
			   notify_user_ids = '{}', last_digest_day = NULL, last_scan_time = NULL`,
		} {
			if _, err := e.d.Pool.Exec(ctx, stmt); err != nil {
				t.Fatalf("reset advisor tables: %v", err)
			}
		}
	}
	reset()
	t.Cleanup(reset)

	assets := &fakeAssets{}
	repo := NewAdvisorRepo(e.d)
	txs := basedata.NewTxManager(e.d)
	uc, err := biz.NewAdvisorUsecase(biz.AdvisorDeps{
		Advisor: repo, Assets: assets, Metrics: &fakeMetrics{}, Perms: fakePerms{admin: e.admin}, Depts: &e.depts, Notifier: e.notifier, Txs: txs,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}

	// ---- 账单：i-1（云主机，昨天 10 元）关联到 CMDB 并归到前端组；rm-2（云数据库，5 元）关联到 CMDB、未分摊 ----
	yesterday, err := e.syncRepo.Yesterday(ctx, biz.BillingTimezone)
	if err != nil {
		t.Fatal(err)
	}
	ciHost, ciDB, ciDisk, ciEIP, ciOldDisk, ciBusy := itID(t), itID(t), itID(t), itID(t), itID(t), itID(t)
	e.cis["i-1"] = biz.CIRef{ID: ciHost, Model: cmdbcontract.ModelCloudHost, Env: "prod"}
	e.cis["rm-2"] = biz.CIRef{ID: ciDB, Model: cmdbcontract.ModelCloudDatabase}
	acct, err := e.accounts.Create(ctx, e.admin, &biz.Account{Name: "it-advisor-" + suffix, Provider: biz.ProviderAliyun, AccessKeyID: "k", Enabled: true, SyncFrom: yesterday}, "it-secret")
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	t.Cleanup(func() { e.purge(acct.ID) })
	e.drain(ctx)
	deptWeb := itID(t)
	e.depts.add(deptWeb, "前端组-"+suffix)
	rule, err := e.alloc.Create(ctx, e.admin, &biz.AllocRule{
		Name: "it-adv-" + suffix, Priority: 10, Enabled: true, DeptID: deptWeb,
		Conditions: []biz.Condition{{Field: biz.FieldAccount, Op: biz.OpIn, Values: []string{acct.ID}}, {Field: biz.FieldCIEnv, Op: biz.OpIn, Values: []string{"prod"}}},
	})
	if err != nil {
		t.Fatalf("alloc.Create() error = %v", err)
	}
	t.Cleanup(func() { _, _ = e.d.Pool.Exec(ctx, "DELETE FROM cost_alloc_rule WHERE id = $1", rule.ID) })
	if _, err := e.alloc.Reallocate(ctx); err != nil {
		t.Fatal(err)
	}

	now := time.Now()
	day := 24 * time.Hour
	assets.list = []biz.CloudAsset{
		{CIID: ciHost, Model: cmdbcontract.ModelCloudHost, Name: "web-1", ExternalID: "i-1", Provider: "aliyun", Region: "cn-hangzhou", Env: "prod", Owner: "alice", State: "Stopped", ChargeType: "postpaid", Synced: true},
		{CIID: ciDB, Model: cmdbcontract.ModelCloudDatabase, Name: "pay-db", ExternalID: "rm-2", Provider: "aliyun", State: "Running", ChargeType: "prepaid", ExpireAt: now.Add(5 * day), Synced: true},
		{CIID: ciDisk, Model: cmdbcontract.ModelCloudDisk, Name: "spare-disk", ExternalID: "d-3", Provider: "tencent", State: "UNATTACHED", Synced: true},
		{CIID: ciEIP, Model: cmdbcontract.ModelCloudEIP, Name: "eip-far", ExternalID: "eip-4", State: "InUse", ChargeType: "prepaid", ExpireAt: now.Add(60 * day), Synced: true},
		{CIID: ciOldDisk, Model: cmdbcontract.ModelCloudDisk, Name: "old-disk", ExternalID: "d-5", State: "In_use", ChargeType: "prepaid", ExpireAt: now.Add(-2 * day), Synced: true},
		{CIID: ciBusy, Model: cmdbcontract.ModelCloudHost, Name: "busy", ExternalID: "i-6", State: "Running", ChargeType: "postpaid", Synced: true},
	}

	// ---- 扫描：6 个资源翻 3 页，命中 5 条 ----
	if n, err := uc.Scan(ctx); err != nil || n != 5 {
		t.Fatalf("Scan() = %d, %v; want 5 findings", n, err)
	}
	if assets.calls != 4 {
		t.Errorf("asset pages read = %d, want 4 (3 pages + the empty one)", assets.calls)
	}
	sum, err := uc.Summary(ctx, e.admin)
	if err != nil {
		t.Fatalf("Summary() error = %v", err)
	}
	// 闲置的两条还在观察期；60 天后到期的在扫描窗口内、但不在 30 天的提醒窗口内。
	if sum.Expiring != 2 || sum.ExpiringSoon != 2 || sum.Expired != 1 || sum.Idle != 0 || sum.Observing != 2 || sum.Ignored != 0 || sum.Restricted || sum.LastScanTime == nil {
		t.Errorf("Summary() right after the first scan = %+v", sum)
	}
	if list, total, err := uc.List(ctx, e.admin, biz.CategoryIdle, 0, 0, "", "", 1, 20); err != nil || total != 0 || len(list) != 0 {
		t.Errorf("idle list during the observation period = %d, %v; want empty", total, err)
	}
	exp, total, err := uc.List(ctx, e.admin, biz.CategoryExpiring, 0, 0, "", "", 1, 20)
	if err != nil || total != 2 || len(exp) != 2 {
		t.Fatalf("expiring list = %d, %v; want 2", total, err)
	}
	if exp[0].CIName != "old-disk" || exp[0].DaysLeft >= 0 || exp[0].DaysLeft < -3 || exp[0].HasCost || exp[0].ExpireAt == nil {
		t.Errorf("first expiring = %+v, want the expired disk without cost data", exp[0])
	}
	if exp[1].CIName != "pay-db" || exp[1].DaysLeft < 4 || exp[1].DaysLeft > 6 || !exp[1].HasCost || exp[1].MonthlyCost != units(5) || exp[1].Currency != "CNY" || exp[1].DeptID != "" || exp[1].ChargeType != "prepaid" {
		t.Errorf("second expiring = %+v, want the database with 5.00 CNY and no department", exp[1])
	}

	// ---- 过了观察期：闲置的两条出现，按费用从高到低；带归属部门 ----
	if _, err := e.d.Pool.Exec(ctx, "UPDATE cost_finding SET first_seen_time = now() - interval '8 days' WHERE kind <> 1"); err != nil {
		t.Fatal(err)
	}
	idle, total, err := uc.List(ctx, e.admin, biz.CategoryIdle, 0, 0, "", "", 1, 20)
	if err != nil || total != 2 || len(idle) != 2 {
		t.Fatalf("idle list = %d, %v; want 2", total, err)
	}
	if h := idle[0]; h.CIID != ciHost || h.Kind != biz.FindingStoppedHost || h.IdleDays != 8 || h.MonthlyCost != units(10) || !h.HasCost ||
		h.DeptID != deptWeb || h.DeptName != e.depts.names[deptWeb] || h.Provider != "aliyun" || h.Region != "cn-hangzhou" || h.Owner != "alice" || h.State != "Stopped" {
		t.Errorf("first idle = %+v, want the stopped host with 10.00 allocated to the department", h)
	}
	if d := idle[1]; d.CIID != ciDisk || d.Kind != biz.FindingUnattachedDisk || d.HasCost || d.DeptID != "" {
		t.Errorf("second idle = %+v, want the unattached disk without cost data", d)
	}
	if list, total, _ := uc.List(ctx, e.admin, biz.CategoryIdle, biz.FindingUnattachedDisk, 0, "", "", 1, 20); total != 1 || list[0].CIID != ciDisk {
		t.Errorf("idle list filtered by kind = %d", total)
	}
	if _, total, _ := uc.List(ctx, e.admin, biz.CategoryIdle, 0, 0, "WEB-", "aliyun", 1, 20); total != 1 {
		t.Errorf("idle list filtered by keyword and provider = %d, want 1", total)
	}
	if list, total, err := uc.List(ctx, e.admin, biz.CategoryIdle, 0, 0, "", "", 3, 20); err != nil || total != 2 || len(list) != 0 {
		t.Errorf("idle list past the last page = %d rows, total %d, %v; want 0 / 2", len(list), total, err)
	}
	if _, _, err := uc.List(ctx, e.admin, biz.CategoryIdle, biz.FindingExpiring, 0, "", "", 1, 20); !errors.Is(err, biz.ErrInvalidArgument) {
		t.Errorf("idle list with a non-idle kind: error = %v, want ErrInvalidArgument", err)
	}
	if sum, _ = uc.Summary(ctx, e.admin); sum.Idle != 2 || sum.Observing != 0 || sum.IdleCost != units(10) || sum.Currency != "CNY" ||
		sum.IdleKinds[biz.FindingStoppedHost] != 1 || sum.IdleKinds[biz.FindingUnattachedDisk] != 1 {
		t.Errorf("Summary() after the observation period = %+v", sum)
	}

	// ---- 数据范围：普通成员只看到归属在本人部门名下的；账单里没有、或未分摊的都看不到 ----
	e.depts.visible = []string{deptWeb}
	if list, total, err := uc.List(ctx, e.member, biz.CategoryIdle, 0, 0, "", "", 1, 20); err != nil || total != 1 || list[0].CIID != ciHost {
		t.Errorf("idle list (member) = %d, %v; want only the host", total, err)
	}
	if _, total, _ := uc.List(ctx, e.member, biz.CategoryExpiring, 0, 0, "", "", 1, 20); total != 0 {
		t.Errorf("expiring list (member) = %d, want 0", total)
	}
	if sum, err = uc.Summary(ctx, e.member); err != nil || !sum.Restricted || sum.Idle != 1 || sum.Expiring != 0 || sum.IdleCost != units(10) {
		t.Errorf("Summary(member) = %+v, %v", sum, err)
	}
	if err := uc.SetIgnored(ctx, e.member, idle[1].ID, true, "x"); !errors.Is(err, biz.ErrForbidden) {
		t.Errorf("member ignoring a finding outside the department: error = %v, want ErrForbidden", err)
	}
	e.depts.visible = nil
	if _, total, _ := uc.List(ctx, e.member, biz.CategoryIdle, 0, 0, "", "", 1, 20); total != 0 {
		t.Errorf("idle list (member without departments) = %d, want 0", total)
	}

	// ---- 忽略与恢复 ----
	if err := uc.SetIgnored(ctx, e.admin, idle[0].ID, true, "留着做演练"); err != nil {
		t.Fatalf("SetIgnored() error = %v", err)
	}
	if err := uc.SetIgnored(ctx, e.admin, idle[0].ID, true, "again"); err != nil {
		t.Errorf("ignoring twice: error = %v, want a no-op", err)
	}
	if _, total, _ := uc.List(ctx, e.admin, biz.CategoryIdle, 0, 0, "", "", 1, 20); total != 1 {
		t.Errorf("open idle after ignoring one = %d, want 1", total)
	}
	ign, total, err := uc.List(ctx, e.admin, biz.CategoryIdle, 0, biz.FindingIgnored, "", "", 1, 20)
	if err != nil || total != 1 || ign[0].IgnoreReason != "留着做演练" || ign[0].IgnoreTime == nil || ign[0].Status != biz.FindingIgnored {
		t.Errorf("ignored list = %d %+v, %v", total, ign, err)
	}
	if sum, _ = uc.Summary(ctx, e.admin); sum.Idle != 1 || sum.Ignored != 1 || sum.IdleCost != 0 {
		t.Errorf("Summary() with one ignored = %+v", sum)
	}
	if err := uc.SetIgnored(ctx, e.admin, itID(t), true, ""); !errors.Is(err, biz.ErrNotFound) {
		t.Errorf("ignoring an unknown finding: error = %v, want ErrNotFound", err)
	}
	if err := uc.SetIgnored(ctx, e.admin, idle[0].ID, false, ""); err != nil {
		t.Fatalf("restore error = %v", err)
	}
	if f, err := repo.Get(ctx, idle[0].ID); err != nil || f.Status != biz.FindingOpen || f.IgnoreReason != "" || f.IgnoreTime != nil {
		t.Errorf("finding after restore = %+v, %v", f, err)
	}

	// ---- 设置：立即生效；乐观锁；校验 ----
	setting, err := uc.Setting(ctx)
	if err != nil || !slices.Equal(setting.ExpireDays, []int32{30, 7, 1}) || setting.IdleDays != 7 || len(setting.Kinds) != 4 || !setting.Notify {
		t.Fatalf("default setting = %+v, %v", setting, err)
	}
	in := *setting
	in.ExpireDays, in.Kinds, in.IdleDays, in.NotifyUserIDs = []int32{7, 90, 7}, []int32{4, 1}, 30, []string{e.admin}
	updated, err := uc.UpdateSetting(ctx, e.admin, &in)
	if err != nil || !slices.Equal(updated.ExpireDays, []int32{90, 7}) || !slices.Equal(updated.Kinds, []int32{1, 4}) || updated.Version != setting.Version+1 {
		t.Fatalf("UpdateSetting() = %+v, %v", updated, err)
	}
	if _, err := uc.UpdateSetting(ctx, e.admin, &in); !errors.Is(err, biz.ErrVersionConflict) {
		t.Errorf("UpdateSetting(stale): error = %v, want ErrVersionConflict", err)
	}
	bad := *updated
	bad.ExpireDays = []int32{120}
	if _, err := uc.UpdateSetting(ctx, e.admin, &bad); !errors.Is(err, biz.ErrInvalidArgument) {
		t.Errorf("UpdateSetting(120 days): error = %v, want ErrInvalidArgument", err)
	}
	// 窗口放到 90 天：60 天后到期的那条出现；观察期拉到 30 天、且不看云硬盘：闲置一条都不剩。
	if sum, _ = uc.Summary(ctx, e.admin); sum.Expiring != 3 || sum.ExpiringSoon != 2 || sum.Idle != 0 || sum.Observing != 1 {
		t.Errorf("Summary() under the new setting = %+v", sum)
	}
	back := *updated
	back.ExpireDays, back.Kinds, back.IdleDays = []int32{30, 7, 1}, []int32{1, 2, 3, 4}, 7
	if updated, err = uc.UpdateSetting(ctx, e.admin, &back); err != nil {
		t.Fatal(err)
	}

	// ---- 每日提醒：用例走一遍（到没到发送钟点由数据库时钟决定，两种情况都核对） ----
	var hour int
	if err := e.d.Pool.QueryRow(ctx, "SELECT extract(hour FROM now() AT TIME ZONE $1)::int", biz.BillingTimezone).Scan(&hour); err != nil {
		t.Fatal(err)
	}
	before := len(e.notifier.notices)
	sent, err := uc.Notify(ctx)
	if err != nil {
		t.Fatalf("Notify() error = %v", err)
	}
	if hour >= 9 {
		if sent != 1 || len(e.notifier.notices) != before+1 {
			t.Fatalf("Notify() = %d, want one digest", sent)
		}
		n := e.notifier.notices[len(e.notifier.notices)-1]
		p, ok := n.Payload.(events.CostAdvisorDigest)
		if !ok || p.ExpiringCount != 1 || p.ExpiredCount != 1 || p.IdleCount != 2 || p.Summary == "" || n.DedupKey == "" || !slices.Equal(n.Recipients, []string{e.admin}) {
			t.Errorf("digest notice = %+v / %+v", n, p)
		}
		if again, err := uc.Notify(ctx); err != nil || again != 0 {
			t.Errorf("Notify() again on the same day = %d, %v; want 0", again, err)
		}
	} else if sent != 0 {
		t.Errorf("Notify() before the sending hour = %d, want 0", sent)
	}

	// ---- 每日提醒的门闩与档位（仓储，钟点传 0 以便随时可测） ----
	claim := func() ([]biz.DigestItem, bool) {
		t.Helper()
		var (
			items   []biz.DigestItem
			claimed bool
		)
		if err := txs.WithinTx(ctx, func(tx txrun.Tx) error {
			var err error
			items, _, claimed, err = repo.ClaimDigest(ctx, tx, biz.BillingTimezone, 0, biz.FindingWindow{Kinds: updated.Kinds, ExpireDays: updated.ExpireDays, IdleDays: updated.IdleDays})
			return err
		}); err != nil {
			t.Fatalf("ClaimDigest() error = %v", err)
		}
		return items, claimed
	}
	rewind := func() {
		t.Helper()
		if _, err := e.d.Pool.Exec(ctx, "UPDATE cost_advisor_setting SET last_digest_day = NULL"); err != nil {
			t.Fatal(err)
		}
	}
	rewind()
	if _, err := e.d.Pool.Exec(ctx, "UPDATE cost_finding SET notified_level = 0"); err != nil {
		t.Fatal(err)
	}
	items, claimed := claim()
	if !claimed || len(items) != 4 {
		t.Fatalf("first claim = %d items, claimed %v; want 4 (2 expiring + 2 idle; the one 60 days away is outside the window)", len(items), claimed)
	}
	for _, it := range items {
		switch it.Name {
		case "pay-db":
			if it.Kind != biz.FindingExpiring || it.DaysLeft < 4 || it.DaysLeft > 6 || it.ExpireDay == "" || !it.HasCost || it.Cost != units(5) {
				t.Errorf("digest item = %+v", it)
			}
		case "web-1":
			if it.Kind != biz.FindingStoppedHost || it.IdleDays != 8 || it.Cost != units(10) || it.Currency != "CNY" {
				t.Errorf("digest item = %+v", it)
			}
		}
	}
	// 档位：5 天后到期的越过了 30、7 两档；已过期的越过三档再加一。
	if n := e.scalar(ctx, "SELECT notified_level FROM cost_finding WHERE ci_id = $1 AND kind = 1", ciDB); n != 2 {
		t.Errorf("notified level of the database = %d, want 2", n)
	}
	if n := e.scalar(ctx, "SELECT notified_level FROM cost_finding WHERE ci_id = $1 AND kind = 1", ciOldDisk); n != 4 {
		t.Errorf("notified level of the expired disk = %d, want 4", n)
	}
	if _, claimed = claim(); claimed {
		t.Errorf("a second claim on the same day must not go through")
	}
	rewind()
	if items, claimed = claim(); !claimed || len(items) != 0 {
		t.Errorf("claim on another day without changes = %d items, claimed %v; want nothing new", len(items), claimed)
	}
	// 临近到期又越过一档（1 天）：再提醒一次。
	rewind()
	if _, err := e.d.Pool.Exec(ctx, "UPDATE cost_finding SET expire_at = now() + interval '12 hours' WHERE ci_id = $1 AND kind = 1", ciDB); err != nil {
		t.Fatal(err)
	}
	if items, claimed = claim(); !claimed || len(items) != 1 || items[0].Name != "pay-db" {
		t.Errorf("claim after crossing the next tier = %+v, claimed %v; want the database again", items, claimed)
	}
	// 忽略的不提醒。
	rewind()
	if _, err := e.d.Pool.Exec(ctx, "UPDATE cost_finding SET notified_level = 0, status = 2 WHERE ci_id = $1", ciDisk); err != nil {
		t.Fatal(err)
	}
	if items, _ = claim(); len(items) != 0 {
		t.Errorf("an ignored finding was claimed for the digest: %+v", items)
	}

	// ---- 扫描中途失败：什么都不解决 ----
	assets.calls, assets.failAt = 0, 2
	assets.set(ciHost, func(a *biz.CloudAsset) { a.State = "Running" })
	if _, err := uc.Scan(ctx); err == nil {
		t.Fatalf("Scan() with a failing page: want an error")
	}
	if n := e.scalar(ctx, "SELECT count(*) FROM cost_finding WHERE status = 3"); n != 0 {
		t.Errorf("a failed scan resolved %d findings", n)
	}

	// ---- 资源恢复正常：下一轮完整扫描后自动解决；续费到一年后的也解决 ----
	assets.calls, assets.failAt = 0, 0
	assets.set(ciDB, func(a *biz.CloudAsset) { a.ExpireAt = now.Add(365 * day) })
	if n, err := uc.Scan(ctx); err != nil || n != 3 {
		t.Fatalf("second Scan() = %d, %v; want 3 findings left", n, err)
	}
	if n := e.scalar(ctx, "SELECT count(*) FROM cost_finding WHERE status = 3 AND resolved_time IS NOT NULL AND ci_id IN ($1, $2)", ciHost, ciDB); n != 2 {
		t.Errorf("resolved findings = %d, want 2 (the host and the database)", n)
	}
	if err := uc.SetIgnored(ctx, e.admin, idle[0].ID, true, ""); !errors.Is(err, biz.ErrNotFound) {
		t.Errorf("ignoring a resolved finding: error = %v, want ErrNotFound", err)
	}
	// 被忽略的那条在资源仍然闲置时保持忽略。
	if n := e.scalar(ctx, "SELECT status FROM cost_finding WHERE ci_id = $1", ciDisk); n != int64(biz.FindingIgnored) {
		t.Errorf("an ignored finding changed status after a scan: %d", n)
	}

	// ---- 再次命中：重新打开，观察期、提醒档位从头算；同一行，不新增 ----
	assets.set(ciHost, func(a *biz.CloudAsset) { a.State = "Stopped" })
	if _, err := uc.Scan(ctx); err != nil {
		t.Fatal(err)
	}
	if n := e.scalar(ctx, "SELECT count(*) FROM cost_finding WHERE ci_id = $1 AND id = $2 AND status = 1 AND notified_level = 0 AND resolved_time IS NULL AND first_seen_time > now() - interval '1 minute'", ciHost, idle[0].ID); n != 1 {
		t.Errorf("the reopened finding did not start over")
	}
	if sum, _ = uc.Summary(ctx, e.admin); sum.Observing != 1 {
		t.Errorf("Summary() after reopening = %+v, want the host back under observation", sum)
	}
	if n := e.scalar(ctx, "SELECT count(*) FROM cost_finding"); n != 5 {
		t.Errorf("finding rows = %d, want 5 (one per resource and kind)", n)
	}

	// ---- 已解决的条目过了保留期被清掉 ----
	if _, err := e.d.Pool.Exec(ctx, "UPDATE cost_finding SET resolved_time = now() - interval '91 days' WHERE status = 3"); err != nil {
		t.Fatal(err)
	}
	if _, err := uc.Scan(ctx); err != nil {
		t.Fatal(err)
	}
	if n := e.scalar(ctx, "SELECT count(*) FROM cost_finding WHERE status = 3"); n != 0 {
		t.Errorf("%d resolved findings survived the retention period", n)
	}
}
