//go:build integration

package data

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	"github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx/dbtest"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
	"github.com/lanyulei/reborn/backend/kit/secretbox"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

func itID(t *testing.T) string {
	t.Helper()
	id, err := idgen.NewID()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// fakeSource 假的云厂商账单：每个计费日固定三条（两个资源 + 一条不落到资源的费用），金额可按天改。
type fakeSource struct {
	mu    sync.Mutex
	scale map[string]int64 // 计费日 → 倍数（缺省 1）
	fail  error
	// failDays 只让这些计费日失败。
	failDays map[string]error
	fetched  []string
	month    biz.Amount
}

func (s *fakeSource) Provider() string { return biz.ProviderAliyun }

func (s *fakeSource) FetchDay(_ context.Context, cred biz.Credential, day time.Time, emit func([]biz.RawLine) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cred.AccessKeyID == "" || cred.Secret != "it-secret" {
		return fmt.Errorf("unexpected credential %q", cred.AccessKeyID)
	}
	if s.fail != nil {
		return s.fail
	}
	if err := s.failDays[biz.FormatDay(day)]; err != nil {
		return err
	}
	s.fetched = append(s.fetched, biz.FormatDay(day))
	k := int64(1)
	if v, ok := s.scale[biz.FormatDay(day)]; ok {
		k = v
	}
	m := func(units int64) biz.Amount { return biz.Amount(units * k * 1_000_000) }
	// 分两页交付，同一资源的两条计费项要归并成一条明细。
	if err := emit([]biz.RawLine{
		{
			ServiceCode: "ecs", ServiceName: "云服务器", Region: "cn-hangzhou", ResourceID: "i-1", ResourceName: "web-1", Project: "shop",
			Charge: biz.ChargeUsage, Pricing: biz.PricingOnDemand, Billed: m(6), List: m(8), Currency: "CNY",
		},
		{
			ServiceCode: "rds", ServiceName: "云数据库", Region: "cn-hangzhou", ResourceID: "rm-2", Tags: map[string]string{"team": "pay"},
			Charge: biz.ChargeUsage, Pricing: biz.PricingOnDemand, Billed: m(5), List: m(5),
		},
	}); err != nil {
		return err
	}
	return emit([]biz.RawLine{
		{ServiceCode: "ecs", Region: "cn-hangzhou", ResourceID: "i-1", Charge: biz.ChargeUsage, Pricing: biz.PricingOnDemand, Billed: m(4), List: m(4)},
		{ServiceCode: "support", Charge: biz.ChargePurchase, Pricing: biz.PricingSubscription, Billed: m(1), List: m(1)},
	})
}

func (s *fakeSource) MonthTotal(context.Context, biz.Credential, time.Time) (biz.Amount, error) {
	return s.month, nil
}

// fakeDepts 内存里的部门目录：visible 是「普通用户」可见的部门。
type fakeDepts struct {
	names   map[string]string
	visible []string
}

func (d fakeDepts) VisibleTo(context.Context, string) ([]string, error) { return d.visible, nil }
func (d fakeDepts) Expand(_ context.Context, ids []string) ([]string, error) {
	return append([]string(nil), ids...), nil
}

func (d fakeDepts) Names(_ context.Context, ids []string) (map[string]string, error) {
	out := map[string]string{}
	for _, id := range ids {
		if n, ok := d.names[id]; ok {
			out[id] = n
		}
	}
	return out, nil
}

// fakePerms admin 这个用户看全部。
type fakePerms struct{ admin string }

func (p fakePerms) CanViewAll(_ context.Context, userID string) (bool, error) {
	return userID == p.admin, nil
}

// fakeCIs 资源标识 → CMDB 资源。
type fakeCIs map[string]biz.CIRef

func (c fakeCIs) ByExternalIDs(_ context.Context, ids []string) (map[string]biz.CIRef, error) {
	out := map[string]biz.CIRef{}
	for _, id := range ids {
		if ref, ok := c[id]; ok {
			out[id] = ref
		}
	}
	return out, nil
}

// fakeNotifier 记下写入的通知（不落库）。
type fakeNotifier struct {
	mu      sync.Mutex
	notices []biznotify.Notice
}

func (n *fakeNotifier) NotifyEvent(_ context.Context, tx txrun.Tx, notice biznotify.Notice) (*biznotify.Event, error) {
	if tx == nil {
		return nil, errors.New("notify outside a transaction")
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.notices = append(n.notices, notice)
	return &biznotify.Event{ID: "x"}, nil
}

type costEnv struct {
	t        *testing.T
	d        *basedata.Data
	source   *fakeSource
	cis      fakeCIs
	depts    fakeDepts
	notifier *fakeNotifier
	admin    string
	member   string

	accountsRepo *accountRepo
	syncRepo     *syncRepo
	billRepo     *billRepo
	allocRepo    *allocRepo
	periodRepo   *periodRepo
	anomalyRepo  *anomalyRepo
	accounts     *biz.AccountUsecase
	periods      *biz.PeriodUsecase
	sync         *biz.SyncUsecase
	imports      *biz.ImportUsecase
	alloc        *biz.AllocUsecase
	reports      *biz.ReportUsecase
	budgets      *biz.BudgetUsecase
	anomaly      *biz.AnomalyUsecase
	digest       *biz.DigestUsecase
}

func newCostEnv(t *testing.T) *costEnv {
	t.Helper()
	d, cleanup, err := basedata.NewData(&conf.Data{Database: &kitconf.Database{Source: dbtest.DSN(t)}})
	if err != nil {
		t.Fatalf("NewData() error = %v", err)
	}
	t.Cleanup(cleanup)
	box, err := secretbox.New("cost-integration-test-master-key")
	if err != nil {
		t.Fatal(err)
	}
	e := &costEnv{
		t: t, d: d, source: &fakeSource{scale: map[string]int64{}}, cis: fakeCIs{}, notifier: &fakeNotifier{},
		admin: itID(t), member: itID(t),
		accountsRepo: NewAccountRepo(d), syncRepo: NewSyncRepo(d), billRepo: NewBillRepo(d), allocRepo: NewAllocRepo(d),
		periodRepo: NewPeriodRepo(d), anomalyRepo: NewAnomalyRepo(d),
	}
	e.depts = fakeDepts{names: map[string]string{}}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	txs := basedata.NewTxManager(d)
	sbox := NewSecretBox(box)
	sources := []biz.BillSource{e.source}
	ingest := biz.NewIngestor(e.billRepo, e.allocRepo, e.cis)
	reportRepo, budgetRepo := NewReportRepo(d), NewBudgetRepo(d)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	e.accounts, err = biz.NewAccountUsecase(biz.AccountDeps{Accounts: e.accountsRepo, Sync: e.syncRepo, Bills: e.billRepo, Periods: e.periodRepo, Box: sbox, Sources: sources, Txs: txs, Log: log})
	must(err)
	e.sync, err = biz.NewSyncUsecase(biz.SyncDeps{Accounts: e.accountsRepo, Sync: e.syncRepo, Bills: e.billRepo, Box: sbox, Sources: sources, Ingest: ingest, Log: log})
	must(err)
	e.imports = biz.NewImportUsecase(e.accountsRepo, e.periodRepo, ingest, txs)
	e.alloc, err = biz.NewAllocUsecase(biz.AllocDeps{Alloc: e.allocRepo, Depts: &e.depts, CIs: e.cis, Txs: txs, Log: log})
	must(err)
	e.reports, err = biz.NewReportUsecase(biz.ReportDeps{Reports: reportRepo, Accounts: e.accountsRepo, Periods: e.periodRepo, Anomalies: e.anomalyRepo, Perms: fakePerms{admin: e.admin}, Depts: &e.depts, Txs: txs})
	must(err)
	e.anomaly, err = biz.NewAnomalyUsecase(biz.AnomalyDeps{Anomalies: e.anomalyRepo, Reports: reportRepo, Periods: e.periodRepo, Accounts: e.accountsRepo, Perms: fakePerms{admin: e.admin}, Depts: &e.depts, Notifier: e.notifier, Txs: txs, Log: log})
	must(err)
	e.digest, err = biz.NewDigestUsecase(biz.DigestDeps{Plans: NewDigestRepo(d), Reports: reportRepo, Budgets: budgetRepo, Anomalies: e.anomalyRepo, Accounts: e.accountsRepo, Depts: &e.depts, Notifier: e.notifier, Txs: txs, Log: log})
	must(err)
	e.periods, err = biz.NewPeriodUsecase(biz.PeriodDeps{Periods: e.periodRepo, Alloc: e.allocRepo, Reports: reportRepo, Txs: txs, Log: log})
	must(err)
	e.budgets, err = biz.NewBudgetUsecase(biz.BudgetDeps{Budgets: budgetRepo, Reports: reportRepo, Accounts: e.accountsRepo, Depts: &e.depts, Notifier: e.notifier, Txs: txs, Log: log})
	must(err)
	return e
}

func (d *fakeDepts) add(id, name string) { d.names[id] = name }

// purge 测试结束时把这个账号的全部数据物理删掉（测试库是共用的，不清表）。
func (e *costEnv) purge(accountID string) {
	ctx := context.Background()
	for _, stmt := range []string{
		"DELETE FROM cost_budget_alert WHERE budget_id IN (SELECT id FROM cost_budget WHERE scope_id = $1)",
		"DELETE FROM cost_budget WHERE scope_id = $1",
		"DELETE FROM cost_daily WHERE account_id = $1", "DELETE FROM cost_line WHERE account_id = $1",
		"DELETE FROM cost_resource WHERE account_id = $1", "DELETE FROM cost_sync_task WHERE account_id = $1",
		"DELETE FROM cost_month_check WHERE account_id = $1", "DELETE FROM cost_day_state WHERE account_id = $1",
		"DELETE FROM cost_period_alloc WHERE resource_ref IN (SELECT id FROM cost_resource WHERE account_id = $1)",
		"DELETE FROM cost_anomaly WHERE dim = 1 AND dim_key = $1::text",
		"DELETE FROM cost_account WHERE id = $1",
	} {
		if _, err := e.d.Pool.Exec(ctx, stmt, accountID); err != nil {
			e.t.Errorf("cleanup: %v", err)
		}
	}
}

// drain 把到期的拉取任务处理完。
func (e *costEnv) drain(ctx context.Context) {
	e.t.Helper()
	for range 50 {
		n, err := e.sync.Run(ctx)
		if err != nil {
			e.t.Fatalf("sync.Run() error = %v", err)
		}
		if n == 0 {
			return
		}
	}
	e.t.Fatal("sync queue never drained")
}

func (e *costEnv) scalar(ctx context.Context, sql string, args ...any) int64 {
	e.t.Helper()
	var n int64
	if err := e.d.Pool.QueryRow(ctx, sql, args...).Scan(&n); err != nil {
		e.t.Fatalf("query %q: %v", sql, err)
	}
	return n
}

func units(n int64) biz.Amount { return biz.Amount(n * 1_000_000) }

// 账单的整条链路：新建账号 → 回填任务 → 拉取入库（归并、整天替换幂等）→ 分摊规则与归属重算 → 报表与数据范围 →
// 预算告警门闩 → 对账 → 删除。
func TestIntegration_CostPipeline(t *testing.T) {
	e := newCostEnv(t)
	ctx := context.Background()
	suffix := itID(t)[24:]
	yesterday, err := e.syncRepo.Yesterday(ctx, biz.BillingTimezone)
	if err != nil {
		t.Fatalf("Yesterday() error = %v", err)
	}
	from := yesterday.AddDate(0, 0, -2)

	// ---- 新建账号：密钥加密保存、不读出；同事务登记三天的回填任务 ----
	acct, err := e.accounts.Create(ctx, e.admin, &biz.Account{Name: "it-cost-" + suffix, Provider: biz.ProviderAliyun, AccessKeyID: "it-key-id", Enabled: true, SyncFrom: from}, "it-secret")
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	t.Cleanup(func() { e.purge(acct.ID) })
	if !acct.HasSecret || acct.Currency != biz.DefaultCurrency || acct.PendingTasks != 3 || acct.NextSyncTime == nil {
		t.Fatalf("created account = %+v, want a saved secret, CNY, 3 pending backfill tasks and a due schedule", acct)
	}
	if sealed, _ := e.accountsRepo.Secret(ctx, acct.ID); len(sealed) == 0 || string(sealed) == "it-secret" {
		t.Errorf("stored credential is missing or in plain text")
	}
	if _, err := e.accounts.Create(ctx, e.admin, &biz.Account{Name: acct.Name, Provider: biz.ProviderAliyun, AccessKeyID: "k", Enabled: true}, "s"); !errors.Is(err, biz.ErrNameExists) {
		t.Errorf("duplicate name: error = %v, want ErrNameExists", err)
	}
	if ok, msg, err := e.accounts.Test(ctx, acct.ID); err != nil || !ok {
		t.Errorf("Test() = %v %q %v, want ok", ok, msg, err)
	}

	// ---- 拉取：三天各 16 元，归并成每天 3 条明细 ----
	e.drain(ctx)
	if n := e.scalar(ctx, "SELECT count(*) FROM cost_line WHERE account_id = $1", acct.ID); n != 9 {
		t.Errorf("lines = %d, want 9 (3 per day)", n)
	}
	if n := e.scalar(ctx, "SELECT count(*) FROM cost_resource WHERE account_id = $1", acct.ID); n != 3 {
		t.Errorf("resources = %d, want 3", n)
	}
	if n := e.scalar(ctx, "SELECT count(*) FROM cost_day_state WHERE account_id = $1 AND line_count = 3", acct.ID); n != 3 {
		t.Errorf("day states = %d, want 3 (one per ingested day)", n)
	}
	total, err := e.billRepo.LineTotal(ctx, acct.ID, from, yesterday)
	if err != nil || total != units(48) {
		t.Errorf("LineTotal() = %s, %v; want 48.00", total, err)
	}
	if n := e.scalar(ctx, "SELECT (sum(billed_cost) * 1000000)::bigint FROM cost_line WHERE account_id = $1", acct.ID); biz.Amount(n) != units(48) {
		t.Errorf("sum of lines = %s, want 48.00", biz.Amount(n))
	}
	got, _ := e.accounts.Get(ctx, acct.ID)
	if got.LastStatus != biz.SyncOK || !got.LastBillDay.Equal(yesterday) || got.PendingTasks != 0 {
		t.Errorf("account after sync = status %d last day %s pending %d", got.LastStatus, biz.FormatDay(got.LastBillDay), got.PendingTasks)
	}
	tasks, n, err := e.accounts.ListTasks(ctx, biz.TaskFilter{AccountID: &acct.ID}, 1, 10)
	if err != nil || n != 3 || tasks[0].Status != biz.TaskDone || tasks[0].LineCount != 3 || tasks[0].BilledCost != units(16) || tasks[0].Reason != biz.ReasonBackfill {
		t.Errorf("tasks = %d %+v, %v", n, tasks, err)
	}

	// ---- 重拉同一天（云厂商修订了账单）：整天替换，不叠加；同一天只有一条待处理任务 ----
	e.source.scale[biz.FormatDay(yesterday)] = 2
	if n, err := e.accounts.Sync(ctx, acct.ID, yesterday, yesterday); err != nil || n != 1 {
		t.Fatalf("Sync() = %d, %v; want 1", n, err)
	}
	if n, err := e.accounts.Sync(ctx, acct.ID, yesterday, yesterday); err != nil || n != 0 {
		t.Errorf("Sync() again = %d, %v; want 0 (already pending)", n, err)
	}
	e.drain(ctx)
	if total, _ = e.billRepo.LineTotal(ctx, acct.ID, from, yesterday); total != units(64) {
		t.Errorf("total after re-pull = %s, want 64.00 (16 + 16 + 32)", total)
	}
	if n := e.scalar(ctx, "SELECT count(*) FROM cost_line WHERE account_id = $1", acct.ID); n != 9 {
		t.Errorf("lines after re-pull = %d, want still 9", n)
	}

	// ---- 失败分类：云厂商拒绝是永久失败，任务记为失败、账号状态带原因 ----
	e.source.fail = biz.Detail(biz.ErrProviderRejected, "aliyun: Forbidden.RAM: no permission")
	if _, err := e.accounts.Sync(ctx, acct.ID, from, from); err != nil {
		t.Fatal(err)
	}
	e.drain(ctx)
	got, _ = e.accounts.Get(ctx, acct.ID)
	if got.LastStatus != biz.SyncFailed || got.LastError == "" || got.PendingTasks != 0 {
		t.Errorf("account after a rejected pull = status %d error %q pending %d", got.LastStatus, got.LastError, got.PendingTasks)
	}
	if ok, msg, err := e.accounts.Test(ctx, acct.ID); err != nil || ok || msg == "" {
		t.Errorf("Test() with a rejecting provider = %v %q %v", ok, msg, err)
	}
	e.source.fail = nil
	if total, _ = e.billRepo.LineTotal(ctx, acct.ID, from, yesterday); total != units(64) {
		t.Errorf("a failed pull changed the data: total = %s", total)
	}

	// ---- 入库与规则版本：按旧版本算的归属不让写 ----
	version, _, err := e.allocRepo.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot() error = %v", err)
	}
	stale := biz.NewBillBuilder("CNY")
	_ = stale.Add(biz.RawLine{Day: yesterday, ServiceCode: "ecs", Billed: units(1)})
	if err := e.billRepo.ReplaceDays(ctx, got, stale.Days(), version-1); !errors.Is(err, biz.ErrStaleRules) {
		t.Errorf("ReplaceDays() with a stale version: error = %v, want ErrStaleRules", err)
	}

	// ---- 分摊：新建规则 → 版本推进 → 后台重算归属并重建汇总 ----
	deptPay, deptWeb := itID(t), itID(t)
	e.depts.add(deptPay, "支付组-"+suffix)
	e.depts.add(deptWeb, "前端组-"+suffix)
	e.depts.visible = []string{deptPay}
	if _, err := e.alloc.Create(ctx, e.admin, &biz.AllocRule{
		Name: "it-bad-" + suffix, Priority: 10, Enabled: true, DeptID: itID(t),
		Conditions: []biz.Condition{{Field: biz.FieldService, Op: biz.OpIn, Values: []string{"ecs"}}},
	}); !errors.Is(err, biz.ErrInvalidArgument) {
		t.Errorf("rule with an unknown department: error = %v, want ErrInvalidArgument", err)
	}
	rule, err := e.alloc.Create(ctx, e.admin, &biz.AllocRule{
		Name: "it-pay-" + suffix, Priority: 10, Enabled: true, DeptID: deptPay,
		Conditions: []biz.Condition{{Field: biz.FieldAccount, Op: biz.OpIn, Values: []string{acct.ID}}, {Field: biz.FieldTag, Key: "team", Op: biz.OpIn, Values: []string{"pay"}}},
	})
	if err != nil {
		t.Fatalf("alloc.Create() error = %v", err)
	}
	t.Cleanup(func() {
		_, _ = e.d.Pool.Exec(ctx, "DELETE FROM cost_alloc_rule WHERE name LIKE $1", "it-%-"+suffix)
	})
	if _, state, _ := e.alloc.List(ctx); state.Version == state.AppliedVersion {
		t.Errorf("rule set version did not advance: %+v", state)
	}
	preview, err := e.alloc.Preview(ctx, []biz.Condition{{Field: biz.FieldAccount, Op: biz.OpIn, Values: []string{acct.ID}}, {Field: biz.FieldService, Op: biz.OpPrefix, Values: []string{"r"}}})
	if err != nil || preview.Matched != 1 || len(preview.Samples) != 1 {
		t.Errorf("Preview() = %+v, %v; want 1 match", preview, err)
	}
	if _, err := e.alloc.Reallocate(ctx); err != nil {
		t.Fatalf("Reallocate() error = %v", err)
	}
	rules, state, err := e.alloc.List(ctx)
	if err != nil || state.Version != state.AppliedVersion || state.AppliedTime == nil {
		t.Fatalf("state after Reallocate = %+v, %v; want applied", state, err)
	}
	for _, r := range rules {
		if r.ID == rule.ID && (r.ResourceCount != 1 || r.DeptName != e.depts.names[deptPay]) {
			t.Errorf("rule after Reallocate = %+v, want 1 resource", r)
		}
	}
	if n, err := e.alloc.Reallocate(ctx); err != nil || n != 0 {
		t.Errorf("Reallocate() again = %d, %v; want nothing to do", n, err)
	}
	// rm-2 三天共 5 + 5 + 10 = 20 元归到支付组，其余未分摊。
	if n := e.scalar(ctx, "SELECT (sum(billed_cost) * 1000000)::bigint FROM cost_daily WHERE account_id = $1 AND dept_key = $2", acct.ID, deptPay); biz.Amount(n) != units(20) {
		t.Errorf("daily of the allocated department = %s, want 20.00", biz.Amount(n))
	}
	if n := e.scalar(ctx, "SELECT (sum(billed_cost) * 1000000)::bigint FROM cost_daily WHERE account_id = $1", acct.ID); biz.Amount(n) != units(64) {
		t.Errorf("daily total after rebuild = %s, want 64.00", biz.Amount(n))
	}

	// ---- 入库时按当前规则打归属 + CMDB 关联；已有资源的归属变了，别的日子的汇总由后台整体重建 ----
	ciID := itID(t)
	e.cis["i-1"] = biz.CIRef{ID: ciID, Model: "cloud_server", Env: "prod", Tags: []string{"core"}}
	if _, err := e.alloc.Create(ctx, e.admin, &biz.AllocRule{
		Name: "it-web-" + suffix, Priority: 20, Enabled: true, DeptID: deptWeb,
		Conditions: []biz.Condition{{Field: biz.FieldAccount, Op: biz.OpIn, Values: []string{acct.ID}}, {Field: biz.FieldCIEnv, Op: biz.OpIn, Values: []string{"prod"}}},
	}); err != nil {
		t.Fatalf("alloc.Create(web) error = %v", err)
	}
	if _, err := e.accounts.Sync(ctx, acct.ID, yesterday, yesterday); err != nil {
		t.Fatal(err)
	}
	e.drain(ctx) // 入库在重算之前：这一天的 i-1 直接归到前端组，并把账号标成待重建
	if n := e.scalar(ctx, "SELECT count(*) FROM cost_resource WHERE account_id = $1 AND ci_id = $2 AND dept_id = $3", acct.ID, ciID, deptWeb); n != 1 {
		t.Errorf("resource i-1 was not linked and allocated at ingest")
	}
	if _, err := e.alloc.Reallocate(ctx); err != nil {
		t.Fatalf("Reallocate() error = %v", err)
	}
	// i-1 三天共 10 + 10 + 20 = 40 元。
	if n := e.scalar(ctx, "SELECT (sum(billed_cost) * 1000000)::bigint FROM cost_daily WHERE account_id = $1 AND dept_key = $2", acct.ID, deptWeb); biz.Amount(n) != units(40) {
		t.Errorf("daily of the second department = %s, want 40.00 (all three days rebuilt)", biz.Amount(n))
	}
	if n := e.scalar(ctx, "SELECT count(*) FROM cost_account WHERE id = $1 AND alloc_seq = daily_seq", acct.ID); n != 1 {
		t.Errorf("account is still marked for a daily rebuild")
	}

	// ---- 报表与数据范围 ----
	filter := biz.Filter{Accounts: []string{acct.ID}}
	_, series, sum, err := e.reports.Trend(ctx, e.admin, from, yesterday, biz.GranularityDay, biz.DimDept, 0, filter)
	if err != nil || sum != units(64) || len(series) != 3 {
		t.Fatalf("Trend(admin) = %d series, total %s, %v; want 3 series / 64.00", len(series), sum, err)
	}
	for _, s := range series {
		if len(s.Points) != 3 {
			t.Errorf("series %s has %d points, want 3 (zero-filled)", s.Key, len(s.Points))
		}
		if s.Key == biz.KeyUnallocated && s.Total != units(4) {
			t.Errorf("unallocated = %s, want 4.00", s.Total)
		}
		if s.Key == deptWeb && s.Name != e.depts.names[deptWeb] {
			t.Errorf("department series has no name: %+v", s)
		}
	}
	bd, err := e.reports.Breakdown(ctx, e.admin, from, yesterday, biz.DimService, 0, filter)
	if err != nil || bd.Total != units(64) || len(bd.Items) != 3 || bd.Items[0].Key != "ecs" || bd.Items[0].Name != "云服务器" || bd.Items[0].Amount != units(40) {
		t.Errorf("Breakdown(admin) = %+v, %v", bd, err)
	}
	_, rows, count, err := e.reports.Resources(ctx, e.admin, from, yesterday, filter, "", 1, 10)
	if err != nil || count != 3 || len(rows) != 3 || rows[0].ResourceID != "i-1" || rows[0].Amount != units(40) || rows[0].CIID != ciID ||
		rows[0].DeptName != e.depts.names[deptWeb] || rows[0].RuleName != "it-web-"+suffix || rows[0].AccountName != acct.Name {
		t.Errorf("Resources(admin) = %d %+v, %v", count, rows, err)
	}
	if _, rows, count, err = e.reports.Resources(ctx, e.admin, from, yesterday, filter, "rm-", 1, 10); err != nil || count != 1 || rows[0].Tags["team"] != "pay" {
		t.Errorf("Resources(keyword) = %d %+v, %v", count, rows, err)
	}
	if _, rows, count, err = e.reports.Resources(ctx, e.admin, from, yesterday, filter, "", 5, 10); err != nil || count != 3 || len(rows) != 0 {
		t.Errorf("Resources(page past the end) = %d rows, total %d, %v; want 0 / 3", len(rows), count, err)
	}
	ci, err := e.reports.CICost(ctx, e.admin, ciID, 3)
	if err != nil || !ci.Linked || ci.Total != units(40) || len(ci.Months) != 3 || ci.Currency != "CNY" {
		t.Errorf("CICost(admin) = %+v, %v", ci, err)
	}

	// 普通成员：只看得到支付组；不能按账号看，不能看未分摊，看不到别的部门的资源。
	if _, _, _, err := e.reports.Trend(ctx, e.member, from, yesterday, biz.GranularityDay, biz.DimNone, 0, filter); !errors.Is(err, biz.ErrForbidden) {
		t.Errorf("member filtering by account: error = %v, want ErrForbidden", err)
	}
	if _, _, _, err := e.reports.Trend(ctx, e.member, from, yesterday, biz.GranularityDay, biz.DimAccount, 0, biz.Filter{}); !errors.Is(err, biz.ErrForbidden) {
		t.Errorf("member grouping by account: error = %v, want ErrForbidden", err)
	}
	if _, err := e.reports.Breakdown(ctx, e.member, from, yesterday, biz.DimService, 0, biz.Filter{Unallocated: true}); !errors.Is(err, biz.ErrForbidden) {
		t.Errorf("member asking for unallocated: error = %v, want ErrForbidden", err)
	}
	if _, err := e.reports.Breakdown(ctx, e.member, from, yesterday, biz.DimService, 0, biz.Filter{Depts: []string{deptWeb}}); !errors.Is(err, biz.ErrForbidden) {
		t.Errorf("member asking for another department: error = %v, want ErrForbidden", err)
	}
	_, _, sum, err = e.reports.Trend(ctx, e.member, from, yesterday, biz.GranularityDay, biz.DimNone, 0, biz.Filter{})
	if err != nil || sum != units(20) {
		t.Errorf("Trend(member) total = %s, %v; want 20.00 (own department only)", sum, err)
	}
	if ci, err = e.reports.CICost(ctx, e.member, ciID, 3); err != nil || ci.Linked {
		t.Errorf("CICost(member) = %+v, %v; want not linked (another department's resource)", ci, err)
	}
	opts, err := e.reports.Options(ctx, e.member)
	if err != nil || !opts.Restricted || len(opts.Accounts) != 0 || len(opts.Depts) != 1 || opts.Depts[0].Key != deptPay {
		t.Errorf("Options(member) = %+v, %v", opts, err)
	}
	ov, err := e.reports.Overview(ctx, e.member, time.Time{}, "")
	if err != nil || !ov.Restricted || ov.Unallocated != 0 || ov.FailedAccounts != 0 {
		t.Errorf("Overview(member) = %+v, %v", ov, err)
	}
	if _, _, _, err := e.reports.Trend(ctx, e.admin, from.AddDate(0, 0, -200), yesterday, biz.GranularityDay, biz.DimNone, 0, filter); !errors.Is(err, biz.ErrInvalidArgument) {
		t.Errorf("a range over the limit: error = %v, want ErrInvalidArgument", err)
	}

	// ---- 预算：越过阈值发一次（一次越过多档只发最高一档），再评估不重复 ----
	budget, err := e.budgets.Create(ctx, e.admin, &biz.Budget{
		Name: "it-budget-" + suffix, ScopeKind: biz.BudgetAccount, ScopeID: acct.ID,
		Amount: units(1), Thresholds: []int32{100, 50, 50}, Forecast: true, NotifyUserIDs: []string{e.admin}, Enabled: true,
	})
	if err != nil {
		t.Fatalf("budgets.Create() error = %v", err)
	}
	if budget.ScopeName != acct.Name || len(budget.Thresholds) != 2 || budget.Currency != "CNY" {
		t.Errorf("created budget = %+v", budget)
	}
	if err := e.accounts.Delete(ctx, e.admin, acct.ID); !errors.Is(err, biz.ErrAccountInUse) {
		t.Errorf("deleting an account referenced by a budget: error = %v, want ErrAccountInUse", err)
	}
	if _, err := e.budgets.Evaluate(ctx); err != nil {
		t.Fatalf("Evaluate() error = %v", err)
	}
	var mine []biznotify.Notice
	for _, n := range e.notifier.notices {
		if p, ok := n.Payload.(events.CostBudgetExceeded); ok && p.BudgetID == budget.ID {
			mine = append(mine, n)
			if p.Threshold != 100 || p.BudgetName != budget.Name || p.Currency != "CNY" || len(n.Recipients) != 1 || n.DedupKey == "" {
				t.Errorf("budget notice = %+v / %+v", n, p)
			}
		}
	}
	// 三天可能跨月（月初跑测试时）：每个有数据的月份各发一次。
	if len(mine) == 0 || len(mine) > 2 {
		t.Errorf("budget notices = %d, want one per month with data", len(mine))
	}
	before := len(e.notifier.notices)
	if _, err := e.budgets.Evaluate(ctx); err != nil {
		t.Fatalf("Evaluate() again error = %v", err)
	}
	for _, n := range e.notifier.notices[before:] {
		if p, ok := n.Payload.(events.CostBudgetExceeded); ok && p.BudgetID == budget.ID {
			t.Errorf("the same budget alert was sent twice: %+v", p)
		}
	}
	if err := e.budgets.Delete(ctx, e.admin, budget.ID); err != nil {
		t.Fatalf("budgets.Delete() error = %v", err)
	}

	// ---- 调度：到期的账号登记最近三天的例行任务并推后下次调度；已有待处理任务不重复登记 ----
	if _, err := e.d.Pool.Exec(ctx, "UPDATE cost_account SET next_sync_time = now() - interval '1 minute' WHERE id = $1", acct.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := e.sync.Schedule(ctx); err != nil {
		t.Fatalf("Schedule() error = %v", err)
	}
	if n := e.scalar(ctx, "SELECT count(*) FROM cost_sync_task WHERE account_id = $1 AND status = 1 AND reason = 1", acct.ID); n != 3 {
		t.Errorf("routine tasks = %d, want 3", n)
	}
	if n := e.scalar(ctx, "SELECT count(*) FROM cost_account WHERE id = $1 AND next_sync_time > now() + interval '5 hours'", acct.ID); n != 1 {
		t.Errorf("next sync time was not advanced")
	}
	if _, err := e.sync.Schedule(ctx); err != nil {
		t.Fatal(err)
	}
	if n := e.scalar(ctx, "SELECT count(*) FROM cost_sync_task WHERE account_id = $1 AND status = 1", acct.ID); n > 3+62 {
		t.Errorf("pending tasks = %d after a second schedule", n)
	}
	e.drain(ctx)

	// ---- 月度对账：把起始日挪到三个月前，上个完整月份（及更早的）需要核对；核对后不再重复 ----
	if _, err := e.d.Pool.Exec(ctx, "UPDATE cost_account SET sync_from = date_trunc('month', sync_from - interval '3 months')::date WHERE id = $1", acct.ID); err != nil {
		t.Fatal(err)
	}
	e.source.month = units(7)
	if _, err := e.sync.CheckMonths(ctx); err != nil {
		t.Fatalf("CheckMonths() error = %v", err)
	}
	checks, err := e.accounts.MonthChecks(ctx, acct.ID)
	if err != nil || len(checks) == 0 {
		t.Fatalf("MonthChecks() = %d, %v; want at least one closed month", len(checks), err)
	}
	for _, c := range checks {
		if c.ProviderTotal == nil || *c.ProviderTotal != units(7) || c.Status != biz.CheckMismatch || c.Message == "" {
			t.Errorf("month check %s = %+v, want a mismatch against the provider total", biz.FormatMonth(c.Month), c)
		}
	}
	months, err := e.billRepo.MonthsToCheck(ctx, biz.BillingTimezone, 5, 1000)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range months {
		if m.AccountID == acct.ID {
			t.Errorf("month %s is queued for a check again right after it was checked", biz.FormatMonth(m.Month))
		}
	}

	// ---- 删除：账号软删，账单数据物理删除 ----
	if err := e.accounts.Delete(ctx, e.admin, acct.ID); err != nil {
		t.Fatalf("Delete() error = %v", err)
	}
	if _, err := e.accounts.Get(ctx, acct.ID); !errors.Is(err, biz.ErrNotFound) {
		t.Errorf("Get() after delete: error = %v, want ErrNotFound", err)
	}
	for _, table := range []string{"cost_line", "cost_daily", "cost_resource", "cost_sync_task", "cost_month_check", "cost_day_state"} {
		if n := e.scalar(ctx, "SELECT count(*) FROM "+table+" WHERE account_id = $1", acct.ID); n != 0 {
			t.Errorf("%s still has %d rows of the deleted account", table, n)
		}
	}
	if err := e.billRepo.ReplaceDays(ctx, got, stale.Days(), version); !errors.Is(err, biz.ErrNotFound) {
		t.Errorf("ingest into a deleted account: error = %v, want ErrNotFound", err)
	}
}

// 文件账号：试导入不落库；正式导入整天替换；币种不符整份拒绝；接口拉取的账号不接受导入。
func TestIntegration_CostImport(t *testing.T) {
	e := newCostEnv(t)
	ctx := context.Background()
	suffix := itID(t)[24:]
	acct, err := e.accounts.Create(ctx, e.admin, &biz.Account{Name: "it-file-" + suffix, Provider: biz.ProviderFile, Currency: "USD", Enabled: true}, "")
	if err != nil {
		t.Fatalf("Create(file) error = %v", err)
	}
	t.Cleanup(func() { e.purge(acct.ID) })
	if acct.HasSecret || acct.NextSyncTime != nil || acct.PendingTasks != 0 {
		t.Errorf("file account = %+v, want no secret, no schedule, no tasks", acct)
	}
	if _, err := e.accounts.Sync(ctx, acct.ID, acct.SyncFrom, acct.SyncFrom); !errors.Is(err, biz.ErrAccountNotSyncable) {
		t.Errorf("Sync(file account): error = %v, want ErrAccountNotSyncable", err)
	}
	csv := "ChargePeriodStart,BilledCost,BillingCurrency,ServiceName,ResourceId\n" +
		"2026-03-01,10.5,USD,Compute,vm-1\n2026-03-01,0.25,USD,Compute,vm-1\n2026-03-02,4,USD,Storage,\n"
	res, err := e.imports.Import(ctx, acct.ID, []byte(csv), true)
	if err != nil || res.Rows != 3 || res.Days != 2 || res.Lines != 2 || res.Billed != biz.Amount(14_750_000) {
		t.Fatalf("Import(dry run) = %+v, %v", res, err)
	}
	if n := e.scalar(ctx, "SELECT count(*) FROM cost_line WHERE account_id = $1", acct.ID); n != 0 {
		t.Errorf("a dry run wrote %d lines", n)
	}
	for range 2 { // 导入两次：整天替换，不叠加
		if _, err := e.imports.Import(ctx, acct.ID, []byte(csv), false); err != nil {
			t.Fatalf("Import() error = %v", err)
		}
	}
	if n := e.scalar(ctx, "SELECT (sum(billed_cost) * 1000000)::bigint FROM cost_daily WHERE account_id = $1 AND currency = 'USD'", acct.ID); n != 14_750_000 {
		t.Errorf("daily total after two imports = %s, want 14.75", biz.Amount(n))
	}
	if _, err := e.imports.Import(ctx, acct.ID, []byte("ChargePeriodStart,BilledCost,BillingCurrency,ServiceName\n2026-03-01,1,CNY,x\n"), false); !errors.Is(err, biz.ErrImportRejected) {
		t.Errorf("Import(wrong currency): error = %v, want ErrImportRejected", err)
	}
	api, err := e.accounts.Create(ctx, e.admin, &biz.Account{Name: "it-api-" + suffix, Provider: biz.ProviderAliyun, AccessKeyID: "k", Enabled: false}, "it-secret")
	if err != nil {
		t.Fatalf("Create(api) error = %v", err)
	}
	t.Cleanup(func() { e.purge(api.ID) })
	if _, err := e.imports.Import(ctx, api.ID, []byte(csv), false); !errors.Is(err, biz.ErrInvalidArgument) {
		t.Errorf("Import(api account): error = %v, want ErrInvalidArgument", err)
	}
	// 改 AccessKey ID 必须重填密钥；乐观锁。
	in := *api
	in.AccessKeyID = "k2"
	if _, err := e.accounts.Update(ctx, e.admin, &in, nil); !errors.Is(err, biz.ErrSecretRequired) {
		t.Errorf("Update(new key id without a secret): error = %v, want ErrSecretRequired", err)
	}
	secret := "it-secret"
	updated, err := e.accounts.Update(ctx, e.admin, &in, &secret)
	if err != nil || updated.AccessKeyID != "k2" || updated.Version != api.Version+1 {
		t.Fatalf("Update() = %+v, %v", updated, err)
	}
	if _, err := e.accounts.Update(ctx, e.admin, &in, &secret); !errors.Is(err, biz.ErrVersionConflict) {
		t.Errorf("Update(stale version): error = %v, want ErrVersionConflict", err)
	}
}

// 其余读写路径各走一遍（每条 SQL 至少真实执行一次）：各分组维度与过滤、按月粒度、标价口径、管理员总览、
// 规则与预算的修改 / 删除、账号列表、任务清理。
func TestIntegration_CostQueriesAndEdits(t *testing.T) {
	e := newCostEnv(t)
	ctx := context.Background()
	suffix := itID(t)[24:]
	yesterday, err := e.syncRepo.Yesterday(ctx, biz.BillingTimezone)
	if err != nil {
		t.Fatal(err)
	}
	acct, err := e.accounts.Create(ctx, e.admin, &biz.Account{Name: "it-query-" + suffix, Provider: biz.ProviderAliyun, AccessKeyID: "k", Enabled: true, SyncFrom: yesterday}, "it-secret")
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	t.Cleanup(func() { e.purge(acct.ID) })
	e.drain(ctx)

	filter := biz.Filter{Accounts: []string{acct.ID}}
	for _, dim := range []int32{biz.DimAccount, biz.DimService, biz.DimRegion, biz.DimProject, biz.DimDept, biz.DimCharge, biz.DimPricing} {
		bd, err := e.reports.Breakdown(ctx, e.admin, yesterday, yesterday, dim, 1, filter)
		if err != nil || bd.Total != units(16) || len(bd.Items) == 0 {
			t.Errorf("Breakdown(dim %d) = %+v, %v; want a total of 16.00", dim, bd, err)
			continue
		}
		var sum biz.Amount
		for _, it := range bd.Items {
			sum += it.Amount
		}
		if sum != bd.Total {
			t.Errorf("Breakdown(dim %d): items add up to %s, total %s", dim, sum, bd.Total)
		}
		if _, series, total, err := e.reports.Trend(ctx, e.admin, yesterday, yesterday, biz.GranularityMonth, dim, 1, filter); err != nil || total != units(16) || len(series) == 0 {
			t.Errorf("Trend(month, dim %d) = %d series, %s, %v", dim, len(series), total, err)
		}
	}
	// 标价口径：i-1 的标价是 8 + 4。
	list := filter
	list.Metric, list.Services, list.Regions, list.Projects = biz.MetricList, []string{"ecs"}, []string{"cn-hangzhou"}, []string{"shop"}
	if bd, err := e.reports.Breakdown(ctx, e.admin, yesterday, yesterday, biz.DimService, 0, list); err != nil || bd.Total != units(12) {
		t.Errorf("Breakdown(list price, filtered) = %+v, %v; want 12.00", bd, err)
	}
	un := filter
	un.Unallocated = true
	if bd, err := e.reports.Breakdown(ctx, e.admin, yesterday, yesterday, biz.DimDept, 0, un); err != nil || bd.Total != units(16) {
		t.Errorf("Breakdown(unallocated) = %+v, %v; want everything (no rules match)", bd, err)
	}
	// 未分摊分析：没有规则时全部未分摊；资源与标签键来自明细；受限的人看不到。
	if ua, err := e.reports.Unallocated(ctx, e.admin, yesterday, yesterday, "CNY", 5); err != nil || ua.Total < units(16) || ua.AllTotal < ua.Total ||
		ua.Resources < 2 || len(ua.ByService) == 0 || len(ua.ByAccount) == 0 || len(ua.TopResources) == 0 || ua.Currency != "CNY" {
		t.Errorf("Unallocated(admin) = %+v, %v", ua, err)
	} else if !slices.ContainsFunc(ua.Tags, func(k biz.TagKeyCount) bool { return k.Key == "team" && k.Resources >= 1 }) {
		t.Errorf("Unallocated(admin).Tags = %+v, want the key \"team\"", ua.Tags)
	}
	if _, err := e.reports.Unallocated(ctx, e.member, yesterday, yesterday, "", 0); !errors.Is(err, biz.ErrForbidden) {
		t.Errorf("Unallocated(member): error = %v, want ErrForbidden", err)
	}
	ov, err := e.reports.Overview(ctx, e.admin, time.Time{}, "CNY")
	if err != nil || ov.Restricted || ov.Currency != "CNY" {
		t.Errorf("Overview(admin) = %+v, %v", ov, err)
	}
	if ov, err = e.reports.Overview(ctx, e.admin, biz.MonthStart(yesterday), ""); err != nil || ov.MonthToDate < units(16) || !ov.DataDay.Equal(yesterday) && ov.DataDay.Before(yesterday) {
		t.Errorf("Overview(month of the data) = %+v, %v", ov, err)
	}
	if opts, err := e.reports.Options(ctx, e.admin); err != nil || opts.Restricted || len(opts.Accounts) == 0 || len(opts.Services) == 0 {
		t.Errorf("Options(admin) = %+v, %v", opts, err)
	}
	kw, provider := "it-query-"+suffix, biz.ProviderAliyun
	if list, n, err := e.accounts.List(ctx, biz.AccountFilter{Keyword: &kw, Provider: &provider}, 1, 10); err != nil || n != 1 || list[0].ID != acct.ID {
		t.Errorf("accounts.List() = %d, %v", n, err)
	}

	// 规则：改、删都推进版本。
	dept := itID(t)
	e.depts.add(dept, "组-"+suffix)
	rule, err := e.alloc.Create(ctx, e.admin, &biz.AllocRule{
		Name: "it-q-" + suffix, Priority: 5, Enabled: true, DeptID: dept,
		Conditions: []biz.Condition{{Field: biz.FieldAccount, Op: biz.OpIn, Values: []string{acct.ID}}},
	})
	if err != nil {
		t.Fatalf("alloc.Create() error = %v", err)
	}
	t.Cleanup(func() { _, _ = e.d.Pool.Exec(ctx, "DELETE FROM cost_alloc_rule WHERE id = $1", rule.ID) })
	if _, err := e.alloc.Reallocate(ctx); err != nil {
		t.Fatal(err)
	}
	if bd, err := e.reports.Breakdown(ctx, e.admin, yesterday, yesterday, biz.DimDept, 0, biz.Filter{Accounts: []string{acct.ID}, Depts: []string{dept}}); err != nil || bd.Total != units(16) || bd.Items[0].Name != e.depts.names[dept] {
		t.Errorf("Breakdown(by the rule's department) = %+v, %v", bd, err)
	}
	edit := *rule
	edit.Enabled, edit.Description = false, "停用"
	updated, err := e.alloc.Update(ctx, e.admin, &edit)
	if err != nil || updated.Enabled || updated.Version != rule.Version+1 {
		t.Fatalf("alloc.Update() = %+v, %v", updated, err)
	}
	if _, err := e.alloc.Update(ctx, e.admin, &edit); !errors.Is(err, biz.ErrVersionConflict) {
		t.Errorf("alloc.Update(stale): error = %v, want ErrVersionConflict", err)
	}
	if _, err := e.alloc.Reallocate(ctx); err != nil {
		t.Fatal(err)
	}
	if n := e.scalar(ctx, "SELECT count(*) FROM cost_daily WHERE account_id = $1 AND dept_key = $2", acct.ID, dept); n != 0 {
		t.Errorf("a disabled rule still owns %d daily rows", n)
	}
	if err := e.alloc.Delete(ctx, e.admin, rule.ID); err != nil {
		t.Fatalf("alloc.Delete() error = %v", err)
	}
	if _, err := e.alloc.Reallocate(ctx); err != nil {
		t.Fatal(err)
	}

	// 预算：部门口径、修改、列表带当月进度。
	b, err := e.budgets.Create(ctx, e.admin, &biz.Budget{
		Name: "it-qb-" + suffix, ScopeKind: biz.BudgetAccount, ScopeID: acct.ID,
		Amount: units(1000), Thresholds: []int32{80}, Enabled: true, NotifyUserIDs: []string{e.admin},
	})
	if err != nil {
		t.Fatalf("budgets.Create() error = %v", err)
	}
	eb := *b
	eb.Amount, eb.Thresholds = units(2000), []int32{90, 100}
	ub, err := e.budgets.Update(ctx, e.admin, &eb)
	if err != nil || ub.Amount != units(2000) || len(ub.Thresholds) != 2 || ub.Version != b.Version+1 {
		t.Fatalf("budgets.Update() = %+v, %v", ub, err)
	}
	all, err := e.budgets.List(ctx)
	if err != nil {
		t.Fatalf("budgets.List() error = %v", err)
	}
	found := false
	for _, x := range all {
		if x.ID == b.ID {
			found = true
			if x.ScopeName != acct.Name {
				t.Errorf("listed budget = %+v", x)
			}
		}
	}
	if !found {
		t.Errorf("budgets.List() misses the budget")
	}
	if _, err := e.budgets.Evaluate(ctx); err != nil {
		t.Fatalf("Evaluate() error = %v", err)
	}
	if err := e.budgets.Delete(ctx, e.admin, b.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := e.sync.Purge(ctx); err != nil {
		t.Fatalf("Purge() error = %v", err)
	}
}

// 缺口检测与自动补拉、账期锁定、导出。
func TestIntegration_CostGapsAndPeriods(t *testing.T) {
	e := newCostEnv(t)
	ctx := context.Background()
	suffix := itID(t)[24:]
	yesterday, err := e.syncRepo.Yesterday(ctx, biz.BillingTimezone)
	if err != nil {
		t.Fatal(err)
	}
	// 起始日放到上上个月 1 日：上个月是一个完整的、可锁定的月份。
	prevMonth := biz.MonthStart(yesterday.AddDate(0, 0, 1)).AddDate(0, -1, 0)
	syncFrom := prevMonth.AddDate(0, -1, 0)
	acct, err := e.accounts.Create(ctx, e.admin, &biz.Account{Name: "it-period-" + suffix, Provider: biz.ProviderAliyun, AccessKeyID: "k", Enabled: true, SyncFrom: syncFrom}, "it-secret")
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	t.Cleanup(func() { e.purge(acct.ID) })
	t.Cleanup(func() {
		_, _ = e.d.Pool.Exec(ctx, "DELETE FROM cost_period_lock WHERE billing_month = $1", prevMonth)
		_, _ = e.d.Pool.Exec(ctx, "DELETE FROM cost_alloc_rule WHERE name LIKE $1", "it-%-"+suffix)
	})
	// 回填的任务里挑上个月的 5 号让它失败到底：那天成了缺口。
	gapDay := prevMonth.AddDate(0, 0, 4)
	e.source.failDays = map[string]error{biz.FormatDay(gapDay): biz.Detail(biz.ErrProviderRejected, "aliyun: boom")}
	e.drain(ctx)
	got, err := e.accounts.Get(ctx, acct.ID)
	if err != nil || got.MissingDays != 1 || !got.MissingFirst.Equal(gapDay) || !got.MissingLast.Equal(gapDay) {
		t.Fatalf("account after backfill = missing %d [%s, %s], %v; want exactly the failed day", got.MissingDays, biz.FormatDay(got.MissingFirst), biz.FormatDay(got.MissingLast), err)
	}
	ov, err := e.reports.Overview(ctx, e.admin, prevMonth, "")
	if err != nil || ov.MissingDays != 1 || ov.Locked {
		t.Errorf("Overview(prev month) = missing %d locked %v, %v; want 1 / false", ov.MissingDays, ov.Locked, err)
	}
	// 锁定：缺口不拦，但还有待处理任务时拦。
	if _, err := e.accounts.Sync(ctx, acct.ID, gapDay, gapDay); err != nil {
		t.Fatal(err)
	}
	if _, err := e.periods.Lock(ctx, e.admin, prevMonth, "x"); !errors.Is(err, biz.ErrPeriodBusy) {
		t.Errorf("Lock() with a pending task: error = %v, want ErrPeriodBusy", err)
	}
	e.drain(ctx) // 任务失败（仍然拒绝）
	// 调度补缺：刚失败过的日子要等 GapRetry，先不登记；把失败时间挪到两天前就会补登记。
	if _, err := e.d.Pool.Exec(ctx, "UPDATE cost_account SET next_sync_time = now() - interval '1 minute' WHERE id = $1", acct.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := e.sync.Schedule(ctx); err != nil {
		t.Fatal(err)
	}
	if n := e.scalar(ctx, "SELECT count(*) FROM cost_sync_task WHERE account_id = $1 AND status = 1 AND reason = $2", acct.ID, biz.ReasonGap); n != 0 {
		t.Errorf("gap tasks right after a failure = %d, want 0 (retry backoff)", n)
	}
	e.drain(ctx)
	if _, err := e.d.Pool.Exec(ctx, "UPDATE cost_sync_task SET done_time = now() - interval '2 days' WHERE account_id = $1 AND status = 3", acct.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := e.d.Pool.Exec(ctx, "UPDATE cost_account SET next_sync_time = now() - interval '1 minute' WHERE id = $1", acct.ID); err != nil {
		t.Fatal(err)
	}
	e.source.failDays = nil
	if _, err := e.sync.Schedule(ctx); err != nil {
		t.Fatal(err)
	}
	if n := e.scalar(ctx, "SELECT count(*) FROM cost_sync_task WHERE account_id = $1 AND status = 1 AND reason = $2 AND billing_day = $3", acct.ID, biz.ReasonGap, gapDay); n != 1 {
		t.Errorf("gap task for %s = %d, want 1", biz.FormatDay(gapDay), n)
	}
	e.drain(ctx)
	if got, _ = e.accounts.Get(ctx, acct.ID); got.MissingDays != 0 {
		t.Errorf("missing days after the gap was filled = %d, want 0", got.MissingDays)
	}

	// 规则：上个月的资源归到一个部门，然后锁定。
	deptA, deptB := itID(t), itID(t)
	e.depts.add(deptA, "A-"+suffix)
	e.depts.add(deptB, "B-"+suffix)
	rule, err := e.alloc.Create(ctx, e.admin, &biz.AllocRule{
		Name: "it-lock-" + suffix, Priority: 10, Enabled: true, DeptID: deptA,
		Conditions: []biz.Condition{{Field: biz.FieldAccount, Op: biz.OpIn, Values: []string{acct.ID}}, {Field: biz.FieldService, Op: biz.OpIn, Values: []string{"ecs"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.periods.Lock(ctx, e.admin, prevMonth, "x"); !errors.Is(err, biz.ErrPeriodBusy) {
		t.Errorf("Lock() while rules are being applied: error = %v, want ErrPeriodBusy", err)
	}
	if _, err := e.alloc.Reallocate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := e.periods.Lock(ctx, e.admin, biz.MonthStart(yesterday.AddDate(0, 0, 1)), ""); !errors.Is(err, biz.ErrInvalidArgument) {
		t.Errorf("Lock(current month): error = %v, want ErrInvalidArgument", err)
	}
	n, err := e.periods.Lock(ctx, e.admin, prevMonth, "月结")
	if err != nil || n != 3 {
		t.Fatalf("Lock() = %d, %v; want 3 snapshotted resources", n, err)
	}
	if _, err := e.periods.Lock(ctx, e.admin, prevMonth, ""); !errors.Is(err, biz.ErrPeriodLocked) {
		t.Errorf("Lock() twice: error = %v, want ErrPeriodLocked", err)
	}
	list, err := e.periods.List(ctx)
	if err != nil || len(list.Items) < 2 || list.LockedCount < 1 {
		t.Fatalf("List() = %+v, %v", list, err)
	}
	var period *biz.Period
	for _, p := range list.Items {
		if p.Month.Equal(prevMonth) {
			period = p
		}
	}
	if period == nil || !period.Locked || period.Note != "月结" || period.MissingDays != 0 || len(period.Totals) == 0 || period.Totals[0].Currency != "CNY" {
		t.Errorf("locked period = %+v", period)
	}
	lockedDay := prevMonth.AddDate(0, 0, 10)
	lockedTotal := e.scalar(ctx, "SELECT (sum(billed_cost) * 1000000)::bigint FROM cost_daily WHERE account_id = $1 AND dept_key = $2 AND billing_day = $3", acct.ID, deptA, lockedDay)
	if biz.Amount(lockedTotal) != units(10) {
		t.Fatalf("department A on %s = %s, want 10.00", biz.FormatDay(lockedDay), biz.Amount(lockedTotal))
	}

	// 锁定之后：重拉、导入、删除账号、入库都被拒绝；规则改了也不重建锁定月份的汇总。
	if _, err := e.accounts.Sync(ctx, acct.ID, lockedDay, lockedDay); !errors.Is(err, biz.ErrPeriodLocked) {
		t.Errorf("Sync(locked month): error = %v, want ErrPeriodLocked", err)
	}
	if n, _ := e.syncRepo.Enqueue(ctx, acct.ID, lockedDay, lockedDay, biz.ReasonManual); n != 0 {
		t.Errorf("Enqueue(locked month) = %d, want 0", n)
	}
	if err := e.accounts.Delete(ctx, e.admin, acct.ID); !errors.Is(err, biz.ErrPeriodLocked) {
		t.Errorf("Delete(account with a locked month): error = %v, want ErrPeriodLocked", err)
	}
	version, _, _ := e.allocRepo.Snapshot(ctx)
	b := biz.NewBillBuilder("CNY")
	_ = b.Add(biz.RawLine{Day: lockedDay, ServiceCode: "ecs", Billed: units(1)})
	if err := e.billRepo.ReplaceDays(ctx, got, b.Days(), version); !errors.Is(err, biz.ErrPeriodLocked) {
		t.Errorf("ReplaceDays(locked month): error = %v, want ErrPeriodLocked", err)
	}
	rule.DeptID = deptB
	if _, err := e.alloc.Update(ctx, e.admin, rule); err != nil {
		t.Fatal(err)
	}
	if _, err := e.alloc.Reallocate(ctx); err != nil {
		t.Fatal(err)
	}
	if n := e.scalar(ctx, "SELECT (sum(billed_cost) * 1000000)::bigint FROM cost_daily WHERE account_id = $1 AND dept_key = $2 AND billing_day = $3", acct.ID, deptA, lockedDay); biz.Amount(n) != units(10) {
		t.Errorf("locked month was rebuilt: department A on %s = %s, want still 10.00", biz.FormatDay(lockedDay), biz.Amount(n))
	}
	if n := e.scalar(ctx, "SELECT (COALESCE(sum(billed_cost), 0) * 1000000)::bigint FROM cost_daily WHERE account_id = $1 AND dept_key = $2 AND billing_day = $3", acct.ID, deptB, yesterday); biz.Amount(n) != units(10) {
		t.Errorf("unlocked month was not rebuilt: department B on %s = %s, want 10.00", biz.FormatDay(yesterday), biz.Amount(n))
	}
	// 资源成本按生效归属：锁定月份里 i-1 仍归 A，当前月份归 B——跨两边查时 i-1 分成两行。
	filter := biz.Filter{Accounts: []string{acct.ID}}
	_, rows, _, err := e.reports.Resources(ctx, e.admin, lockedDay, yesterday, filter, "i-1", 1, 10)
	if err != nil || len(rows) != 2 {
		t.Fatalf("Resources(across the lock) = %d rows, %v; want 2 (one per attribution)", len(rows), err)
	}
	seen := map[string]bool{}
	for _, r := range rows {
		seen[r.DeptID] = true
	}
	if !seen[deptA] || !seen[deptB] {
		t.Errorf("Resources(across the lock) departments = %v, want both A and B", seen)
	}
	_, rows, _, err = e.reports.Resources(ctx, e.admin, lockedDay, lockedDay, biz.Filter{Accounts: []string{acct.ID}, Depts: []string{deptA}}, "", 1, 10)
	if err != nil || len(rows) != 1 || rows[0].ResourceID != "i-1" || rows[0].RuleName != rule.Name {
		t.Errorf("Resources(locked day, dept A) = %+v, %v; want i-1 under the snapshotted rule", rows, err)
	}
	// 导出：至多上限行，带截断标记。
	currency, rows, truncated, err := e.reports.ExportResources(ctx, e.admin, lockedDay, yesterday, filter, "")
	if err != nil || currency != "CNY" || truncated || len(rows) != 4 {
		t.Errorf("ExportResources() = %s %d rows truncated %v, %v; want 4 rows", currency, len(rows), truncated, err)
	}
	// 普通成员只看得到本部门的：成员属于 A，看锁定月份有 i-1，看当前月份没有。
	e.depts.visible = []string{deptA}
	if _, rows, _, err = e.reports.Resources(ctx, e.member, lockedDay, lockedDay, biz.Filter{}, "", 1, 10); err != nil || len(rows) != 1 {
		t.Errorf("Resources(member, locked day) = %d rows, %v; want 1", len(rows), err)
	}
	if _, rows, _, err = e.reports.Resources(ctx, e.member, yesterday, yesterday, biz.Filter{}, "", 1, 10); err != nil || len(rows) != 0 {
		t.Errorf("Resources(member, current day) = %d rows, %v; want 0 (moved to B)", len(rows), err)
	}

	// 解锁：按现在的规则重建，i-1 的上个月也归到 B；之后重拉可以了。
	if err := e.periods.Unlock(ctx, prevMonth); err != nil {
		t.Fatalf("Unlock() error = %v", err)
	}
	if err := e.periods.Unlock(ctx, prevMonth); !errors.Is(err, biz.ErrNotFound) {
		t.Errorf("Unlock() twice: error = %v, want ErrNotFound", err)
	}
	if _, err := e.alloc.Reallocate(ctx); err != nil {
		t.Fatal(err)
	}
	if n := e.scalar(ctx, "SELECT (COALESCE(sum(billed_cost), 0) * 1000000)::bigint FROM cost_daily WHERE account_id = $1 AND dept_key = $2 AND billing_day = $3", acct.ID, deptB, lockedDay); biz.Amount(n) != units(10) {
		t.Errorf("after unlock: department B on %s = %s, want 10.00", biz.FormatDay(lockedDay), biz.Amount(n))
	}
	if n := e.scalar(ctx, "SELECT count(*) FROM cost_period_alloc WHERE billing_month = $1", prevMonth); n != 0 {
		t.Errorf("snapshot rows left after unlock = %d", n)
	}
	if n, err := e.accounts.Sync(ctx, acct.ID, lockedDay, lockedDay); err != nil || n != 1 {
		t.Errorf("Sync() after unlock = %d, %v; want 1", n, err)
	}
	e.drain(ctx)

	// 文件账号：试导入也拒绝锁定月份的计费日。
	if _, err := e.periods.Lock(ctx, e.admin, prevMonth, ""); err != nil {
		t.Fatal(err)
	}
	file, err := e.accounts.Create(ctx, e.admin, &biz.Account{Name: "it-period-file-" + suffix, Provider: biz.ProviderFile, Enabled: true}, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.purge(file.ID) })
	csv := "ChargePeriodStart,BilledCost,BillingCurrency,ServiceName\n" + biz.FormatDay(lockedDay) + ",1,CNY,x\n"
	if _, err := e.imports.Import(ctx, file.ID, []byte(csv), true); !errors.Is(err, biz.ErrPeriodLocked) {
		t.Errorf("Import(dry run, locked month): error = %v, want ErrPeriodLocked", err)
	}
	if err := e.periods.Unlock(ctx, prevMonth); err != nil {
		t.Fatal(err)
	}
}
