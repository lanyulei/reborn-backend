package biz

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"math/big"
	"slices"
	"strings"
	"time"

	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	"github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	"github.com/lanyulei/reborn/backend/kit/deps"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 报告计划的周期与范围。
const (
	ReportWeekly  int32 = 1
	ReportMonthly int32 = 2

	ReportScopeAll  int32 = 1
	ReportScopeDept int32 = 2
)

const (
	// MaxReportPlans 报告计划的总数上限。
	MaxReportPlans = 50
	// reportMaxRecipients 收件人的人数上限。
	reportMaxRecipients = 20
	// reportWeeklyDelay 周报在周期结束后隔这么多天发（周日结束、周二发：最近两天的账单通常还没到）。
	reportWeeklyDelay = 2
	// reportMonthlyDay 月报在下个月的这一天发（月结重拉在 5 号之后做完，账单才齐）。
	reportMonthlyDay = 7
	// reportSendHour 报告最早在计费时区的几点发出。
	reportSendHour = 9
	// reportTopLines 报告里增长最多的产品、构成最多的部门、预算各列多少条。
	reportTopLines = 5
	// reportBudgetLines 预算至多列多少条。
	reportBudgetLines = 10
)

// ReportPlan 一个定期报告的计划。
type ReportPlan struct {
	ID        string
	Name      string
	Period    int32
	ScopeKind int32
	ScopeID   string
	ScopeName string
	Currency  string
	// Recipients 收件人（用户 ID）；空 = 交给通知路由。
	Recipients  []string
	Enabled     bool
	Description string
	// LastPeriod 最近一次已发出的周期的起始日（零值 = 从未）；LastSendTime 发出时间。
	LastPeriod   time.Time
	LastSendTime *time.Time
	// NextPeriod / NextSendDay 下一个要发的周期与预计的发送日（列表时算出）。
	NextPeriod  time.Time
	NextSendDay time.Time
	Version     int64
	UpdateTime  time.Time
}

// ReportPlanRepo 报告计划的仓储（表 cost_report_plan）。
type ReportPlanRepo interface {
	List(ctx context.Context) ([]*ReportPlan, error)
	Get(ctx context.Context, id string) (*ReportPlan, error)
	Create(ctx context.Context, p *ReportPlan, userID string, limit int) error
	Update(ctx context.Context, p *ReportPlan, userID string) error
	Delete(ctx context.Context, id, userID string) error
	// Claim 在事务里认领一个周期的发送：计划启用且还没发过这个周期（last_period < period）时把 last_period 推到 period
	// 并返回 true；否则 false。
	Claim(ctx context.Context, tx txrun.Tx, id string, period time.Time) (bool, error)
	// Clock 数据库时钟按 tz 时区的今天与小时。
	Clock(ctx context.Context, tz string) (today time.Time, hour int, err error)
}

// DigestDeps 定期报告用例的依赖。
type DigestDeps struct {
	Plans     ReportPlanRepo
	Reports   ReportRepo
	Budgets   BudgetRepo
	Anomalies AnomalyRepo
	Accounts  AccountRepo
	Depts     Depts
	Notifier  biznotify.NotificationWriter
	Txs       txrun.Manager
	Log       *slog.Logger
}

// DigestUsecase 定期成本报告：计划的管理与按周期发送。
//
// 报告是全局的管理功能：内容按计划的范围（全部 / 一个部门）算，不按查看者的数据范围裁剪，所以新建 / 修改计划的
// 权限只该给能看全部成本的人（预置角色只给 ops）。
type DigestUsecase struct{ d DigestDeps }

// NewDigestUsecase new a DigestUsecase.
func NewDigestUsecase(d DigestDeps) (*DigestUsecase, error) {
	if err := deps.Require("cost digest usecase", map[string]any{
		"Plans": d.Plans, "Reports": d.Reports, "Budgets": d.Budgets, "Anomalies": d.Anomalies, "Accounts": d.Accounts,
		"Depts": d.Depts, "Notifier": d.Notifier, "Txs": d.Txs, "Log": d.Log,
	}); err != nil {
		return nil, err
	}
	return &DigestUsecase{d: d}, nil
}

// reportPeriod 一个报告周期：[Start, End] 与它的说明文字。
type reportPeriod struct {
	Start, End time.Time
}

func (p reportPeriod) text(kind int32) string {
	if kind == ReportMonthly {
		return FormatMonth(p.Start)
	}
	return FormatDay(p.Start) + " ~ " + FormatDay(p.End)
}

// previous 紧邻的上一个周期（周报往前一周，月报往前一个月）。
func (p reportPeriod) previous(kind int32) reportPeriod {
	if kind == ReportMonthly {
		m := p.Start.AddDate(0, -1, 0)
		return reportPeriod{Start: m, End: p.Start.AddDate(0, 0, -1)}
	}
	return reportPeriod{Start: p.Start.AddDate(0, 0, -7), End: p.End.AddDate(0, 0, -7)}
}

// weekStart 包含 day 的那一周的周一。
func weekStart(day time.Time) time.Time {
	return day.AddDate(0, 0, -int((day.Weekday()+6)%7))
}

// latestPeriod 到 today 为止最近一个已经结束的周期（不考虑账单齐不齐）。
func latestPeriod(kind int32, today time.Time) reportPeriod {
	if kind == ReportMonthly {
		start := MonthStart(today).AddDate(0, -1, 0)
		return reportPeriod{Start: start, End: start.AddDate(0, 1, -1)}
	}
	start := weekStart(today).AddDate(0, 0, -7)
	return reportPeriod{Start: start, End: start.AddDate(0, 0, 6)}
}

// sendDay 一个周期的报告预计哪天发：周报在周期结束后 reportWeeklyDelay 天，月报在下个月 reportMonthlyDay 日。
func sendDay(kind int32, p reportPeriod) time.Time {
	if kind == ReportMonthly {
		return p.Start.AddDate(0, 1, reportMonthlyDay-1)
	}
	return p.End.AddDate(0, 0, reportWeeklyDelay)
}

// duePeriod 到 today 为止应该已经发出的最近一个周期：最近一个已结束的周期到了发送日就是它，否则是再往前一个。
func duePeriod(kind int32, today time.Time) reportPeriod {
	p := latestPeriod(kind, today)
	if sendDay(kind, p).After(today) {
		return p.previous(kind)
	}
	return p
}

// nextPeriod 计划下一个要发的周期：已发过的之后一个；从未发过就是当前应发（或正在等的）那个。
func nextPeriod(p *ReportPlan, today time.Time) reportPeriod {
	due := duePeriod(p.Period, today)
	if p.LastPeriod.IsZero() || p.LastPeriod.Before(due.Start) {
		return due
	}
	// 已经发到 due 了（或更后面）：下一个是 LastPeriod 的后一个周期。
	last := reportPeriod{Start: p.LastPeriod}
	if p.Period == ReportMonthly {
		start := p.LastPeriod.AddDate(0, 1, 0)
		return reportPeriod{Start: start, End: start.AddDate(0, 1, -1)}
	}
	start := last.Start.AddDate(0, 0, 7)
	return reportPeriod{Start: start, End: start.AddDate(0, 0, 6)}
}

// List 全部计划，附下一个周期与预计发送日。
func (uc *DigestUsecase) List(ctx context.Context) ([]*ReportPlan, error) {
	list, err := uc.d.Plans.List(ctx)
	if err != nil {
		return nil, err
	}
	today, _, err := uc.d.Plans.Clock(ctx, BillingTimezone)
	if err != nil {
		return nil, err
	}
	if err := uc.fillScopeNames(ctx, list); err != nil {
		return nil, err
	}
	for _, p := range list {
		next := nextPeriod(p, today)
		p.NextPeriod, p.NextSendDay = next.Start, sendDay(p.Period, next)
	}
	return list, nil
}

func (uc *DigestUsecase) fillScopeNames(ctx context.Context, list []*ReportPlan) error {
	var depts []string
	for _, p := range list {
		if p.ScopeKind == ReportScopeDept {
			depts = append(depts, p.ScopeID)
		}
	}
	names, err := uc.d.Depts.Names(ctx, depts)
	if err != nil {
		return err
	}
	for _, p := range list {
		if p.ScopeKind == ReportScopeDept {
			p.ScopeName = names[p.ScopeID]
		}
	}
	return nil
}

// normalize 整理并校验计划内容；范围指向的部门必须存在。
func (uc *DigestUsecase) normalize(ctx context.Context, p *ReportPlan) error {
	p.Name = strings.TrimSpace(p.Name)
	if p.Name == "" {
		return Detail(ErrInvalidArgument, "name is required")
	}
	if p.Period != ReportWeekly && p.Period != ReportMonthly {
		return Detail(ErrInvalidArgument, "unknown period %d", p.Period)
	}
	if p.Currency == "" {
		p.Currency = DefaultCurrency
	}
	if len(p.Recipients) > reportMaxRecipients {
		return Detail(ErrInvalidArgument, "at most %d recipients", reportMaxRecipients)
	}
	p.Recipients = slices.Compact(slices.Sorted(slices.Values(p.Recipients)))
	p.Description = truncate(p.Description, 255)
	switch p.ScopeKind {
	case ReportScopeAll:
		if p.ScopeID != "" {
			return Detail(ErrInvalidArgument, "a report over all costs has no scope id")
		}
	case ReportScopeDept:
		names, err := uc.d.Depts.Names(ctx, []string{p.ScopeID})
		if err != nil {
			return err
		}
		name, ok := names[p.ScopeID]
		if !ok {
			return Detail(ErrInvalidArgument, "the department does not exist")
		}
		p.ScopeName = name
	default:
		return Detail(ErrInvalidArgument, "unknown scope kind %d", p.ScopeKind)
	}
	return nil
}

// Create 新建计划。
func (uc *DigestUsecase) Create(ctx context.Context, userID string, p *ReportPlan) (*ReportPlan, error) {
	if err := uc.normalize(ctx, p); err != nil {
		return nil, err
	}
	var err error
	if p.ID, err = idgen.NewID(); err != nil {
		return nil, err
	}
	if err := uc.d.Plans.Create(ctx, p, userID, MaxReportPlans); err != nil {
		return nil, err
	}
	recordChange(ctx, uc.d.Txs, auditObjectReportPlan, p.ID, p.Name, auditCreate, nil, planSnapshot(p))
	return uc.get(ctx, p.ID)
}

// Update 修改计划（乐观锁）。周期与范围可以改：报告按发送时的内容算，没有历史状态要迁移。
func (uc *DigestUsecase) Update(ctx context.Context, userID string, p *ReportPlan) (*ReportPlan, error) {
	before, err := uc.get(ctx, p.ID)
	if err != nil {
		return nil, err
	}
	if err := uc.normalize(ctx, p); err != nil {
		return nil, err
	}
	if err := uc.d.Plans.Update(ctx, p, userID); err != nil {
		return nil, err
	}
	recordChange(ctx, uc.d.Txs, auditObjectReportPlan, p.ID, p.Name, auditUpdate, planSnapshot(before), planSnapshot(p))
	return uc.get(ctx, p.ID)
}

// Delete 删除计划。
func (uc *DigestUsecase) Delete(ctx context.Context, userID, id string) error {
	before, err := uc.get(ctx, id)
	if err != nil {
		return err
	}
	if err := uc.d.Plans.Delete(ctx, id, userID); err != nil {
		return err
	}
	recordChange(ctx, uc.d.Txs, auditObjectReportPlan, id, before.Name, auditDelete, planSnapshot(before), nil)
	return nil
}

func (uc *DigestUsecase) get(ctx context.Context, id string) (*ReportPlan, error) {
	p, err := uc.d.Plans.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := uc.fillScopeNames(ctx, []*ReportPlan{p}); err != nil {
		return nil, err
	}
	today, _, err := uc.d.Plans.Clock(ctx, BillingTimezone)
	if err != nil {
		return nil, err
	}
	next := nextPeriod(p, today)
	p.NextPeriod, p.NextSendDay = next.Start, sendDay(p.Period, next)
	return p, nil
}

func planSnapshot(p *ReportPlan) map[string]any {
	return map[string]any{
		"name": p.Name, "period": p.Period, "scope": planScopeText(p), "currency": p.Currency,
		"recipient_ids": anySlice(p.Recipients), "enabled": p.Enabled, "description": p.Description,
	}
}

func planScopeText(p *ReportPlan) string {
	if p.ScopeKind == ReportScopeDept {
		return "部门 " + p.ScopeName
	}
	return "全部成本"
}

func periodKindText(kind int32) string {
	if kind == ReportMonthly {
		return "月报"
	}
	return "周报"
}

// Send 发出各启用计划到期未发的报告；返回发出的封数。
//
// 每个计划一个周期一封：先算好内容，再在事务里认领（条件 UPDATE 推进 last_period）并写通知事件；并发的另一个实例
// 认领不到就什么也不做。内容算失败只影响这一个计划，其它计划照发。
func (uc *DigestUsecase) Send(ctx context.Context) (int, error) {
	today, hour, err := uc.d.Plans.Clock(ctx, BillingTimezone)
	if err != nil || hour < reportSendHour {
		return 0, err
	}
	list, err := uc.d.Plans.List(ctx)
	if err != nil {
		return 0, err
	}
	if err := uc.fillScopeNames(ctx, list); err != nil {
		return 0, err
	}
	sent := 0
	var firstErr error
	for _, p := range list {
		if err := ctx.Err(); err != nil {
			return sent, err
		}
		if !p.Enabled {
			continue
		}
		period := duePeriod(p.Period, today)
		if !p.LastPeriod.IsZero() && !p.LastPeriod.Before(period.Start) {
			continue
		}
		ok, err := uc.send(ctx, p, period, today, "")
		if err != nil {
			uc.d.Log.ErrorContext(ctx, "cost report failed", "plan_id", p.ID, "period", FormatDay(period.Start), "error", err)
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if ok {
			sent++
		}
	}
	return sent, firstErr
}

// send 算好内容并发一封。manual 非空时是手动发送：不认领周期、去重键带上 manual 标记。
func (uc *DigestUsecase) send(ctx context.Context, p *ReportPlan, period reportPeriod, today time.Time, manual string) (bool, error) {
	payload, err := uc.build(ctx, p, period, today)
	if err != nil {
		return false, err
	}
	var recipients []string
	if len(p.Recipients) > 0 {
		recipients = p.Recipients
	}
	sent := false
	err = uc.d.Txs.WithinTx(ctx, func(tx txrun.Tx) error {
		sent = false
		dedup := fmt.Sprintf("cost.report.%s.%s", p.ID, FormatDay(period.Start))
		if manual != "" {
			dedup += ".manual." + manual
		} else {
			claimed, err := uc.d.Plans.Claim(ctx, tx, p.ID, period.Start)
			if err != nil || !claimed {
				return err
			}
		}
		if _, err := uc.d.Notifier.NotifyEvent(ctx, tx, biznotify.Notice{
			BizID: notifyBiz, Title: truncate(payload.Title, 255), Payload: payload, Recipients: recipients,
			GroupKey: "cost.report." + p.ID, DedupKey: dedup,
		}); err != nil {
			return err
		}
		sent = true
		return nil
	})
	if err != nil {
		return false, err
	}
	if sent {
		uc.d.Log.InfoContext(ctx, "cost report sent", "plan_id", p.ID, "period", FormatDay(period.Start), "manual", manual != "")
	}
	return sent, nil
}

// SendNow 立即按计划发一封最近一个已结束周期的报告（不影响例行发送）；返回发出的周期。
func (uc *DigestUsecase) SendNow(ctx context.Context, userID, id string) (time.Time, string, error) {
	p, err := uc.get(ctx, id)
	if err != nil {
		return time.Time{}, "", err
	}
	today, _, err := uc.d.Plans.Clock(ctx, BillingTimezone)
	if err != nil {
		return time.Time{}, "", err
	}
	period := latestPeriod(p.Period, today)
	if _, err := uc.send(ctx, p, period, today, fmt.Sprint(time.Now().UnixNano())); err != nil {
		return time.Time{}, "", err
	}
	auditModule.RecordDetached(ctx, uc.d.Txs, auditEntry(auditObjectReportPlan, p.ID, p.Name, auditSend, map[string]any{
		"period": period.text(p.Period), "recipients": len(p.Recipients),
	}))
	return period.Start, period.text(p.Period), nil
}

// scopeQuery 计划范围对应的查询条件。
func (uc *DigestUsecase) scopeQuery(ctx context.Context, p *ReportPlan, period reportPeriod) (Query, error) {
	q := Query{Start: period.Start, End: period.End, Currency: p.Currency, Metric: MetricBilled}
	if p.ScopeKind == ReportScopeDept {
		keys, err := uc.d.Depts.Expand(ctx, []string{p.ScopeID})
		if err != nil {
			return q, err
		}
		q.DeptKeys = keys
	}
	return q, nil
}

// build 算一个周期的报告内容。
func (uc *DigestUsecase) build(ctx context.Context, p *ReportPlan, period reportPeriod, today time.Time) (events.CostReportDigest, error) {
	out := events.CostReportDigest{PlanID: p.ID, PlanName: p.Name, PeriodText: period.text(p.Period), ScopeText: planScopeText(p), Currency: p.Currency}
	q, err := uc.scopeQuery(ctx, p, period)
	if err != nil {
		return out, err
	}
	base := q
	prev := period.previous(p.Period)
	base.Start, base.End = prev.Start, prev.End
	total, err := uc.d.Reports.Sum(ctx, q)
	if err != nil {
		return out, err
	}
	baseTotal, err := uc.d.Reports.Sum(ctx, base)
	if err != nil {
		return out, err
	}
	dataDay, err := uc.d.Reports.LastDay(ctx, q)
	if err != nil {
		return out, err
	}
	out.Total, out.BaseTotal, out.ChangeText = total.String(), baseTotal.String(), changeText(total, baseTotal)
	var lines []string
	lines = append(lines, fmt.Sprintf("本期应付金额 %s %s，上期 %s %s，环比 %s。", total.String(), p.Currency, baseTotal.String(), p.Currency, out.ChangeText))
	if dataDay.IsZero() {
		lines = append(lines, "本期还没有账单数据。")
	} else if dataDay.Before(period.End) {
		lines = append(lines, fmt.Sprintf("账单数据截至 %s，之后的日子还没有入库。", FormatDay(dataDay)))
	}
	// 增长最多的产品：本期前 50 项配上期金额，按增长额排序。
	services, _, err := uc.d.Reports.Breakdown(ctx, q, DimService, 50)
	if err != nil {
		return out, err
	}
	keys := make([]string, 0, len(services))
	for _, s := range services {
		keys = append(keys, s.Key)
	}
	basePerService, err := uc.d.Reports.SumByKeys(ctx, base, DimService, keys)
	if err != nil {
		return out, err
	}
	type delta struct {
		name  string
		cur   Amount
		delta Amount
	}
	deltas := make([]delta, 0, len(services))
	for _, s := range services {
		name := s.Name
		if name == "" {
			name = s.Key
		}
		deltas = append(deltas, delta{name: name, cur: s.Amount, delta: s.Amount - basePerService[s.Key]})
	}
	slices.SortStableFunc(deltas, func(a, b delta) int { return cmp.Compare(b.delta, a.delta) })
	var grow []string
	for _, d := range deltas {
		if d.delta <= 0 || len(grow) >= reportTopLines {
			break
		}
		grow = append(grow, fmt.Sprintf("  %s：%s（较上期 +%s）", d.name, d.cur.String(), d.delta.String()))
	}
	if len(grow) > 0 {
		lines = append(lines, "", "增长最多的产品：")
		lines = append(lines, grow...)
	}
	// 金额最高的产品。
	var top []string
	for i, s := range services {
		if i >= reportTopLines {
			break
		}
		name := s.Name
		if name == "" {
			name = s.Key
		}
		top = append(top, fmt.Sprintf("  %s：%s", name, s.Amount.String()))
	}
	if len(top) > 0 {
		lines = append(lines, "", "金额最高的产品：")
		lines = append(lines, top...)
	}
	if p.ScopeKind == ReportScopeAll {
		// 部门构成与未分摊只在全局范围的报告里有意义。
		depts, _, err := uc.d.Reports.Breakdown(ctx, q, DimDept, reportTopLines)
		if err != nil {
			return out, err
		}
		ids := make([]string, 0, len(depts))
		for _, d := range depts {
			if d.Key != UnallocatedKey {
				ids = append(ids, d.Key)
			}
		}
		names, err := uc.d.Depts.Names(ctx, ids)
		if err != nil {
			return out, err
		}
		var rows []string
		for _, d := range depts {
			name := names[d.Key]
			switch {
			case d.Key == UnallocatedKey:
				name = "未分摊"
			case name == "":
				name = "（已删除的部门）"
			}
			rows = append(rows, fmt.Sprintf("  %s：%s（%s）", name, d.Amount.String(), shareText(d.Amount, total)))
		}
		if len(rows) > 0 {
			lines = append(lines, "", "金额最高的部门：")
			lines = append(lines, rows...)
		}
		un := q
		un.DeptKeys = []string{UnallocatedKey}
		unallocated, err := uc.d.Reports.Sum(ctx, un)
		if err != nil {
			return out, err
		}
		lines = append(lines, "", fmt.Sprintf("未分摊金额 %s %s（%s）。", unallocated.String(), p.Currency, shareText(unallocated, total)))
	}
	budgetLines, err := uc.budgetLines(ctx, p, period, today)
	if err != nil {
		return out, err
	}
	if len(budgetLines) > 0 {
		lines = append(lines, "", "预算进度：")
		lines = append(lines, budgetLines...)
	}
	aq := AnomalyQuery{Status: AnomalyOpen, Start: period.Start, End: period.End}
	if p.ScopeKind == ReportScopeDept {
		aq.Dims, aq.DeptKeys = []int32{DimDept}, q.DeptKeys
	}
	anomalies, err := uc.d.Anomalies.Count(ctx, aq)
	if err != nil {
		return out, err
	}
	if anomalies > 0 {
		lines = append(lines, "", fmt.Sprintf("本期有 %d 条费用异常待处理，见成本管理的「成本异常」页。", anomalies))
	}
	out.Summary = strings.Join(lines, "\n")
	out.Title = fmt.Sprintf("成本%s：%s %s 应付 %s %s（环比 %s）", periodKindText(p.Period), planScopeText(p), out.PeriodText, total.String(), p.Currency, out.ChangeText)
	return out, nil
}

// budgetLines 与计划范围相关的预算在报告周期所在月份那一期的进度：全局范围列全部预算，部门范围只列这个部门的预算。
func (uc *DigestUsecase) budgetLines(ctx context.Context, p *ReportPlan, period reportPeriod, today time.Time) ([]string, error) {
	budgets, err := uc.d.Budgets.List(ctx)
	if err != nil {
		return nil, err
	}
	month := MonthStart(period.End)
	current := month.Equal(MonthStart(today))
	var lines []string
	for _, b := range budgets {
		if !b.Enabled || b.Currency != p.Currency {
			continue
		}
		if p.ScopeKind == ReportScopeDept && (b.ScopeKind != BudgetDept || b.ScopeID != p.ScopeID) {
			continue
		}
		if len(lines) >= reportBudgetLines {
			break
		}
		if err := fillBudgetProgress(ctx, uc.d.Reports, uc.d.Depts, b, month, current); err != nil {
			return nil, err
		}
		if b.DataDay.IsZero() {
			continue
		}
		line := fmt.Sprintf("  %s：%s 已用 %s / %s（%d%%）", b.Name, periodText(b.Period, b.Month), b.Spent.String(), b.Amount.String(), percentOf(b.Spent, b.Amount))
		if current && b.ForecastValue > b.Amount {
			line += fmt.Sprintf("，预计%s %s 超出预算", periodEndText(b.Period), b.ForecastValue.String())
		}
		lines = append(lines, line)
	}
	return lines, nil
}

// changeText 环比的文字：+12.3% / -5.0%；上期为 0 时无法算。
func changeText(cur, base Amount) string {
	if base == 0 {
		return "无上期数据"
	}
	// 千分比用大数算（金额乘 1000 可能超出 int64）。
	diff := new(big.Int).Sub(big.NewInt(int64(cur)), big.NewInt(int64(base)))
	diff.Mul(diff, big.NewInt(1000))
	diff.Quo(diff, big.NewInt(int64(absAmount(base))))
	permille := diff.Int64()
	sign := "+"
	if permille < 0 {
		sign, permille = "-", -permille
	}
	return fmt.Sprintf("%s%d.%d%%", sign, permille/10, permille%10)
}

// shareText 占比的文字（一位小数）；合计为 0 或为负时不算。
func shareText(part, total Amount) string {
	if total <= 0 {
		return "占比不可算"
	}
	p := new(big.Int).Mul(big.NewInt(int64(part)), big.NewInt(1000))
	p.Quo(p, big.NewInt(int64(total)))
	v := p.Int64()
	return fmt.Sprintf("占 %d.%d%%", v/10, absPermille(v)%10)
}

func absPermille(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}
