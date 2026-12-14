package biz

import (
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

const (
	// notifyBiz 预算告警事件的业务命名空间（与迁移 0163 预置的路由、模板一致）。
	notifyBiz = "default"
	// budgetGraceDays 月初这几天里上个月的预算也继续评估：上月最后几天的账单是这时候才到的。
	budgetGraceDays = 7
)

// BudgetDeps 预算用例的依赖。
type BudgetDeps struct {
	Budgets  BudgetRepo
	Reports  ReportRepo
	Accounts AccountRepo
	Depts    Depts
	Notifier biznotify.NotificationWriter
	Txs      txrun.Manager
	Log      *slog.Logger
}

// BudgetUsecase 月度预算的管理与评估。
type BudgetUsecase struct{ d BudgetDeps }

// NewBudgetUsecase new a BudgetUsecase.
func NewBudgetUsecase(d BudgetDeps) (*BudgetUsecase, error) {
	if err := deps.Require("cost budget usecase", map[string]any{
		"Budgets": d.Budgets, "Reports": d.Reports, "Accounts": d.Accounts, "Depts": d.Depts,
		"Notifier": d.Notifier, "Txs": d.Txs, "Log": d.Log,
	}); err != nil {
		return nil, err
	}
	return &BudgetUsecase{d: d}, nil
}

// List 全部预算及其当月的进度。
func (uc *BudgetUsecase) List(ctx context.Context) ([]*Budget, error) {
	list, err := uc.d.Budgets.List(ctx)
	if err != nil {
		return nil, err
	}
	month, err := uc.d.Budgets.CurrentMonth(ctx, BillingTimezone)
	if err != nil {
		return nil, err
	}
	if err := uc.fillScopeNames(ctx, list); err != nil {
		return nil, err
	}
	for _, b := range list {
		if err := uc.fillProgress(ctx, b, month, true); err != nil {
			return nil, err
		}
	}
	return list, nil
}

// fillScopeNames 批量填范围名称（账号名 / 部门名）。
func (uc *BudgetUsecase) fillScopeNames(ctx context.Context, list []*Budget) error {
	var accounts, depts []string
	for _, b := range list {
		switch b.ScopeKind {
		case BudgetAccount:
			accounts = append(accounts, b.ScopeID)
		case BudgetDept:
			depts = append(depts, b.ScopeID)
		}
	}
	accountNames, err := uc.d.Accounts.Names(ctx, accounts)
	if err != nil {
		return err
	}
	deptNames, err := uc.d.Depts.Names(ctx, depts)
	if err != nil {
		return err
	}
	for _, b := range list {
		switch b.ScopeKind {
		case BudgetAccount:
			b.ScopeName = accountNames[b.ScopeID]
		case BudgetDept:
			b.ScopeName = deptNames[b.ScopeID]
		}
	}
	return nil
}

// fillProgress 算出预算在某个月的进度：已发生金额、数据截止日，以及（withForecast）月末预测。
func (uc *BudgetUsecase) fillProgress(ctx context.Context, b *Budget, month time.Time, withForecast bool) error {
	q := Query{Start: month, End: month.AddDate(0, 1, -1), Currency: b.Currency, Metric: MetricBilled}
	switch b.ScopeKind {
	case BudgetAccount:
		q.Accounts = []string{b.ScopeID}
	case BudgetDept:
		keys, err := uc.d.Depts.Expand(ctx, []string{b.ScopeID})
		if err != nil {
			return err
		}
		q.DeptKeys = keys
	}
	var err error
	b.Month, b.Spent, b.ForecastValue = month, 0, 0
	if b.DataDay, err = uc.d.Reports.LastDay(ctx, q); err != nil || b.DataDay.IsZero() {
		return err
	}
	if b.Spent, err = uc.d.Reports.Sum(ctx, q); err != nil {
		return err
	}
	b.ForecastValue = b.Spent
	if withForecast {
		b.ForecastValue, err = forecastMonth(ctx, uc.d.Reports, q, b.DataDay, b.Spent)
	}
	return err
}

// normalize 整理并校验预算内容；范围指向的账号 / 部门必须存在。
func (uc *BudgetUsecase) normalize(ctx context.Context, b *Budget) error {
	b.Name = strings.TrimSpace(b.Name)
	if b.Name == "" {
		return Detail(ErrInvalidArgument, "name is required")
	}
	if b.Amount <= 0 {
		return Detail(ErrInvalidArgument, "the budget amount must be positive")
	}
	if b.Currency == "" {
		b.Currency = DefaultCurrency
	}
	slices.Sort(b.Thresholds)
	b.Thresholds = slices.Compact(b.Thresholds)
	slices.Sort(b.NotifyUserIDs)
	b.NotifyUserIDs = slices.Compact(b.NotifyUserIDs)
	switch b.ScopeKind {
	case BudgetAll:
		if b.ScopeID != "" {
			return Detail(ErrInvalidArgument, "a budget over all costs has no scope id")
		}
	case BudgetAccount:
		a, err := uc.d.Accounts.Get(ctx, b.ScopeID)
		if err != nil {
			if isNotFound(err) {
				return Detail(ErrInvalidArgument, "the billing account does not exist")
			}
			return err
		}
		if a.Currency != b.Currency {
			return Detail(ErrInvalidArgument, "the budget currency must be the account currency %s", a.Currency)
		}
		b.ScopeName = a.Name
	case BudgetDept:
		names, err := uc.d.Depts.Names(ctx, []string{b.ScopeID})
		if err != nil {
			return err
		}
		name, ok := names[b.ScopeID]
		if !ok {
			return Detail(ErrInvalidArgument, "the department does not exist")
		}
		b.ScopeName = name
	default:
		return Detail(ErrInvalidArgument, "unknown scope kind %d", b.ScopeKind)
	}
	return nil
}

// Create 新建预算。
func (uc *BudgetUsecase) Create(ctx context.Context, userID string, b *Budget) (*Budget, error) {
	if err := uc.normalize(ctx, b); err != nil {
		return nil, err
	}
	var err error
	if b.ID, err = idgen.NewID(); err != nil {
		return nil, err
	}
	if err := uc.d.Budgets.Create(ctx, b, userID, MaxBudgets); err != nil {
		return nil, err
	}
	recordChange(ctx, uc.d.Txs, auditObjectBudget, b.ID, b.Name, auditCreate, nil, budgetSnapshot(b))
	return uc.get(ctx, b.ID)
}

// Update 修改预算（乐观锁）。范围与币种不可改：已发出的告警是按原范围算的，要换范围请新建一个。
func (uc *BudgetUsecase) Update(ctx context.Context, userID string, b *Budget) (*Budget, error) {
	before, err := uc.get(ctx, b.ID)
	if err != nil {
		return nil, err
	}
	if b.Currency == "" {
		b.Currency = before.Currency
	}
	if b.ScopeKind != before.ScopeKind || b.ScopeID != before.ScopeID || b.Currency != before.Currency {
		return nil, Detail(ErrInvalidArgument, "the scope and currency of a budget cannot be changed")
	}
	if err := uc.normalize(ctx, b); err != nil {
		return nil, err
	}
	if err := uc.d.Budgets.Update(ctx, b, userID); err != nil {
		return nil, err
	}
	recordChange(ctx, uc.d.Txs, auditObjectBudget, b.ID, b.Name, auditUpdate, budgetSnapshot(before), budgetSnapshot(b))
	return uc.get(ctx, b.ID)
}

// Delete 删除预算。
func (uc *BudgetUsecase) Delete(ctx context.Context, userID, id string) error {
	before, err := uc.get(ctx, id)
	if err != nil {
		return err
	}
	if err := uc.d.Budgets.Delete(ctx, id, userID); err != nil {
		return err
	}
	recordChange(ctx, uc.d.Txs, auditObjectBudget, id, before.Name, auditDelete, budgetSnapshot(before), nil)
	return nil
}

// get 取一个预算并填好范围名称与当月进度。
func (uc *BudgetUsecase) get(ctx context.Context, id string) (*Budget, error) {
	b, err := uc.d.Budgets.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := uc.fillScopeNames(ctx, []*Budget{b}); err != nil {
		return nil, err
	}
	month, err := uc.d.Budgets.CurrentMonth(ctx, BillingTimezone)
	if err != nil {
		return nil, err
	}
	return b, uc.fillProgress(ctx, b, month, true)
}

// budgetSnapshot 预算的变更记录快照。
func budgetSnapshot(b *Budget) map[string]any {
	thresholds := make([]any, len(b.Thresholds))
	for i, t := range b.Thresholds {
		thresholds[i] = t
	}
	users := make([]any, len(b.NotifyUserIDs))
	for i, u := range b.NotifyUserIDs {
		users[i] = u
	}
	return map[string]any{
		"name": b.Name, "scope": scopeText(b), "amount": b.Amount.String(), "currency": b.Currency,
		"thresholds": thresholds, "forecast": b.Forecast, "notify_user_ids": users,
		"enabled": b.Enabled, "description": b.Description,
	}
}

// scopeText 预算范围的中文说明。
func scopeText(b *Budget) string {
	switch b.ScopeKind {
	case BudgetAccount:
		return "账单账号 " + b.ScopeName
	case BudgetDept:
		return "部门 " + b.ScopeName
	}
	return "全部成本"
}

// percentOf spent 占 budget 的百分比（向下取整）；用大数算，金额乘 100 可能超出 int64。
func percentOf(spent, budget Amount) int64 {
	if budget <= 0 || spent <= 0 {
		return 0
	}
	p := new(big.Int).Mul(big.NewInt(int64(spent)), big.NewInt(100))
	p.Quo(p, big.NewInt(int64(budget)))
	if !p.IsInt64() {
		return 1<<63 - 1
	}
	return p.Int64()
}

// Evaluate 评估全部启用的预算，越过阈值或预测超支的发通知；返回发出的通知数。
//
// 多实例并发安全：每一档告警先在事务里登记门闩（主键冲突 = 已发过），登记成功才写通知事件，两者同事务。
// 一次越过多档只发最高的一档（其余各档也登记，不再补发）。
func (uc *BudgetUsecase) Evaluate(ctx context.Context) (int, error) {
	list, err := uc.d.Budgets.List(ctx)
	if err != nil {
		return 0, err
	}
	month, err := uc.d.Budgets.CurrentMonth(ctx, BillingTimezone)
	if err != nil {
		return 0, err
	}
	today, err := uc.d.Reports.Today(ctx, BillingTimezone)
	if err != nil {
		return 0, err
	}
	months := []time.Time{month}
	if today.Day() <= budgetGraceDays {
		months = append(months, month.AddDate(0, -1, 0))
	}
	if err := uc.fillScopeNames(ctx, list); err != nil {
		return 0, err
	}
	sent := 0
	for _, b := range list {
		if !b.Enabled {
			continue
		}
		for _, m := range months {
			if err := ctx.Err(); err != nil {
				return sent, err
			}
			current := m.Equal(month)
			if err := uc.fillProgress(ctx, b, m, current); err != nil {
				return sent, err
			}
			if b.DataDay.IsZero() {
				continue
			}
			n, err := uc.alert(ctx, b, current)
			if err != nil {
				return sent, err
			}
			sent += n
		}
	}
	return sent, nil
}

// alert 对一个已算好进度的预算登记并发出告警；返回发出的通知数。
func (uc *BudgetUsecase) alert(ctx context.Context, b *Budget, current bool) (int, error) {
	percent := percentOf(b.Spent, b.Amount)
	var crossed []int32
	for _, t := range b.Thresholds {
		if percent >= int64(t) {
			crossed = append(crossed, t)
		}
	}
	// 预测告警：只对当前月、实际金额还没到预算时有意义（到了就由阈值告警负责）。
	forecast := current && b.Forecast && b.Spent < b.Amount && b.ForecastValue > b.Amount
	if len(crossed) == 0 && !forecast {
		return 0, nil
	}
	sent := 0
	err := uc.d.Txs.WithinTx(ctx, func(tx txrun.Tx) error {
		sent = 0
		base := events.CostBudget{
			BudgetID: b.ID, BudgetName: b.Name, ScopeText: scopeText(b), Month: FormatMonth(b.Month), DataDay: FormatDay(b.DataDay),
			Amount: b.Spent.String(), BudgetAmount: b.Amount.String(), Currency: b.Currency, Percent: percent,
		}
		var top int32
		for _, t := range crossed {
			fresh, err := uc.d.Budgets.MarkAlert(ctx, tx, b.ID, b.Month, AlertActual, t, b.Spent)
			if err != nil {
				return err
			}
			if fresh {
				top = max(top, t)
			}
		}
		if top > 0 {
			title := fmt.Sprintf("成本预算告警：%s 已用 %d%%", b.Name, percent)
			if err := uc.notify(ctx, tx, b, title, fmt.Sprintf("actual.%d", top), events.CostBudgetExceeded{CostBudget: base, Threshold: top}); err != nil {
				return err
			}
			sent++
		}
		if forecast {
			fresh, err := uc.d.Budgets.MarkAlert(ctx, tx, b.ID, b.Month, AlertForecast, 100, b.ForecastValue)
			if err != nil {
				return err
			}
			if fresh {
				title := fmt.Sprintf("成本预算预警：%s 预计月末超出预算", b.Name)
				if err := uc.notify(ctx, tx, b, title, "forecast", events.CostBudgetForecast{CostBudget: base, Forecast: b.ForecastValue.String()}); err != nil {
					return err
				}
				sent++
			}
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	if sent > 0 {
		uc.d.Log.InfoContext(ctx, "cost budget alert sent", "budget_id", b.ID, "month", FormatMonth(b.Month), "percent", percent, "events", sent)
	}
	return sent, nil
}

// notify 同事务写一条预算告警事件。预算上填了通知对象就发给他们，否则交给路由决定。
func (uc *BudgetUsecase) notify(ctx context.Context, tx txrun.Tx, b *Budget, title, kind string, payload events.Payload) error {
	var recipients []string
	if len(b.NotifyUserIDs) > 0 {
		recipients = b.NotifyUserIDs
	}
	_, err := uc.d.Notifier.NotifyEvent(ctx, tx, biznotify.Notice{
		BizID: notifyBiz, Title: truncate(title, 255), Payload: payload, Recipients: recipients,
		GroupKey: "cost.budget." + b.ID,
		DedupKey: fmt.Sprintf("cost.budget.%s.%s.%s", b.ID, FormatMonth(b.Month), kind),
	})
	return err
}
