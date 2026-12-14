package biz

import (
	"context"
	"testing"
	"time"
)

// rangeRepo 按查询的起止日期与「只看用量类」回答 Sum 的报表仓储替身。
type rangeRepo struct {
	ReportRepo
	sums map[string]Amount
}

func (r *rangeRepo) Sum(_ context.Context, q Query) (Amount, error) {
	key := FormatDay(q.Start) + ".." + FormatDay(q.End)
	if q.ChargeUsageOnly {
		key += ".usage"
	}
	return r.sums[key], nil
}

func TestBudgetPeriod(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		period     int32
		month      string
		start, end string
		text       string
	}{
		{BudgetMonthly, "2026-05-01", "2026-05-01", "2026-05-31", "2026-05"},
		{BudgetMonthly, "2026-02-01", "2026-02-01", "2026-02-28", "2026-02"},
		{BudgetQuarterly, "2026-05-01", "2026-04-01", "2026-06-30", "2026 年第 2 季度"},
		{BudgetQuarterly, "2026-12-01", "2026-10-01", "2026-12-31", "2026 年第 4 季度"},
		{BudgetYearly, "2026-07-01", "2026-01-01", "2026-12-31", "2026 年"},
	} {
		start, end := budgetPeriod(tc.period, day(tc.month))
		if !start.Equal(day(tc.start)) || !end.Equal(day(tc.end)) {
			t.Errorf("budgetPeriod(%d, %s) = %s..%s, want %s..%s", tc.period, tc.month, FormatDay(start), FormatDay(end), tc.start, tc.end)
		}
		if got := periodText(tc.period, start); got != tc.text {
			t.Errorf("periodText(%d, %s) = %q, want %q", tc.period, tc.start, got, tc.text)
		}
	}
}

// 按上月形状预测：上月到同一天为止占全月 40%，本月至今用量类 400 → 全月用量类估 1000，加上非用量类 100。
func TestForecastMonthByShape(t *testing.T) {
	t.Parallel()
	month := Query{Start: day("2026-11-01"), End: day("2026-11-30"), Currency: "CNY", Metric: MetricBilled}
	repo := &rangeRepo{sums: map[string]Amount{
		"2026-10-01..2026-10-31.usage": amt("2000"),
		"2026-10-01..2026-10-10.usage": amt("800"),
		"2026-11-01..2026-11-10.usage": amt("400"),
		"2026-11-04..2026-11-10.usage": amt("280"),
	}}
	got, err := forecastMonth(context.Background(), repo, month, day("2026-11-10"), amt("500"))
	if err != nil || got != amt("1100") {
		t.Errorf("forecast by shape = %s, %v; want 1100.00", got, err)
	}
	// 上月到同一天的占比不足 25%：退回日均外推（窗口 11-04..11-10 日均 40 × 剩余 20 天）。
	repo.sums["2026-10-01..2026-10-10.usage"] = amt("300")
	if got, _ = forecastMonth(context.Background(), repo, month, day("2026-11-10"), amt("500")); got != amt("1300") {
		t.Errorf("forecast with a weak shape = %s, want 1300.00 (linear)", got)
	}
	// 本月数据不足 3 天：退回日均外推。
	repo.sums["2026-10-01..2026-10-02.usage"] = amt("1000")
	repo.sums["2026-11-01..2026-11-02.usage"] = amt("20")
	if got, _ = forecastMonth(context.Background(), repo, month, day("2026-11-02"), amt("20")); got != amt("300") {
		t.Errorf("forecast with 2 days of data = %s, want 300.00 (linear)", got)
	}
}

// 季度预算的期末预测 = 本期已发生 + 数据截止月的剩余预测 + 后面整月各按该月预测估。
func TestFillBudgetProgress_Quarter(t *testing.T) {
	t.Parallel()
	repo := &rangeRepo{sums: map[string]Amount{
		"2026-10-01..2026-12-31":       amt("1500"), // 本期已发生
		"2026-11-01..2026-11-30":       amt("500"),  // 数据截止月至今
		"2026-11-04..2026-11-10.usage": amt("70"),   // 日均 10，剩余 20 天 → 本月预测 700
	}}
	b := &Budget{Period: BudgetQuarterly, Amount: amt("3000"), Currency: "CNY"}
	last := &lastDayRepo{rangeRepo: repo, last: day("2026-11-10")}
	if err := fillBudgetProgress(context.Background(), last, nil, b, day("2026-11-01"), true); err != nil {
		t.Fatalf("fillBudgetProgress() error = %v", err)
	}
	if !b.Month.Equal(day("2026-10-01")) || !b.PeriodEnd.Equal(day("2026-12-31")) || b.Spent != amt("1500") {
		t.Errorf("progress = %s..%s spent %s", FormatDay(b.Month), FormatDay(b.PeriodEnd), b.Spent)
	}
	// 1500 + (700 − 500) + 1 × 700 = 2400
	if b.ForecastValue != amt("2400") {
		t.Errorf("quarter forecast = %s, want 2400.00", b.ForecastValue)
	}
}

// lastDayRepo 给 rangeRepo 补上 LastDay。
type lastDayRepo struct {
	*rangeRepo
	last time.Time
}

func (r *lastDayRepo) LastDay(context.Context, Query) (time.Time, error) { return r.last, nil }
