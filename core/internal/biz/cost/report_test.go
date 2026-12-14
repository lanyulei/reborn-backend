package biz

import (
	"context"
	"testing"
	"time"
)

// 走势：没有数据的周期补 0；按维度分组时取金额大的前 N 条，其余合并成 KeyOther；各线的合计等于总合计。
func TestBuildSeries(t *testing.T) {
	t.Parallel()
	periods := []time.Time{day("2026-11-01"), day("2026-11-02"), day("2026-11-03")}
	rows := []SeriesRow{
		{Period: periods[0], Key: "ecs", Name: "云服务器", Amount: amt("10")},
		{Period: periods[2], Key: "ecs", Amount: amt("5")},
		{Period: periods[1], Key: "rds", Amount: amt("20")},
		{Period: periods[0], Key: "oss", Amount: amt("1")},
		{Period: periods[2], Key: "cdn", Amount: amt("2")},
		{Period: day("2026-12-01"), Key: "ecs", Amount: amt("999")}, // 范围外的行忽略
	}
	series, total := buildSeries(rows, periods, DimService, 2)
	if total != amt("38") {
		t.Errorf("total = %s, want 38.00", total)
	}
	if len(series) != 3 || series[0].Key != "rds" || series[1].Key != "ecs" || series[2].Key != KeyOther {
		t.Fatalf("series = %+v, want rds, ecs, other", series)
	}
	if series[1].Name != "云服务器" || series[1].Points[0].Amount != amt("10") || series[1].Points[1].Amount != 0 || series[1].Points[2].Amount != amt("5") {
		t.Errorf("ecs series = %+v", series[1])
	}
	if series[2].Total != amt("3") || series[2].Points[0].Amount != amt("1") || series[2].Points[2].Amount != amt("2") {
		t.Errorf("other series = %+v", series[2])
	}
	var sum Amount
	for _, s := range series {
		sum += s.Total
	}
	if sum != total {
		t.Errorf("sum of series = %s, total = %s", sum, total)
	}

	single, total := buildSeries(nil, periods, DimNone, 8)
	if len(single) != 1 || len(single[0].Points) != 3 || total != 0 {
		t.Errorf("empty trend = %+v, want one zero-filled series", single)
	}
}

// sumRepo 只实现 Sum 的报表仓储替身（其余方法不会被调到）。
type sumRepo struct {
	ReportRepo
	got Query
	sum Amount
}

func (r *sumRepo) Sum(_ context.Context, q Query) (Amount, error) {
	r.got = q
	return r.sum, nil
}

// 月末预测 = 月初至今 + 最近至多 7 天用量类费用的日均 × 剩余天数。
func TestForecastMonth(t *testing.T) {
	t.Parallel()
	month := Query{Start: day("2026-11-01"), End: day("2026-11-30"), Currency: "CNY", Metric: MetricBilled}

	repo := &sumRepo{sum: amt("70")}
	got, err := forecastMonth(context.Background(), repo, month, day("2026-11-10"), amt("500"))
	if err != nil {
		t.Fatalf("forecastMonth() error = %v", err)
	}
	// 窗口 11-04..11-10 共 7 天，日均 10，剩余 20 天。
	if got != amt("700") {
		t.Errorf("forecast = %s, want 700.00", got)
	}
	if !repo.got.ChargeUsageOnly || !repo.got.Start.Equal(day("2026-11-04")) || !repo.got.End.Equal(day("2026-11-10")) {
		t.Errorf("window query = %+v, want usage only over 11-04..11-10", repo.got)
	}

	// 月初只有 3 天数据：窗口不越过月初。
	repo = &sumRepo{sum: amt("30")}
	if got, _ = forecastMonth(context.Background(), repo, month, day("2026-11-03"), amt("30")); got != amt("300") {
		t.Errorf("forecast early in the month = %s, want 300.00", got)
	}
	if !repo.got.Start.Equal(day("2026-11-01")) {
		t.Errorf("window start = %s, want the first day of the month", FormatDay(repo.got.Start))
	}

	// 数据已到月底：预测就是已发生的金额，不再查。
	repo = &sumRepo{sum: amt("999")}
	if got, _ = forecastMonth(context.Background(), repo, month, day("2026-11-30"), amt("123")); got != amt("123") || !repo.got.Start.IsZero() {
		t.Errorf("forecast at month end = %s, want 123.00 without a query", got)
	}

	// 用量类合计为负（退款冲抵）时日均按 0 算。
	repo = &sumRepo{sum: amt("-50")}
	if got, _ = forecastMonth(context.Background(), repo, month, day("2026-11-10"), amt("500")); got != amt("500") {
		t.Errorf("forecast with negative usage = %s, want 500.00", got)
	}
}
