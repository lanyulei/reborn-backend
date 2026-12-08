package biz

import (
	"testing"
	"time"
)

// 趋势补桶：按时区的自然日 / 周取桶起点，范围内没有故障的桶补零，已有的桶原样保留。
func TestFillTrend(t *testing.T) {
	sh, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	day := func(d int) time.Time { return time.Date(2026, 12, d, 0, 0, 0, 0, time.UTC) }
	// 上海 12-01 00:00 到 12-04 00:00（开区间）= 三个自然日。
	r := StatsRange{Start: time.Date(2026, 11, 30, 16, 0, 0, 0, time.UTC), End: time.Date(2026, 12, 3, 16, 0, 0, 0, time.UTC)}
	got := fillTrend([]*TrendPoint{{Bucket: day(2), Total: 5}}, r, "day", sh)
	if len(got) != 3 || !got[0].Bucket.Equal(day(1)) || got[1].Total != 5 || !got[2].Bucket.Equal(day(3)) || got[0].BySev == nil {
		t.Fatalf("day buckets = %+v", got)
	}
	// 2026-12-01 是周二：所在周从 11-30（周一）起。
	week := fillTrend(nil, r, "week", sh)
	if len(week) != 1 || !week[0].Bucket.Equal(time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("week buckets = %+v", week)
	}
}
