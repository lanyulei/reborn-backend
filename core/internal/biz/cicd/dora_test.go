package biz

import (
	"testing"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

func TestDoraTiers(t *testing.T) {
	f := func(v float64) *float64 { return &v }
	cases := []struct {
		name string
		got  string
		want string
	}{
		{"freq daily", DoraFrequencyTier(1), cc.DoraElite},
		{"freq weekly", DoraFrequencyTier(1.0 / 7), cc.DoraHigh},
		{"freq monthly", DoraFrequencyTier(1.0 / 30), cc.DoraMedium},
		{"freq rare", DoraFrequencyTier(1.0 / 31), cc.DoraLow},
		{"lead none", DoraLeadTimeTier(nil), ""},
		{"lead under a day", DoraLeadTimeTier(f(86399)), cc.DoraElite},
		{"lead a day", DoraLeadTimeTier(f(86400)), cc.DoraHigh},
		{"lead a week", DoraLeadTimeTier(f(7 * 86400)), cc.DoraMedium},
		{"lead a month", DoraLeadTimeTier(f(30 * 86400)), cc.DoraLow},
		{"cfr none", DoraFailureRateTier(nil), ""},
		{"cfr 5%", DoraFailureRateTier(f(0.05)), cc.DoraElite},
		{"cfr 10%", DoraFailureRateTier(f(0.10)), cc.DoraHigh},
		{"cfr 15%", DoraFailureRateTier(f(0.15)), cc.DoraMedium},
		{"cfr 16%", DoraFailureRateTier(f(0.16)), cc.DoraLow},
		{"restore none", DoraRestoreTier(nil), ""},
		{"restore under an hour", DoraRestoreTier(f(3599)), cc.DoraElite},
		{"restore an hour", DoraRestoreTier(f(3600)), cc.DoraHigh},
		{"restore a day", DoraRestoreTier(f(86400)), cc.DoraMedium},
		{"restore a week", DoraRestoreTier(f(7 * 86400)), cc.DoraLow},
	}
	for _, c := range cases {
		if c.got != c.want {
			t.Errorf("%s: got %q, want %q", c.name, c.got, c.want)
		}
	}
}

func TestSummarizeAndFillDora(t *testing.T) {
	// 8 次成功（其中 1 次被回滚）+ 2 次失败，30 天：失败率 3/10，频率 8/30（每周 ≥ 1 次）。
	s := summarizeDora(DoraAgg{Deployments: 8, Failed: 2, RolledBack: 1}, 30)
	if rate := s.FailureRate(); rate == nil || *rate != 0.3 {
		t.Fatalf("failure rate = %v, want 0.3", rate)
	}
	if s.Tiers != (DoraTiers{DeploymentFrequency: cc.DoraHigh, ChangeFailureRate: cc.DoraLow}) {
		t.Fatalf("tiers = %+v", s.Tiers)
	}
	if empty := summarizeDora(DoraAgg{}, 30); empty.Tiers != (DoraTiers{}) || empty.FailureRate() != nil {
		t.Fatalf("empty window must have no tiers: %+v", empty.Tiers)
	}

	// 窗口跨周三到下周二（东八区）：按天 7 桶（含首尾）、按周 2 桶（周一起），已有的桶保留数值。
	start := time.Date(2026, 12, 2, 1, 0, 0, 0, time.UTC) // 周三 09:00 +08
	end := time.Date(2026, 12, 8, 1, 0, 0, 0, time.UTC)   // 下周二 09:00 +08
	days := fillDoraTrend([]DoraBucketAgg{{BucketStart: "2026-12-03", DoraAgg: DoraAgg{Deployments: 4}}}, start, end, DoraBucketDay)
	if len(days) != 7 || days[0].BucketStart != "2026-12-02" || days[1].Deployments != 4 || days[6].BucketStart != "2026-12-08" {
		t.Fatalf("day buckets = %+v", days)
	}
	weeks := fillDoraTrend(nil, start, end, DoraBucketWeek)
	if len(weeks) != 2 || weeks[0].BucketStart != "2026-11-30" || weeks[1].BucketStart != "2026-12-07" {
		t.Fatalf("week buckets = %+v", weeks)
	}
}
