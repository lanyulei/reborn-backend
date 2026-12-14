package biz

import (
	"errors"
	"testing"
	"time"
)

func day(s string) time.Time {
	d, err := ParseDay(s)
	if err != nil {
		panic(err)
	}
	return d
}

func amt(s string) Amount {
	a, err := ParseAmount(s)
	if err != nil {
		panic(err)
	}
	return a
}

// 同一天、同一资源、同一费用类别与计费方式的计费项归并成一条；金额精确相加，属性取非空的。
func TestBillBuilder_Merge(t *testing.T) {
	t.Parallel()
	b := NewBillBuilder("CNY")
	d := day("2026-11-03")
	lines := []RawLine{
		{Day: d, ServiceCode: "ecs", Region: "cn-hangzhou", ResourceID: "i-1", Charge: ChargeUsage, Pricing: PricingOnDemand, Billed: amt("0.1"), List: amt("0.2")},
		{
			Day: d, ServiceCode: "ecs", Region: "cn-hangzhou", ResourceID: "i-1", ResourceName: "web-1", Tags: map[string]string{"env": "prod"},
			Charge: ChargeUsage, Pricing: PricingOnDemand, Billed: amt("0.2"), List: amt("0.2"), Currency: "cny",
		},
		{Day: d, ServiceCode: "ecs", Region: "cn-hangzhou", ResourceID: "i-1", Charge: ChargeRefund, Pricing: PricingSubscription, Billed: amt("-5")},
		{Day: d, ServiceCode: "", ResourceID: "", Charge: 99, Pricing: 0, Billed: amt("1.000001")},
		{Day: day("2026-11-04"), ServiceCode: "oss", Billed: amt("3")},
	}
	for i, l := range lines {
		if err := b.Add(l); err != nil {
			t.Fatalf("Add(%d) error = %v", i, err)
		}
	}
	days := b.Days()
	if len(days) != 2 || !days[0].Day.Equal(d) || !days[1].Day.Equal(day("2026-11-04")) {
		t.Fatalf("Days() = %d days, want 2 in order", len(days))
	}
	bill := days[0]
	if bill.RawItems != 4 || len(bill.Lines) != 3 || len(bill.Resources) != 2 {
		t.Fatalf("day 1: items = %d lines = %d resources = %d, want 4 / 3 / 2", bill.RawItems, len(bill.Lines), len(bill.Resources))
	}
	if want := amt("-3.699999"); bill.Billed != want {
		t.Errorf("day 1 billed = %s, want %s", bill.Billed, want)
	}
	var sum Amount
	for _, l := range bill.Lines {
		sum += l.Billed
		if l.ResourceID == "i-1" && l.Charge == ChargeUsage {
			if l.Billed != amt("0.3") || l.List != amt("0.4") || l.Items != 2 {
				t.Errorf("merged line = %s / %s / %d items, want 0.30 / 0.40 / 2", l.Billed, l.List, l.Items)
			}
		}
		if l.ResourceID == "" && (l.ServiceCode != unknownService || l.Charge != ChargeOther || l.Pricing != PricingOther) {
			t.Errorf("line without product = %+v, want unknown service and the fallback categories", l.LineKey)
		}
	}
	if sum != bill.Billed {
		t.Errorf("sum of lines = %s, day total = %s", sum, bill.Billed)
	}
	for _, r := range bill.Resources {
		if r.ResourceID == "i-1" && (r.ResourceName != "web-1" || r.Tags["env"] != "prod") {
			t.Errorf("resource dims = %+v, want name and tags from the item that carried them", r)
		}
	}
	if got := b.Day(day("2026-11-09")); len(got.Lines) != 0 || !got.Day.Equal(day("2026-11-09")) {
		t.Errorf("Day() of an empty day = %+v, want an empty bill", got)
	}
}

func TestBillBuilder_Rejects(t *testing.T) {
	t.Parallel()
	b := NewBillBuilder("CNY")
	if err := b.Add(RawLine{Day: day("2026-11-03"), ServiceCode: "ecs", Currency: "USD"}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("currency mismatch: error = %v, want ErrInvalidArgument", err)
	}
	if err := b.Add(RawLine{ServiceCode: "ecs"}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("missing day: error = %v, want ErrInvalidArgument", err)
	}
	big := Amount(1<<63 - 1)
	if err := b.Add(RawLine{Day: day("2026-11-03"), ServiceCode: "ecs", Billed: big}); err != nil {
		t.Fatalf("Add(max) error = %v", err)
	}
	if err := b.Add(RawLine{Day: day("2026-11-03"), ServiceCode: "ecs", Billed: 1}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("overflow: error = %v, want ErrInvalidArgument", err)
	}
}

func TestTruncate(t *testing.T) {
	t.Parallel()
	if got := truncate("  中文字符\x00  ", 7); got != "中文" {
		t.Errorf("truncate() = %q, want %q (no split rune, no NUL)", got, "中文")
	}
}

func TestCompareTotals(t *testing.T) {
	t.Parallel()
	cases := []struct {
		provider, lines string
		want            int32
	}{
		{"1000.00", "1000.00", CheckMatched},
		{"1000.00", "999.20", CheckMatched},       // 差额不到 1 个币种单位
		{"1000000.00", "999950.00", CheckMatched}, // 万分之一以内
		{"1000.00", "990.00", CheckMismatch},
		{"0", "5.00", CheckMismatch},
		{"-20.00", "-20.50", CheckMatched},
	}
	for _, tc := range cases {
		got, msg := compareTotals(amt(tc.provider), amt(tc.lines))
		if got != tc.want || (got == CheckMismatch) != (msg != "") {
			t.Errorf("compareTotals(%s, %s) = %d %q, want %d", tc.provider, tc.lines, got, msg, tc.want)
		}
	}
}

func TestPercentOf(t *testing.T) {
	t.Parallel()
	if got := percentOf(amt("799.99"), amt("1000")); got != 79 {
		t.Errorf("percentOf = %d, want 79", got)
	}
	if got := percentOf(amt("800"), amt("1000")); got != 80 {
		t.Errorf("percentOf = %d, want 80", got)
	}
	// 金额 × 100 超出 int64 也要算对。
	if got := percentOf(Amount(9e18), Amount(3e18)); got != 300 {
		t.Errorf("percentOf(large) = %d, want 300", got)
	}
	if got := percentOf(-5, amt("10")); got != 0 {
		t.Errorf("percentOf(negative) = %d, want 0", got)
	}
}
