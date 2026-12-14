package biz

import (
	"errors"
	"strings"
	"testing"
)

const focusSample = "\xef\xbb\xbfChargePeriodStart,BilledCost,BillingCurrency,ServiceName,ListCost,ResourceId,ResourceName,RegionId,SubAccountId,ChargeCategory,PricingCategory,Tags,x_Project\n" +
	"2026-11-01T00:00:00Z,12.345678,USD,Amazon EC2,15,i-0abc,web,us-east-1,1111,Usage,Standard,\"{\"\"env\"\":\"\"prod\"\",\"\"n\"\":1}\",shop\n" +
	"2026-11-01,0.5,usd,Amazon EC2,,i-0abc,,us-east-1,1111,Usage,Standard,,\n" +
	"2026-11-02,-3,USD,Amazon EC2,,i-0abc,,us-east-1,1111,Credit,Committed,{},\n" +
	"2026-11-02,1e2,USD,Support,,,,,,Purchase,,,\n"

func TestParseFocus(t *testing.T) {
	t.Parallel()
	b, rows, err := ParseFocus([]byte(focusSample), "USD")
	if err != nil {
		t.Fatalf("ParseFocus() error = %v", err)
	}
	if rows != 4 {
		t.Errorf("rows = %d, want 4", rows)
	}
	days := b.Days()
	if len(days) != 2 {
		t.Fatalf("days = %d, want 2", len(days))
	}
	// 12.345678 + 0.5（没有 ListCost 的行按应付金额算目录价）。
	if days[0].Billed != amt("12.845678") || len(days[0].Lines) != 1 || days[0].Lines[0].List != amt("15.5") {
		t.Errorf("day 1 = billed %s, %d lines, list %s; want 12.845678 / 1 / 15.50", days[0].Billed, len(days[0].Lines), days[0].Lines[0].List)
	}
	res := days[0].Resources[0]
	if res.ResourceID != "i-0abc" || res.ResourceName != "web" || res.Project != "shop" || res.Tags["env"] != "prod" || res.Tags["n"] != "1" {
		t.Errorf("resource = %+v", res)
	}
	if days[1].Billed != amt("97") || len(days[1].Lines) != 2 {
		t.Errorf("day 2 = billed %s, %d lines; want 97.00 / 2", days[1].Billed, len(days[1].Lines))
	}
	for _, l := range days[1].Lines {
		switch l.ServiceCode {
		case "Amazon EC2":
			if l.Charge != ChargeRefund || l.Pricing != PricingSubscription {
				t.Errorf("credit line categories = %d / %d", l.Charge, l.Pricing)
			}
		case "Support":
			if l.Charge != ChargePurchase || l.Pricing != PricingOnDemand {
				t.Errorf("purchase line categories = %d / %d", l.Charge, l.Pricing)
			}
		}
	}
}

// 任何一行不合法整份拒绝，说明里带行号（表头是第 1 行）。
func TestParseFocus_Rejects(t *testing.T) {
	t.Parallel()
	header := "ChargePeriodStart,BilledCost,BillingCurrency,ServiceName\n"
	cases := []struct {
		name, content, currency, want string
	}{
		{"empty file", "", "CNY", "header"},
		{"missing column", "ChargePeriodStart,BilledCost,ServiceName\n2026-11-01,1,ecs\n", "CNY", "billingcurrency"},
		{"no rows", header, "CNY", "no data rows"},
		{"bad date", header + "2026-11-01,1,CNY,ecs\n2026-13-01,1,CNY,ecs\n", "CNY", "row 3"},
		{"bad amount", header + "2026-11-01,1/3,CNY,ecs\n", "CNY", "row 2"},
		{"empty amount", header + "2026-11-01,,CNY,ecs\n", "CNY", "row 2"},
		{"currency mismatch", header + "2026-11-01,1,CNY,ecs\n2026-11-01,1,USD,ecs\n", "CNY", "row 3"},
		{"empty service", header + "2026-11-01,1,CNY,\n", "CNY", "row 2"},
		{"ragged row", header + "2026-11-01,1,CNY\n", "CNY", "row 2"},
		{"bad tags", "ChargePeriodStart,BilledCost,BillingCurrency,ServiceName,Tags\n2026-11-01,1,CNY,ecs,[1]\n", "CNY", "row 2"},
	}
	for _, tc := range cases {
		_, _, err := ParseFocus([]byte(tc.content), tc.currency)
		if !errors.Is(err, ErrImportRejected) || !strings.Contains(strings.ToLower(messageOf(err)), tc.want) {
			t.Errorf("%s: error = %v, want ErrImportRejected mentioning %q", tc.name, err, tc.want)
		}
	}
}
