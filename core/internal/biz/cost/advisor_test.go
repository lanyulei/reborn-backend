package biz

import (
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

// 闲置只认含义明确的状态原文（各家写法不同，不分大小写）；不认识的一律不算。
func TestIdleKind(t *testing.T) {
	t.Parallel()
	cases := []struct {
		model, state string
		want         int32
	}{
		{cmdbcontract.ModelCloudHost, "Stopped", FindingStoppedHost},
		{cmdbcontract.ModelCloudHost, "STOPPED", FindingStoppedHost},
		{cmdbcontract.ModelCloudHost, "SHUTOFF", FindingStoppedHost},
		{cmdbcontract.ModelCloudHost, "Running", 0},
		{cmdbcontract.ModelCloudHost, "Stopping", 0},
		{cmdbcontract.ModelCloudHost, "", 0},
		// 同一个词在不同模型上含义不同：available 对云主机不是闲置。
		{cmdbcontract.ModelCloudHost, "available", 0},
		{cmdbcontract.ModelCloudDisk, "Available", FindingUnattachedDisk},
		{cmdbcontract.ModelCloudDisk, "UNATTACHED", FindingUnattachedDisk},
		{cmdbcontract.ModelCloudDisk, "In_use", 0},
		{cmdbcontract.ModelCloudDisk, "ATTACHED", 0},
		{cmdbcontract.ModelCloudEIP, "UNBIND", FindingUnboundEIP},
		{cmdbcontract.ModelCloudEIP, "unassociated", FindingUnboundEIP},
		{cmdbcontract.ModelCloudEIP, " Available ", FindingUnboundEIP},
		{cmdbcontract.ModelCloudEIP, "InUse", 0},
		{cmdbcontract.ModelCloudEIP, "BIND", 0},
		{cmdbcontract.ModelCloudDatabase, "Stopped", 0},
	}
	for _, tc := range cases {
		if got := idleKind(tc.model, tc.state); got != tc.want {
			t.Errorf("idleKind(%s, %q) = %d, want %d", tc.model, tc.state, got, tc.want)
		}
	}
}

func TestDetect(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 13, 4, 0, 0, 0, time.UTC)
	in := func(d time.Duration) time.Time { return now.Add(d) }
	day := 24 * time.Hour
	cases := []struct {
		name  string
		asset CloudAsset
		want  []int32
	}{
		{"prepaid host expiring in 10 days", CloudAsset{Model: cmdbcontract.ModelCloudHost, ChargeType: "prepaid", ExpireAt: in(10 * day), State: "Running", Synced: true}, []int32{FindingExpiring}},
		{"already expired", CloudAsset{Model: cmdbcontract.ModelCloudDatabase, ChargeType: "prepaid", ExpireAt: in(-2 * day)}, []int32{FindingExpiring}},
		{"outside the scan window", CloudAsset{Model: cmdbcontract.ModelCloudHost, ChargeType: "prepaid", ExpireAt: in(91 * day)}, nil},
		// 按量 / 竞价没有到期一说：个别厂商给的占位日期不算。
		{"postpaid placeholder date", CloudAsset{Model: cmdbcontract.ModelCloudHost, ChargeType: "postpaid", ExpireAt: in(5 * day)}, nil},
		{"spot", CloudAsset{Model: cmdbcontract.ModelCloudHost, ChargeType: "spot", ExpireAt: in(5 * day)}, nil},
		// 付费方式没填但有到期时间（人工录入）：算。
		{"manual with an expiry", CloudAsset{Model: cmdbcontract.ModelCloudDisk, ExpireAt: in(3 * day), State: "Available"}, []int32{FindingExpiring}},
		{"no expiry", CloudAsset{Model: cmdbcontract.ModelCloudHost, ChargeType: "prepaid", State: "Running", Synced: true}, nil},
		{"stopped host", CloudAsset{Model: cmdbcontract.ModelCloudHost, State: "Stopped", Synced: true}, []int32{FindingStoppedHost}},
		// 状态不是采集得来的（人工录入 / 失联 / 久未同步）：不判断闲置。
		{"stale state", CloudAsset{Model: cmdbcontract.ModelCloudHost, State: "Stopped"}, nil},
		{"stopped and expiring", CloudAsset{Model: cmdbcontract.ModelCloudHost, ChargeType: "prepaid", ExpireAt: in(day), State: "Stopped", Synced: true}, []int32{FindingExpiring, FindingStoppedHost}},
		{"unbound eip", CloudAsset{Model: cmdbcontract.ModelCloudEIP, State: "UNBIND", Synced: true}, []int32{FindingUnboundEIP}},
	}
	for _, tc := range cases {
		got := detect(tc.asset, now)
		if len(got) != len(tc.want) {
			t.Errorf("%s: detect() = %v, want %v", tc.name, got, tc.want)
			continue
		}
		for i := range got {
			if got[i] != tc.want[i] {
				t.Errorf("%s: detect() = %v, want %v", tc.name, got, tc.want)
			}
		}
	}
}

// 提醒内容：先到期（越近越靠前，已过期最前）、后闲置（费用高的靠前）；超过上限的只给数量；数量与标题对得上。
func TestBuildDigest(t *testing.T) {
	t.Parallel()
	items := []DigestItem{
		{Kind: FindingUnattachedDisk, Name: "disk-cheap", IdleDays: 9, HasCost: true, Cost: 2_000_000, Currency: "CNY"},
		{Kind: FindingExpiring, Name: "db-1", Provider: "aliyun", Region: "cn-hangzhou", ExternalID: "rm-1", DaysLeft: 6, ExpireDay: "2026-12-19"},
		{Kind: FindingStoppedHost, Name: "host-costly", IdleDays: 8, HasCost: true, Cost: 90_500_000, Currency: "CNY"},
		{Kind: FindingExpiring, Name: "host-gone", DaysLeft: -3, ExpireDay: "2026-12-10"},
		{Kind: FindingExpiring, Name: "eip-today", DaysLeft: 0, ExpireDay: "2026-12-13"},
		{Kind: FindingUnboundEIP, Name: "eip-nocost", IdleDays: 7},
	}
	p := buildDigest("2026-12-13", items)
	if p.ExpiringCount != 2 || p.ExpiredCount != 1 || p.IdleCount != 3 || p.Day != "2026-12-13" {
		t.Fatalf("counts = %+v", p)
	}
	if p.Title != "到期与闲置提醒：3 个资源即将到期或已到期，3 个资源闲置" {
		t.Errorf("title = %q", p.Title)
	}
	lines := strings.Split(p.Summary, "\n")
	want := []string{
		"[即将到期] host-gone 已于 2026-12-10 到期",
		"[即将到期] eip-today 今天到期（2026-12-13）",
		"[即将到期] db-1（aliyun cn-hangzhou rm-1） 将于 2026-12-19 到期，还有 6 天",
		"[已停机的云主机] host-costly 已闲置 8 天，近 30 天费用 90.50 CNY",
		"[未挂载的云硬盘] disk-cheap 已闲置 9 天，近 30 天费用 2.00 CNY",
		"[未绑定的弹性公网 IP] eip-nocost 已闲置 7 天",
	}
	if len(lines) != len(want) {
		t.Fatalf("summary = %q", p.Summary)
	}
	for i := range want {
		if lines[i] != want[i] {
			t.Errorf("line %d = %q\nwant     %q", i, lines[i], want[i])
		}
	}

	many := make([]DigestItem, 0, digestLines+5)
	for range digestLines + 5 {
		many = append(many, DigestItem{Kind: FindingUnboundEIP, Name: "eip", IdleDays: 7})
	}
	p = buildDigest("2026-12-13", many)
	lines = strings.Split(p.Summary, "\n")
	if len(lines) != digestLines+1 || !strings.Contains(lines[digestLines], "另有 5 个") || p.IdleCount != int64(digestLines+5) {
		t.Errorf("truncated summary has %d lines, last = %q", len(lines), lines[len(lines)-1])
	}
	if p.Title != "到期与闲置提醒：25 个资源闲置" {
		t.Errorf("title = %q", p.Title)
	}
}
