package biz

import (
	"cmp"
	"slices"
)

// sortDayBills 归并结果按固定顺序排好（计费日、资源键、类别）：map 的遍历顺序不定，入库与测试都要确定的顺序，
// 同一批资源按同一顺序 upsert 也避免两个事务互相等行锁。
func sortDayBills(days []*DayBill) {
	slices.SortFunc(days, func(a, b *DayBill) int { return a.Day.Compare(b.Day) })
	for _, d := range days {
		slices.SortFunc(d.Resources, func(a, b *ResourceDim) int { return compareResourceKey(a.ResourceKey, b.ResourceKey) })
		slices.SortFunc(d.Lines, func(a, b *Line) int {
			if c := compareResourceKey(a.ResourceKey, b.ResourceKey); c != 0 {
				return c
			}
			if c := cmp.Compare(a.Charge, b.Charge); c != 0 {
				return c
			}
			return cmp.Compare(a.Pricing, b.Pricing)
		})
	}
}

func compareResourceKey(a, b ResourceKey) int {
	if c := cmp.Compare(a.ServiceCode, b.ServiceCode); c != 0 {
		return c
	}
	if c := cmp.Compare(a.Region, b.Region); c != 0 {
		return c
	}
	return cmp.Compare(a.ResourceID, b.ResourceID)
}
