package loki

import (
	"cmp"
	"slices"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// 多个范围计划（Grant）各查一次之后的归并：行按时间归并、按行标识去重；聚合类结果相加。都是纯函数。

// row 一行日志连同归并要用的键。
type row struct {
	ts  int64
	id  string
	log tc.LogRow
}

// page 一个计划查回来的一页。
type page struct {
	rows []row
	// full 后端返回的行数达到了请求的上限：这个计划在最后一行之后可能还有数据。
	full bool
}

// mergeRows 把各计划的页归并成一页：剔掉游标里已返回过的行，按行标识去重（Grant 之间可以重叠），
// 按时间排好，取前 limit 行。more 表示还有下一页。
//
// 「水位」：一个取满了的页只保证到它最后一行的时间为止是完整的，更远处可能还有没取回来的行。归并结果里
// 超过任何一个满页水位的行都不能要（否则会越过那个计划还没返回的行），留给下一页。水位时间戳上的行可以要：
// 下一页从该时间戳（含）继续查，靠游标里的行标识去重。
func mergeRows(pages []page, asc bool, cur *cursor, limit int) (out []row, more bool) {
	order := func(a, b int64) int {
		if asc {
			return cmp.Compare(a, b)
		}
		return cmp.Compare(b, a)
	}
	var mark *int64
	seen := map[string]bool{}
	for _, p := range pages {
		if p.full && len(p.rows) > 0 {
			more = true
			last := p.rows[0].ts
			for _, r := range p.rows {
				if order(r.ts, last) > 0 {
					last = r.ts
				}
			}
			if mark == nil || order(last, *mark) < 0 {
				mark = &last
			}
		}
		for _, r := range p.rows {
			if seen[r.id] || cur != nil && r.ts == cur.ts && cur.has(r.id) {
				continue
			}
			seen[r.id] = true
			out = append(out, r)
		}
	}
	slices.SortFunc(out, func(a, b row) int {
		if d := order(a.ts, b.ts); d != 0 {
			return d
		}
		return cmp.Compare(a.id, b.id)
	})
	if mark != nil {
		out = slices.DeleteFunc(out, func(r row) bool { return order(r.ts, *mark) > 0 })
	}
	if len(out) > limit {
		out, more = out[:limit], true
	}
	return out, more
}

// histogram 直方图的累加器：桶起点（毫秒）→ 总数与各级别的数量。
type histogram struct {
	total   map[int64]int64
	byLevel map[int64]map[string]int64
}

func newHistogram() *histogram {
	return &histogram{total: map[int64]int64{}, byLevel: map[int64]map[string]int64{}}
}

// add 往一个桶里加 n 行；level 为空只计总数。各计划、各时间段的结果都加到同一个累加器上。
func (h *histogram) add(bucketMs int64, level string, n int64) {
	if n <= 0 {
		return
	}
	h.total[bucketMs] += n
	if level == "" {
		return
	}
	if h.byLevel[bucketMs] == nil {
		h.byLevel[bucketMs] = map[string]int64{}
	}
	h.byLevel[bucketMs][level] += n
}

// result 输出 [fromMs, toMs) 覆盖到的全部桶（没有数据的桶为 0），按时间升序。
func (h *histogram) result(fromMs, toMs, intervalMs int64) *tc.HistogramResult {
	res := &tc.HistogramResult{IntervalMs: intervalMs, Buckets: []tc.HistogramBucket{}}
	for b := fromMs / intervalMs * intervalMs; b < toMs; b += intervalMs {
		res.Buckets = append(res.Buckets, tc.HistogramBucket{TsMs: b, Total: h.total[b], ByLevel: h.byLevel[b]})
	}
	return res
}

// mergeValues 各计划的标签取值取并集，按字典序。Loki 的标签取值接口只给取值、不给出现次数，
// 所以 Count 一律为 0（未知），顺序也就不是「按次数降序」而是字典序。
func mergeValues(lists [][]string) []tc.FieldValue {
	var all []string
	for _, l := range lists {
		all = append(all, l...)
	}
	slices.Sort(all)
	all = slices.Compact(all)
	out := make([]tc.FieldValue, 0, len(all))
	for _, v := range all {
		if v != "" {
			out = append(out, tc.FieldValue{Value: v})
		}
	}
	return out
}
