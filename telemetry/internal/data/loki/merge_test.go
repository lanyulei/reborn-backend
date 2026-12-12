package loki

import (
	"fmt"
	"strings"
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// mk 造一行：id 是 name 的十六进制，右边补 0 到 32 个字符（游标取前 16 个）。
func mk(ts int64, name string) row {
	id := fmt.Sprintf("%x", name)
	return row{ts: ts, id: id + strings.Repeat("0", 32-len(id))}
}

func names(rows []row) string {
	out := make([]string, len(rows))
	for i, r := range rows {
		var raw []byte
		_, _ = fmt.Sscanf(r.id, "%x", &raw)
		out[i] = fmt.Sprintf("%d%s", r.ts, strings.TrimRight(string(raw), "\x00"))
	}
	return strings.Join(out, " ")
}

func TestCursor(t *testing.T) {
	t.Parallel()
	c := cursor{asc: true, ts: 1797065660757072896, seen: []string{"00000000000000aa", "ffffffffffffffff"}, done: 300}
	got, err := decodeCursor(encodeCursor(c), true)
	if err != nil || got.ts != c.ts || got.done != 300 || !got.asc || strings.Join(got.seen, ",") != strings.Join(c.seen, ",") {
		t.Fatalf("round trip = %+v, %v", got, err)
	}
	if nilCur, err := decodeCursor("", false); nilCur != nil || err != nil {
		t.Fatalf("empty cursor = %v, %v", nilCur, err)
	}
	enc := encodeCursor(c)
	for _, bad := range []string{"x", "####", enc[:len(enc)-3], enc + "AAAA", "AAAAAAAAAAAAAAAAAAAA"} {
		if _, err := decodeCursor(bad, true); tc.ReasonOf(err) != tc.ReasonQueryInvalid {
			t.Fatalf("decodeCursor(%q) = %v", bad, err)
		}
	}
	// 方向不一致的游标不接受。
	if _, err := decodeCursor(enc, false); tc.ReasonOf(err) != tc.ReasonQueryInvalid {
		t.Fatalf("direction mismatch = %v", err)
	}

	// 下一页游标：带上边界时间戳上本页返回的行；整页都在上一页的边界上时，之前的行继续带着。
	rows := []row{mk(9, "a"), mk(7, "b"), mk(7, "c")}
	next := nextCursor(nil, rows, false, 3)
	if next.ts != 7 || len(next.seen) != 2 || !next.has(rows[1].id) || !next.has(rows[2].id) || next.has(rows[0].id) {
		t.Fatalf("next = %+v", next)
	}
	next2 := nextCursor(&next, []row{mk(7, "d")}, false, 4)
	if next2.ts != 7 || len(next2.seen) != 3 || !next2.has(rows[1].id) || next2.done != 4 {
		t.Fatalf("next2 = %+v", next2)
	}
	// 同一纳秒上的行多到放不下：越过该时间戳。
	var crowd []row
	for i := 0; i <= maxCursorSeen; i++ {
		crowd = append(crowd, mk(5, fmt.Sprint(i)))
	}
	if over := nextCursor(nil, crowd, true, 0); over.ts != 6 || len(over.seen) != 0 {
		t.Fatalf("overflow asc = %+v", over)
	}
	if over := nextCursor(nil, crowd, false, 0); over.ts != 4 || len(over.seen) != 0 {
		t.Fatalf("overflow desc = %+v", over)
	}
}

func TestMergeRows(t *testing.T) {
	t.Parallel()
	// 两个计划（Grant 有重叠：b 两边都有），倒序。
	p1 := page{rows: []row{mk(9, "a"), mk(8, "b"), mk(6, "c")}}
	p2 := page{rows: []row{mk(8, "b"), mk(7, "d"), mk(5, "e")}}
	out, more := mergeRows([]page{p1, p2}, false, nil, 10)
	if names(out) != "9a 8b 7d 6c 5e" || more {
		t.Fatalf("merge = %s, more=%v", names(out), more)
	}
	// 取够 limit 就停。
	if out, more = mergeRows([]page{p1, p2}, false, nil, 3); names(out) != "9a 8b 7d" || !more {
		t.Fatalf("limit = %s, more=%v", names(out), more)
	}
	// 水位：p1 取满了（最后一行 6），它在 6 之后可能还有没取回来的行——p2 的 5e 不能越过去。
	p1.full = true
	if out, more = mergeRows([]page{p1, p2}, false, nil, 10); names(out) != "9a 8b 7d 6c" || !more {
		t.Fatalf("watermark = %s, more=%v", names(out), more)
	}
	// 正序同理。
	a1 := page{rows: []row{mk(1, "a"), mk(3, "b")}, full: true}
	a2 := page{rows: []row{mk(2, "c"), mk(3, "d"), mk(4, "e")}}
	if out, more = mergeRows([]page{a1, a2}, true, nil, 10); names(out) != "1a 2c 3b 3d" || !more {
		t.Fatalf("asc watermark = %s, more=%v", names(out), more)
	}
	// 游标：边界时间戳上已返回过的行剔掉，同一时间戳的其它行保留。
	cur := &cursor{ts: 8, seen: []string{mk(8, "b").id[:2*seenKeyLen]}}
	p3 := page{rows: []row{mk(8, "b"), mk(8, "x"), mk(7, "d")}}
	if out, more = mergeRows([]page{p3}, false, cur, 10); names(out) != "8x 7d" || more {
		t.Fatalf("cursor = %s, more=%v", names(out), more)
	}
}

// 同一时间戳上有很多行时，用游标一页页翻到头：不重不漏。后端用一个按 Loki 语义实现的假查询代替。
func TestPagingOverTies(t *testing.T) {
	t.Parallel()
	var all []row
	for i := 0; i < 40; i++ {
		all = append(all, mk(int64(100+i/13), fmt.Sprintf("r%02d", i))) // 每个时间戳 13 行
	}
	for _, asc := range []bool{false, true} {
		for _, limit := range []int{1, 5, 13, 14, 100} {
			seen := map[string]int{}
			var cur *cursor
			for pageNo := 0; ; pageNo++ {
				if pageNo > 100 {
					t.Fatalf("asc=%v limit=%d: paging does not terminate", asc, limit)
				}
				start, end := int64(0), int64(1000)
				fetch := limit
				if cur != nil {
					fetch += len(cur.seen)
					if asc {
						start = cur.ts
					} else {
						end = cur.ts + 1
					}
				}
				// 假后端：[start, end) 内按方向取前 fetch 行；同一时间戳内的次序故意每次不同。
				var hit []row
				for i := range all {
					r := all[(i+pageNo*7)%len(all)]
					if r.ts >= start && r.ts < end {
						hit = append(hit, r)
					}
				}
				pg := page{rows: firstByTime(hit, asc, fetch), full: len(hit) >= fetch}
				rows, more := mergeRows([]page{pg}, asc, cur, limit)
				for _, r := range rows {
					seen[r.id]++
				}
				if !more || len(rows) == 0 {
					break
				}
				next := nextCursor(cur, rows, asc, 0)
				dec, err := decodeCursor(encodeCursor(next), asc)
				if err != nil {
					t.Fatal(err)
				}
				cur = dec
			}
			if len(seen) != len(all) {
				t.Fatalf("asc=%v limit=%d: got %d distinct rows, want %d", asc, limit, len(seen), len(all))
			}
			for id, n := range seen {
				if n != 1 {
					t.Fatalf("asc=%v limit=%d: row %s returned %d times", asc, limit, id, n)
				}
			}
		}
	}
}

// firstByTime 按时间方向取前 n 行；同一时间戳内保持传入的次序（模拟 Loki 在并列时任意取舍）。
func firstByTime(rows []row, asc bool, n int) []row {
	out := append([]row{}, rows...)
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && (asc && out[j].ts < out[j-1].ts || !asc && out[j].ts > out[j-1].ts); j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out[:min(n, len(out))]
}

func TestHistogramSegments(t *testing.T) {
	t.Parallel()
	const iv = 10_000
	cases := []struct {
		from, to int64
		want     []segment
	}{
		// 恰好对齐：一次 query_range。
		{20_000, 50_000, []segment{{startMs: 30_000, endMs: 50_000, rangeMs: iv}}},
		// 首尾都不完整：两次即时查询 + 中间的完整桶。
		{23_000, 57_000, []segment{
			{instant: true, bucketMs: 20_000, endMs: 30_000, rangeMs: 7_000},
			{instant: true, bucketMs: 50_000, endMs: 57_000, rangeMs: 7_000},
			{startMs: 40_000, endMs: 50_000, rangeMs: iv},
		}},
		// 相邻两个不完整的桶：没有中间段。
		{23_000, 37_000, []segment{
			{instant: true, bucketMs: 20_000, endMs: 30_000, rangeMs: 7_000},
			{instant: true, bucketMs: 30_000, endMs: 37_000, rangeMs: 7_000},
		}},
		// 落在同一个桶里。
		{23_000, 27_000, []segment{{instant: true, bucketMs: 20_000, endMs: 27_000, rangeMs: 4_000}}},
	}
	for _, c := range cases {
		got := histogramSegments(c.from, c.to, iv)
		if fmt.Sprint(got) != fmt.Sprint(c.want) {
			t.Fatalf("segments(%d, %d)\n got %+v\nwant %+v", c.from, c.to, got, c.want)
		}
		// 各段的范围加起来恰好覆盖 [from, to)。
		var covered int64
		for _, s := range got {
			if s.instant {
				covered += s.rangeMs
			} else {
				covered += s.endMs - s.startMs + s.rangeMs
			}
		}
		if covered != c.to-c.from {
			t.Fatalf("segments(%d, %d) cover %dms", c.from, c.to, covered)
		}
	}

	// 累加：多个计划的结果相加，空级别只计总数，没有数据的桶补 0。
	h := newHistogram()
	h.add(20_000, "error", 2)
	h.add(20_000, "error", 3)
	h.add(20_000, "", 1)
	h.add(40_000, "info", 4)
	res := h.result(23_000, 57_000, iv)
	if len(res.Buckets) != 4 || res.Buckets[0].Total != 6 || res.Buckets[0].ByLevel["error"] != 5 || res.Buckets[1].Total != 0 ||
		res.Buckets[2].ByLevel["info"] != 4 || res.Buckets[3].TsMs != 50_000 {
		t.Fatalf("histogram = %+v", res)
	}
	if vals := mergeValues([][]string{{"b", "a"}, {"c", "a", ""}}); len(vals) != 3 || vals[0].Value != "a" || vals[2].Value != "c" || vals[0].Count != 0 {
		t.Fatalf("mergeValues = %+v", vals)
	}
}

func TestStatusError(t *testing.T) {
	t.Parallel()
	cases := []struct {
		status int
		body   string
		reason string
	}{
		{400, `parse error at line 1, col 5: syntax error: unexpected IDENTIFIER`, tc.ReasonQueryInvalid},
		{400, `max entries limit per query exceeded, limit > max_entries_limit (6000 > 5000)`, tc.ReasonQueryInvalid},
		{400, `the query time range exceeds the limit (query length: 800h0m0s, limit: 721h0m0s)`, tc.ReasonRangeTooLarge},
		{500, `too many outstanding requests`, tc.ReasonBusy},
		{429, `Too Many Requests`, tc.ReasonBusy},
		{504, ``, tc.ReasonQueryTimeout},
		{500, `context deadline exceeded`, tc.ReasonQueryTimeout},
		{401, `no org id`, tc.ReasonDatasourceUnreachable},
		{404, `404 page not found`, tc.ReasonDatasourceUnreachable},
		{503, `Ingester not ready`, tc.ReasonDatasourceUnreachable},
	}
	for _, c := range cases {
		if err := statusError(c.status, []byte(c.body)); tc.ReasonOf(err) != c.reason {
			t.Fatalf("statusError(%d, %q) = %v, want %s", c.status, c.body, err, c.reason)
		}
	}
	if n := maxEntriesOf(statusError(400, []byte(cases[1].body))); n != 5000 {
		t.Fatalf("maxEntriesOf = %d", n)
	}
	if n := maxEntriesOf(statusError(400, []byte(cases[0].body))); n != 0 {
		t.Fatalf("maxEntriesOf(parse error) = %d", n)
	}
}
