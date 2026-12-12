package loki

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/url"
	"strconv"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
)

// 数量分布：sum by (<级别>) (count_over_time(<日志查询> [<桶宽>]))。
//
// 桶按桶宽的整数倍对齐（与其它适配器一致）。Loki 的 count_over_time 在时刻 t 统计的是 (t-范围, t]，
// 并且 query_range 的求值时刻会被 Loki 对齐到步长的整数倍（实测 3.3：给「桶终点 - 1 纳秒」也是在桶终点求值）。
// 所以：
//   - 中间的完整桶用一次 query_range：在各桶的终点求值，步长 = 范围 = 桶宽；
//   - 首、尾不完整的桶各用一次即时查询，范围取桶内落在时间窗里的那一段——这样首尾的桶不会把时间窗之外的
//     行算进来，直方图的总数与检索的行数对得上。
// 一个计划至多三次查询（时间范围恰好对齐时一次）。
//
// 边界的归属与检索差一个端点：这里每个桶是 (起点, 终点]，整个时间窗是 (from, to]，而检索是 [from, to)。
// 只有时间戳（精确到纳秒）恰好等于某个桶边界 / from / to 的行会受影响：算进前一个桶，或在首尾多一行少一行。
// 求值时刻都取整毫秒，不依赖 Loki 是否保留纳秒精度。

// segment 直方图的一段查询。
type segment struct {
	// instant 即时查询（一个桶）；否则是 query_range（若干完整的桶）。
	instant bool
	// bucketMs 即时查询对应的桶起点。
	bucketMs int64
	// startMs / endMs 求值时刻（即时查询只用 endMs）。
	startMs int64
	endMs   int64
	// rangeMs count_over_time 的范围。
	rangeMs int64
}

// histogramSegments 把 [fromMs, toMs) 按桶宽切成查询段。
func histogramSegments(fromMs, toMs, interval int64) []segment {
	first := fromMs / interval * interval
	last := (toMs - 1) / interval * interval
	if first == last {
		return []segment{{instant: true, bucketMs: first, endMs: toMs, rangeMs: toMs - fromMs}}
	}
	var segs []segment
	midFirst, midLast := first, last
	if fromMs != first {
		segs = append(segs, segment{instant: true, bucketMs: first, endMs: first + interval, rangeMs: first + interval - fromMs})
		midFirst += interval
	}
	if toMs != last+interval {
		segs = append(segs, segment{instant: true, bucketMs: last, endMs: toMs, rangeMs: toMs - last})
		midLast -= interval
	}
	if midFirst <= midLast {
		segs = append(segs, segment{startMs: midFirst + interval, endMs: midLast + interval, rangeMs: interval})
	}
	return segs
}

// series 指标查询结果里的一条序列：matrix 用 Values，vector 用 Value；元素是 [Unix 秒, "数值"]。
type series struct {
	Metric map[string]string    `json:"metric"`
	Values [][2]json.RawMessage `json:"values"`
	Value  *[2]json.RawMessage  `json:"value"`
}

// Histogram 数量分布。聚合结果无法逐行复核，范围只靠注入。多个计划的结果相加——Grant 之间有重叠时
// （例如一个按集群、一个按命名空间），同时满足两者的行会被计两次（已知局限：LogQL 表达不了析取）。
func (a *Adapter) Histogram(ctx context.Context, req *biz.Request, q *tc.LogQuery) (*tc.HistogramResult, error) {
	interval := tc.HistogramInterval(q.FromMs, q.ToMs)
	h := newHistogram()
	plans, err := scopePlans(&req.Target.Spec, req.Scope)
	if err != nil {
		return nil, err
	}
	labels, err := a.labelNames(ctx, req.Target, q.FromMs, q.ToMs)
	if err != nil {
		return nil, err
	}
	src, err := newSource(&req.Target.Spec, labels, q)
	if err != nil {
		return nil, err
	}
	level := resolveLevel(req.Target.Spec.Mapping, src.parser, labels)
	if src.native != nil && level.kind == levelParsed {
		// 原生查询的管道是用户写的，不替他加解析器：退到 Loki 自己识别的级别。
		level = levelRef{levelMeta, detectedLevel}
	}
	type job struct {
		plan plan
		seg  segment
	}
	var jobs []job
	for _, p := range plans {
		for _, s := range histogramSegments(q.FromMs, q.ToMs, interval) {
			jobs = append(jobs, job{p, s})
		}
	}
	if len(jobs) == 0 {
		return h.result(q.FromMs, q.ToMs, interval), nil
	}
	results, err := fanOut(ctx, jobs, func(ctx context.Context, j job) ([]series, error) {
		inner := src.logExpr(j.plan, level.kind == levelParsed) + " [" + strconv.FormatInt(j.seg.rangeMs, 10) + "ms]"
		expr := "sum(count_over_time(" + inner + "))"
		if level.kind != levelNone {
			expr = "sum by (" + level.name + ") (count_over_time(" + inner + "))"
		}
		return a.queryMetric(ctx, req.Target, expr, j.seg, interval)
	})
	if err != nil {
		return nil, err
	}
	for i, list := range results {
		for _, s := range list {
			lvl := s.Metric[level.name]
			if jobs[i].seg.instant {
				if s.Value != nil {
					h.add(jobs[i].seg.bucketMs, lvl, sampleCount(s.Value[1]))
				}
				continue
			}
			for _, v := range s.Values {
				var sec float64
				if json.Unmarshal(v[0], &sec) != nil {
					return nil, errUnparsable
				}
				// 求值时刻是桶的终点：向上取整到桶宽再减一个桶宽就是桶起点。
				ms := int64(math.Round(sec * 1000))
				h.add((ms+interval-1)/interval*interval-interval, lvl, sampleCount(v[1]))
			}
		}
	}
	return h.result(q.FromMs, q.ToMs, interval), nil
}

// queryMetric 发一次指标查询（直方图自己拼的 count_over_time；用户的原生查询不允许是指标查询）。
func (a *Adapter) queryMetric(ctx context.Context, t *biz.Target, expr string, seg segment, interval int64) ([]series, error) {
	var d queryData
	if seg.instant {
		params := url.Values{"query": {expr}, "time": {strconv.FormatInt(seg.endMs*nsPerMs, 10)}}
		if err := a.call(ctx, t, http.MethodPost, pathQuery, params, &d); err != nil {
			return nil, err
		}
	} else {
		params := rangeParams(seg.startMs*nsPerMs, seg.endMs*nsPerMs)
		params.Set("query", expr)
		params.Set("step", strconv.FormatFloat(float64(interval)/1000, 'f', -1, 64))
		if err := a.call(ctx, t, http.MethodPost, pathQueryRange, params, &d); err != nil {
			return nil, err
		}
	}
	var list []series
	if len(d.Result) > 0 {
		if err := json.Unmarshal(d.Result, &list); err != nil {
			return nil, errUnparsable
		}
	}
	return list, nil
}

// sampleCount 样本值（JSON 字符串形式的数字）→ 行数。
func sampleCount(raw json.RawMessage) int64 {
	var s string
	if json.Unmarshal(raw, &s) != nil {
		return 0
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) || f < 0 {
		return 0
	}
	return int64(math.Round(f))
}
