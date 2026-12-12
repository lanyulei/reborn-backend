package elasticsearch

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
)

// 数量分布：date_histogram（fixed_interval）+ 级别字段的 terms 子聚合。桶宽取契约里各适配器共用的
// tc.HistogramInterval（约 60 个桶、取整到易读的间隔）；ES 只返回有数据的桶，空桶在这里补齐。

// levelBuckets 每个时间桶里至多统计多少个级别（级别本来就只有几种；多出来的只计入 total）。
const levelBuckets = 20

// aggField 字段 field 做 terms 聚合时该用的字段：不分词的用它自己；text 用 .keyword 子字段。返回 false 的两种情况：
// 只有 text、没有 .keyword（text 默认不能聚合）；字段在有的索引里是 text、有的不是——聚合不像查询那样能按索引
// 分别指定字段（对 text 字段建聚合器会让那些分片直接失败），一次请求算不出完整的结果，宁可不给也不给一半。
func (v capsView) aggField(field string) (string, bool) {
	if !v.hasText(field) {
		return field, true
	}
	for typ := range v[field].types {
		if !isText(typ) {
			return "", false
		}
	}
	if kw := field + ".keyword"; len(v[kw].types) > 0 && !v.hasText(kw) {
		return kw, true
	}
	return "", false
}

// histogramBody 数量分布的请求体。levelField 为空时不按级别细分。
func histogramBody(ps *parts, timeField string, intervalMs int64, levelField string) obj {
	h := obj{"date_histogram": obj{"field": timeField, "fixed_interval": fmt.Sprintf("%dms", intervalMs), "min_doc_count": 1}}
	if levelField != "" {
		h["aggs"] = obj{"lv": obj{"terms": obj{"field": levelField, "size": levelBuckets}}}
	}
	return obj{"size": 0, "track_total_hits": false, "query": ps.query(), "aggs": obj{"h": h}}
}

// termsAgg terms 聚合的结果。
type termsAgg struct {
	Buckets []struct {
		Key         any    `json:"key"`
		KeyAsString string `json:"key_as_string"`
		DocCount    int64  `json:"doc_count"`
	} `json:"buckets"`
}

// values 各桶的键与数量（ES 已按数量降序排好）。键：日期、布尔这类有 key_as_string 的用它，其余是字符串或数字。
func (a *termsAgg) values() []tc.FieldValue {
	out := make([]tc.FieldValue, 0, len(a.Buckets))
	for _, b := range a.Buckets {
		name := b.KeyAsString
		if name == "" {
			switch k := b.Key.(type) {
			case string:
				name = k
			case json.Number:
				name = k.String()
			}
		}
		out = append(out, tc.FieldValue{Value: name, Count: b.DocCount})
	}
	return out
}

// decodeAgg 解码一个聚合结果（数字保留为 json.Number）；响应里没有这个聚合（索引模式匹配不到索引）时 out 保持零值。
func decodeAgg(raw json.RawMessage, out any) error {
	if len(raw) == 0 {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if dec.Decode(out) != nil {
		return tc.Errorf(tc.ReasonDatasourceUnreachable, "datasource returned an aggregation that cannot be parsed")
	}
	return nil
}

// histogramBuckets 把 date_histogram 的结果换成「桶起点毫秒 → 桶」。
func histogramBuckets(raw json.RawMessage) (map[int64]tc.HistogramBucket, error) {
	var agg struct {
		Buckets []struct {
			Key      int64    `json:"key"`
			DocCount int64    `json:"doc_count"`
			Levels   termsAgg `json:"lv"`
		} `json:"buckets"`
	}
	if err := decodeAgg(raw, &agg); err != nil {
		return nil, err
	}
	out := make(map[int64]tc.HistogramBucket, len(agg.Buckets))
	for _, b := range agg.Buckets {
		hb := tc.HistogramBucket{TsMs: b.Key, Total: b.DocCount}
		for _, lv := range b.Levels.values() {
			if hb.ByLevel == nil {
				hb.ByLevel = map[string]int64{}
			}
			hb.ByLevel[lv.Value] = lv.Count
		}
		out[b.Key] = hb
	}
	return out, nil
}

// fillBuckets 按桶宽把 [fromMs, toMs) 铺满：桶起点对齐到桶宽的整数倍（与 date_histogram 的取整一致，
// 所以第一个桶的起点可能早于 fromMs），没有数据的桶补 0。
func fillBuckets(fromMs, toMs, intervalMs int64, got map[int64]tc.HistogramBucket) []tc.HistogramBucket {
	if intervalMs <= 0 || toMs <= fromMs {
		return []tc.HistogramBucket{}
	}
	start := fromMs - ((fromMs%intervalMs)+intervalMs)%intervalMs
	out := make([]tc.HistogramBucket, 0, (toMs-start)/intervalMs+1)
	for ts := start; ts < toMs; ts += intervalMs {
		b, ok := got[ts]
		if !ok {
			b = tc.HistogramBucket{TsMs: ts}
		}
		out = append(out, b)
	}
	return out
}

// Histogram 数量分布（log.histogram）。
func (a *Adapter) Histogram(ctx context.Context, req *biz.Request, q *tc.LogQuery) (*tc.HistogramResult, error) {
	m := req.Target.Spec.Mapping
	p, err := a.plan(ctx, req, append(p0Fields(m, q), m.Level)...)
	if err != nil {
		return nil, err
	}
	ps, err := p.b.logQuery(req.Scope, q)
	if err != nil {
		return nil, err
	}
	// 级别字段没法聚合时（见 aggField）只给总数，不按级别细分。
	levelField := ""
	if tc.ValidFieldName(m.Level) {
		levelField, _ = p.b.caps.aggField(m.Level)
	}
	interval := tc.HistogramInterval(q.FromMs, q.ToMs)
	resp, err := a.search(ctx, req, p.index, histogramBody(ps, p.timeField, interval, levelField))
	if err != nil {
		return nil, err
	}
	got, err := histogramBuckets(resp.Aggregations["h"])
	if err != nil {
		return nil, err
	}
	return &tc.HistogramResult{IntervalMs: interval, Buckets: fillBuckets(q.FromMs, q.ToMs, interval, got)}, nil
}
