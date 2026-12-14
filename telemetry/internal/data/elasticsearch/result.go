package elasticsearch

import (
	"encoding/json"
	"math"
	"strconv"
	"time"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// 请求体的组装与命中的解析。

// searchResponse _search 的响应里用到的部分。
type searchResponse struct {
	TimedOut bool `json:"timed_out"`
	Shards   struct {
		Total    int `json:"total"`
		Failed   int `json:"failed"`
		Failures []struct {
			Reason struct {
				// Type 异常类型（query_shard_exception、circuit_breaking_exception……）；Reason 说明文字。
				Type   string `json:"type"`
				Reason string `json:"reason"`
			} `json:"reason"`
		} `json:"failures"`
	} `json:"_shards"`
	Hits struct {
		Hits []hit `json:"hits"`
	} `json:"hits"`
	Aggregations map[string]json.RawMessage `json:"aggregations"`
}

// hit 一条命中。数字都解成 json.Number（见 Adapter.do）。
type hit struct {
	Index  string         `json:"_index"`
	ID     string         `json:"_id"`
	Source map[string]any `json:"_source"`
	Sort   []any          `json:"sort"`
}

// sortSpec 排序：[时间, _index, _seq_no]，三项同向（为什么是这三项见包注释）。时间字段在某些索引里没有映射时
// 按 date 处理而不是整个查询失败；某些索引里是 date_nanos 时排序值统一成纳秒。
func (p *plan) sortSpec(asc bool) []any {
	order := "desc"
	if asc {
		order = "asc"
	}
	ts := obj{"order": order, "unmapped_type": "date"}
	if p.nanos {
		ts["numeric_type"] = "date_nanos"
	}
	return []any{obj{p.timeField: ts}, obj{"_index": obj{"order": order}}, obj{"_seq_no": obj{"order": order}}}
}

// searchBody 取行的请求体。r 非 nil 时从它指的位置续取。不要总数（track_total_hits: false）：日志量大时计数比取数贵。
func (p *plan) searchBody(ps *parts, size int, asc bool, r *resume) obj {
	if r != nil && len(r.seen) > 0 {
		ps.mustNot = append(ps.mustNot, obj{"bool": obj{"filter": []any{
			obj{"term": obj{"_index": r.index}},
			obj{"ids": obj{"values": r.seen}},
		}}})
	}
	body := obj{"size": size, "track_total_hits": false, "_source": true, "sort": p.sortSpec(asc), "query": ps.query()}
	if r != nil {
		body["search_after"] = r.after
	}
	return body
}

// keyOf 取命中的排序键；形态不对说明后端不是我们以为的那样，按后端异常处理。
func keyOf(h hit) (sortKey, error) {
	bad := tc.Errorf(tc.ReasonDatasourceUnreachable, "datasource returned hits without the expected sort values")
	if len(h.Sort) != 3 {
		return sortKey{}, bad
	}
	t, ok1 := h.Sort[0].(json.Number)
	index, ok2 := h.Sort[1].(string)
	seq, ok3 := h.Sort[2].(json.Number)
	if !ok1 || !ok2 || !ok3 {
		return sortKey{}, bad
	}
	q, err := seq.Int64()
	k := sortKey{T: t.String(), I: index, Q: q}
	if err != nil || !k.valid() {
		return sortKey{}, bad
	}
	return k, nil
}

// rows 把命中换成日志行，同时返回各行的排序键（生成游标用）。
func (p *plan) rows(hits []hit) ([]tc.LogRow, []sortKey, error) {
	rows := make([]tc.LogRow, 0, len(hits))
	keys := make([]sortKey, 0, len(hits))
	for _, h := range hits {
		k, err := keyOf(h)
		if err != nil {
			return nil, nil, err
		}
		rows = append(rows, buildRow(p.b.m, h, k, p.nanos))
		keys = append(keys, k)
	}
	return rows, keys, nil
}

// rowStdKeys 填进 LogRow.Std 的标准字段：时间与消息有各自的属性（消息还要过脱敏与截断，不能在 Std 里留一份原文）。
var rowStdKeys = []string{tc.StdLevel, tc.StdService, tc.StdCluster, tc.StdNamespace, tc.StdPod, tc.StdHost, tc.StdTraceID}

// buildRow 一条命中 → 日志行。_source 全部扁平化进 Fields（消息与时间字段除外），再按映射取出标准字段。
// 行标识是 "<_index>/<_id>"（索引名里不会有 /）。
func buildRow(m tc.Mapping, h hit, k sortKey, nanos bool) tc.LogRow {
	fields := make(map[string]string, len(h.Source))
	flatten("", h.Source, fields)
	std := map[string]string{}
	for _, key := range rowStdKeys {
		if f := m.Field(key); f != "" && fields[f] != "" {
			std[key] = fields[f]
		}
	}
	row := tc.LogRow{
		ID:         h.Index + "/" + h.ID,
		TsNs:       tsNanos(fields[m.Time], k.T, nanos),
		Level:      std[tc.StdLevel],
		Message:    fields[m.Message],
		Std:        std,
		Fields:     fields,
		ContextKey: encodeContextKey(k, std),
	}
	delete(fields, m.Message)
	delete(fields, m.Time)
	return row
}

// flatten 把嵌套对象摊平成「点号路径 → 字符串」：对象递归展开，数组整体转成 JSON 字符串，null 与空对象不出现。
// 文档里写成 {"a":{"b":1}} 还是 {"a.b":1} 得到的键相同——和 ES 自己对字段路径的理解一致。
func flatten(prefix string, v map[string]any, out map[string]string) {
	for name, val := range v {
		key := name
		if prefix != "" {
			key = prefix + "." + name
		}
		switch x := val.(type) {
		case nil:
		case map[string]any:
			flatten(key, x, out)
		case string:
			out[key] = x
		case json.Number:
			out[key] = x.String()
		case bool:
			out[key] = strconv.FormatBool(x)
		default: // 数组
			if raw, err := json.Marshal(x); err == nil {
				out[key] = string(raw)
			}
		}
	}
}

// timeLayouts 时间字段是字符串时尝试的格式（ES 的 strict_date_optional_time 及常见变体）；没带时区的按 UTC。
var timeLayouts = []string{
	time.RFC3339Nano,
	"2006-01-02T15:04:05.999999999Z0700",
	"2006-01-02T15:04:05.999999999",
	"2006-01-02 15:04:05.999999999",
}

// parseTime 把 _source 里的时间值解析成 Unix 纳秒：日期字符串，或 epoch 数（按量级判断单位：秒 / 毫秒 / 微秒 / 纳秒）。
func parseTime(raw string) (int64, bool) {
	if raw == "" {
		return 0, false
	}
	if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
		abs := max(n, -n)
		switch {
		case abs < 1e11: // 秒（到公元 5138 年）
			return n * 1e9, true
		case abs < 1e14: // 毫秒
			return n * 1e6, true
		case abs < 1e17: // 微秒
			return n * 1e3, true
		}
		return n, true
	}
	for _, layout := range timeLayouts {
		if t, err := time.Parse(layout, raw); err == nil {
			// UnixNano 只在 1678–2262 年之间有定义。
			if y := t.Year(); y < 1678 || y > 2261 {
				return 0, false
			}
			return t.UnixNano(), true
		}
	}
	return 0, false
}

// tsNanos 一行的时间戳（Unix 纳秒的十进制字符串）。优先用 _source 里的原值（date 字段的排序值只有毫秒精度，
// 原文可能更细）；解析不了（自定义格式、数组）就用排序值——它是 ES 自己解析出来的，毫秒或纳秒由 nanos 指明。
func tsNanos(raw, sortT string, nanos bool) string {
	if ns, ok := parseTime(raw); ok {
		return strconv.FormatInt(ns, 10)
	}
	n, err := strconv.ParseInt(sortT, 10, 64)
	if err != nil {
		return "0"
	}
	if !nanos && n < math.MaxInt64/1000000 && n > math.MinInt64/1000000 {
		n *= 1e6
	}
	return strconv.FormatInt(n, 10)
}
