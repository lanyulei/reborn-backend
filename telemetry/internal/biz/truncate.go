package biz

import (
	"slices"
	"unicode/utf8"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// 结果截断：消息与字段值 8KB、每行至多 200 个字段、一条链路至多 5000 个 span。

// truncateString 把 s 截到至多 max 字节，不切断 UTF-8 字符；返回是否截断过。
func truncateString(s string, limit int) (string, bool) {
	if len(s) <= limit {
		return s, false
	}
	cut := limit
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut], true
}

// truncateMap 就地截断一组字段：值超过 8KB 的截断；字段数超过 limit 时按键的字典序保留前 limit 个
// （同一行每次查询保留的是同一批字段）。返回是否截断过。
func truncateMap(fields map[string]string, limit int) bool {
	truncated := false
	if len(fields) > limit {
		keys := make([]string, 0, len(fields))
		for k := range fields {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys[limit:] {
			delete(fields, k)
		}
		truncated = true
	}
	for k, v := range fields {
		if nv, cut := truncateString(v, tc.MaxFieldValueBytes); cut {
			fields[k] = nv
			truncated = true
		}
	}
	return truncated
}

// truncateRows 就地截断日志行；返回是否有消息或字段被截断过。
func truncateRows(rows []tc.LogRow) bool {
	truncated := false
	for i := range rows {
		if msg, cut := truncateString(rows[i].Message, tc.MaxFieldValueBytes); cut {
			rows[i].Message = msg
			truncated = true
		}
		if truncateMap(rows[i].Fields, tc.MaxRowFields) {
			truncated = true
		}
	}
	return truncated
}

// truncateSpans 截断链路详情：span 数超过上限的截掉，属性值超过 8KB 的截断；返回截断后的 span 与是否截断过。
func truncateSpans(spans []tc.Span) ([]tc.Span, bool) {
	truncated := false
	if len(spans) > tc.MaxTraceSpans {
		spans = spans[:tc.MaxTraceSpans]
		truncated = true
	}
	for i := range spans {
		sp := &spans[i]
		// 两个都要截：写成 a || b 的话属性截过之后资源属性就不截了。
		attrs, res := truncateMap(sp.Attributes, tc.MaxRowFields), truncateMap(sp.Resource, tc.MaxRowFields)
		truncated = truncated || attrs || res
		for j := range sp.Events {
			if truncateMap(sp.Events[j].Attributes, tc.MaxRowFields) {
				truncated = true
			}
		}
	}
	return spans, truncated
}
