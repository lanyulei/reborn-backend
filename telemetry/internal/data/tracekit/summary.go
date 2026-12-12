package tracekit

import (
	"cmp"
	"slices"
	"strconv"
	"strings"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
)

// Kind 把后端的 span 类型归一成契约的写法（server / client / producer / consumer / internal）；认不出的返回空。
// 接受 Jaeger 的 span.kind 取值（server）、OTLP 的枚举名（SPAN_KIND_SERVER）与枚举值（2）。
func Kind(s string) string {
	switch strings.ToLower(strings.TrimPrefix(s, "SPAN_KIND_")) {
	case "internal", "1":
		return "internal"
	case "server", "2":
		return "server"
	case "client", "3":
		return "client"
	case "producer", "4":
		return "producer"
	case "consumer", "5":
		return "consumer"
	}
	return ""
}

// Summarize 由一条链路的 span 汇总出摘要：
//   - 起点取最早的开始时间，耗时取「最晚的结束时间 − 起点」；
//   - 根 span 是没有父 span、或父 span 不在这批 span 里的那一个（有多个时取开始最早的）；
//   - 服务分布按 span 数降序、同数按名字升序。
//
// spans 为空时只有 trace_id。
func Summarize(traceID string, spans []tc.Span) tc.TraceSummary {
	sum := tc.TraceSummary{TraceID: traceID, StartNs: "0", DurationNs: "0", SpanCount: int32(len(spans))} //nolint:gosec // 解码时已限制在 MaxDecodeSpans 之内
	if len(spans) == 0 {
		return sum
	}
	ids := make(map[string]struct{}, len(spans))
	for i := range spans {
		ids[spans[i].SpanID] = struct{}{}
	}
	var (
		first, last uint64
		root        *tc.Span
		rootStart   uint64
		counts      = map[string]int32{}
	)
	for i := range spans {
		sp := &spans[i]
		start := parseUint(sp.StartNs)
		end := start + parseUint(sp.DurationNs)
		if i == 0 || start < first {
			first = start
		}
		last = max(last, end)
		if sp.Error {
			sum.ErrorCount++
		}
		counts[sp.Service]++
		if _, hasParent := ids[sp.ParentSpanID]; sp.ParentSpanID == "" || !hasParent {
			if root == nil || start < rootStart {
				root, rootStart = sp, start
			}
		}
	}
	if root != nil {
		sum.RootService, sum.RootOperation = root.Service, root.Operation
	}
	sum.StartNs = strconv.FormatUint(first, 10)
	sum.DurationNs = strconv.FormatUint(last-first, 10)
	sum.Services = make([]tc.ServiceCount, 0, len(counts))
	for name, n := range counts {
		sum.Services = append(sum.Services, tc.ServiceCount{Name: name, SpanCount: n})
	}
	slices.SortFunc(sum.Services, func(a, b tc.ServiceCount) int {
		return cmp.Or(cmp.Compare(b.SpanCount, a.SpanCount), strings.Compare(a.Name, b.Name))
	})
	return sum
}

// Hit 由一条链路的完整 span 构造检索命中项：摘要 + 各 span 的标准字段值。范围不受限时用例层不看 SpanStd，
// 不必算。
func Hit(traceID string, spans []tc.Span, scope tc.Scope, m tc.Mapping) biz.TraceHit {
	hit := biz.TraceHit{Summary: Summarize(traceID, spans)}
	if !scope.Unrestricted {
		hit.SpanStd = make([]map[string]string, len(spans))
		for i := range spans {
			hit.SpanStd[i] = biz.SpanStd(&spans[i], m)
		}
	}
	return hit
}

// SortHits 按开始时间从新到旧排序并按 trace_id 去重（保留先出现的）。
func SortHits(hits []biz.TraceHit) []biz.TraceHit {
	slices.SortStableFunc(hits, func(a, b biz.TraceHit) int {
		return cmp.Compare(parseUint(b.Summary.StartNs), parseUint(a.Summary.StartNs))
	})
	seen := make(map[string]struct{}, len(hits))
	return slices.DeleteFunc(hits, func(h biz.TraceHit) bool {
		if _, dup := seen[h.Summary.TraceID]; dup {
			return true
		}
		seen[h.Summary.TraceID] = struct{}{}
		return false
	})
}

// parseUint 十进制无符号数；不合法按 0。
func parseUint(s string) uint64 {
	n, _ := strconv.ParseUint(s, 10, 64)
	return n
}
