package tempo

import (
	"cmp"
	"slices"
	"strconv"
	"strings"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data/tracekit"
)

// Tempo 的检索接口（/api/search）只返回摘要，不返回完整的 span：
//
//	{ "traces": [ { "traceID", "rootServiceName", "rootTraceName", "startTimeUnixNano", "durationMs",
//	    "spanSets": [ { "spans": [ { "spanID", "attributes": [ … ] } ], "matched": N } ],
//	    "serviceStats": { "<service>": { "spanCount", "errorCount" } } } ] }
//
// 摘要字段直接取自它：根服务 / 根操作 / 起点 / 耗时用 Tempo 给的，span 数、错误数与服务分布取 serviceStats
// （整条链路的统计）。
//
// 范围复核：这里拿不到链路的全部 span，为每条链路再取一次详情又太贵（一页 100 条就是 100 次请求），
// 所以范围靠注入的 TraceQL 条件保证——范围条件与用户条件写在同一个 span 选择器里，spanSets 里的每个 span
// 都已经被 Tempo 判定在范围内；同时用 select(…) 让 Tempo 把判定所需的资源属性随这些 span 带回，据此填 SpanStd，
// 用例层照常复核（属性没带回来或对不上的链路会被丢弃，不会因为这里留空而放行）。代价是用例层只能看到
// 「命中的 span」所属的服务：摘要里的服务分布会被收窄到这些服务，根 span 不在其中时根服务 / 根操作被置空。

// rootPending Tempo 在根 span 尚未到达时填的占位文字。
const rootPending = "<root span not yet received>"

type searchSpan struct {
	Attributes []keyValue `json:"attributes"`
}

type searchSpanSet struct {
	Spans   []searchSpan `json:"spans"`
	Matched int64        `json:"matched"`
}

type searchTrace struct {
	TraceID         string          `json:"traceID"`
	RootServiceName string          `json:"rootServiceName"`
	RootTraceName   string          `json:"rootTraceName"`
	Start           flex            `json:"startTimeUnixNano"`
	DurationMs      flex            `json:"durationMs"`
	SpanSets        []searchSpanSet `json:"spanSets"`
	// SpanSet 旧版本的单个 spanSet（新版本两个字段都给，内容相同）。
	SpanSet      *searchSpanSet `json:"spanSet"`
	ServiceStats map[string]struct {
		SpanCount  int32 `json:"spanCount"`
		ErrorCount int32 `json:"errorCount"`
	} `json:"serviceStats"`
}

// decodeSearch 流式解码检索响应，逐条换成命中项。
func decodeSearch(raw []byte, scope tc.Scope, m tc.Mapping) ([]biz.TraceHit, error) {
	dec := tracekit.NewDecoder(raw)
	var hits []biz.TraceHit
	err := tracekit.Object(dec, func(key string) error {
		if key != "traces" {
			return tracekit.Skip(dec)
		}
		return tracekit.Array(dec, func() error {
			var st searchTrace
			if err := dec.Decode(&st); err != nil {
				return err
			}
			if hit, ok := convertHit(&st, scope, m); ok {
				hits = append(hits, hit)
			}
			return nil
		})
	})
	if err != nil {
		return nil, tracekit.ParseError()
	}
	return hits, nil
}

// convertHit 把检索响应里的一条链路换成命中项；trace id 不合法的丢弃。
func convertHit(st *searchTrace, scope tc.Scope, m tc.Mapping) (biz.TraceHit, bool) {
	id := normalizeTraceID(st.TraceID)
	if id == "" {
		return biz.TraceHit{}, false
	}
	sum := tc.TraceSummary{
		TraceID:       id,
		RootService:   st.RootServiceName,
		RootOperation: st.RootTraceName,
		StartNs:       strconv.FormatUint(parseNanos(st.Start), 10),
		DurationNs:    strconv.FormatUint(parseNanos(st.DurationMs)*1_000_000, 10),
	}
	if sum.RootService == rootPending {
		sum.RootService, sum.RootOperation = "", ""
	}
	sets := st.SpanSets
	if len(sets) == 0 && st.SpanSet != nil {
		sets = []searchSpanSet{*st.SpanSet}
	}
	for name, stat := range st.ServiceStats {
		sum.SpanCount += stat.SpanCount
		sum.ErrorCount += stat.ErrorCount
		sum.Services = append(sum.Services, tc.ServiceCount{Name: name, SpanCount: stat.SpanCount})
	}
	slices.SortFunc(sum.Services, func(a, b tc.ServiceCount) int {
		return cmp.Or(cmp.Compare(b.SpanCount, a.SpanCount), strings.Compare(a.Name, b.Name))
	})
	if len(st.ServiceStats) == 0 {
		// 不带 serviceStats 的旧版本：只知道命中了多少个 span。
		for i := range sets {
			sum.SpanCount += int32(min(sets[i].Matched, 1<<30)) //nolint:gosec // 已夹紧
		}
	}
	hit := biz.TraceHit{Summary: sum}
	if !scope.Unrestricted {
		for i := range sets {
			for j := range sets[i].Spans {
				hit.SpanStd = append(hit.SpanStd, searchSpanStd(sets[i].Spans[j].Attributes, m))
			}
		}
	}
	return hit, true
}

// searchSpanStd 由 select(…) 带回的属性取一个命中 span 的标准字段值。检索响应里的属性不区分来自资源还是 span：
// 同一个键出现两次且取值不同（查询里另有同名的 span 属性条件时可能发生）就无法确定哪个是资源属性，
// 该键按缺失处理——复核对缺字段的 span 一律不放行。
func searchSpanStd(attrs []keyValue, m tc.Mapping) map[string]string {
	res := make(map[string]string, len(attrs))
	conflict := map[string]bool{}
	for i := range attrs {
		k, v := attrs[i].Key, attrs[i].Value.text()
		if old, dup := res[k]; dup && old != v {
			conflict[k] = true
		}
		res[k] = v
	}
	for k := range conflict {
		delete(res, k)
	}
	return biz.SpanStd(&tc.Span{Service: res[attrServiceName], Resource: res}, m)
}

// normalizeTraceID 检索响应里的 trace id：十六进制，Tempo 会省掉前导零——补齐到 32 位（不足 16 字节的 ID
// 左侧补零，与按 ID 取链路时 Tempo 的解释一致）。不是十六进制或超长的返回空。
func normalizeTraceID(s string) string {
	if s == "" || len(s) > 32 || !isHex(s) {
		return ""
	}
	return strings.Repeat("0", 32-len(s)) + strings.ToLower(s)
}
