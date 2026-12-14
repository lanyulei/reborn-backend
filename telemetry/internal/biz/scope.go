package biz

import (
	"slices"
	"strings"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// 数据范围的复核与 Loki 的 Grant 合并：都是纯函数。

// spanStdKeys span 上除 service 之外要取的标准字段（数据范围条件可能用到的那几个）。
var spanStdKeys = []string{tc.StdCluster, tc.StdNamespace, tc.StdPod, tc.StdHost}

// SpanStd 取一个 span 的标准字段值：service 取 span.Service；cluster / namespace / pod / host 经字段映射换成
// 属性键，先查 resource 再查 attributes。没有映射或没有值的键不出现（Scope.Allows 对缺字段的行一律不放行）。
func SpanStd(sp *tc.Span, m tc.Mapping) map[string]string {
	std := make(map[string]string, 1+len(spanStdKeys))
	if sp.Service != "" {
		std[tc.StdService] = sp.Service
	}
	for _, k := range spanStdKeys {
		field := m.Field(k)
		if field == "" {
			continue
		}
		if v := sp.Resource[field]; v != "" {
			std[k] = v
		} else if v := sp.Attributes[field]; v != "" {
			std[k] = v
		}
	}
	return std
}

// ServiceAllowed 只凭服务名判断它是否可能在范围内：存在一个 Grant，它没有 service 条件或条件包含该服务名。
// 用于服务列表这类只有服务名、取不到其它字段的结果（其余条件由适配器注入保证），以及 Jaeger 检索前的入参把关。
func ServiceAllowed(s tc.Scope, service string) bool {
	if s.Unrestricted {
		return true
	}
	for _, g := range s.Grants {
		constrained := false
		for _, c := range g.Conds {
			if c.Field != tc.StdService {
				continue
			}
			constrained = true
			if slices.Contains(c.Values, service) {
				return true
			}
		}
		if !constrained {
			return true
		}
	}
	return false
}

// ServiceAllowedStrict 只凭服务名就能断定在范围内：存在一个 Grant，它的条件全是 service 条件且包含该服务名。
// 用于后端无法注入其它条件的目录接口（Jaeger 的操作列表）：带命名空间等条件的 Grant 在那里强制不了，不算数。
func ServiceAllowedStrict(s tc.Scope, service string) bool {
	if s.Unrestricted {
		return true
	}
	for _, g := range s.Grants {
		ok := len(g.Conds) > 0
		for _, c := range g.Conds {
			if c.Field != tc.StdService || !slices.Contains(c.Values, service) {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
	}
	return false
}

// recheckRows 复核日志行：只保留范围内的行，返回保留的行与丢弃的行数。
func recheckRows(s tc.Scope, rows []tc.LogRow) ([]tc.LogRow, int32) {
	if s.Unrestricted {
		return rows, 0
	}
	kept := rows[:0]
	var dropped int32
	for _, row := range rows {
		if s.Allows(row.Std) {
			kept = append(kept, row)
		} else {
			dropped++
		}
	}
	return kept, dropped
}

// recheckHits 复核链路检索结果：只保留至少有一个范围内 span 的链路；范围受限时把摘要里不在范围内的服务名去掉
// （根 span 的服务不在范围内时连同根操作名一起置空），不向用户透露范围外有哪些服务。
func recheckHits(s tc.Scope, hits []TraceHit) ([]tc.TraceSummary, int32) {
	out := make([]tc.TraceSummary, 0, len(hits))
	var dropped int32
	for _, h := range hits {
		if s.Unrestricted {
			out = append(out, h.Summary)
			continue
		}
		visible := map[string]bool{}
		inScope := false
		for _, std := range h.SpanStd {
			if s.Allows(std) {
				inScope = true
				visible[std[tc.StdService]] = true
			}
		}
		if !inScope {
			dropped++
			continue
		}
		sum := h.Summary
		sum.Services = slices.DeleteFunc(slices.Clone(sum.Services), func(sc tc.ServiceCount) bool { return !visible[sc.Name] })
		if !visible[sum.RootService] {
			sum.RootService, sum.RootOperation = "", ""
		}
		out = append(out, sum)
	}
	return out, dropped
}

// recheckSpans 复核链路详情：返回范围内的 span 与被隐藏的个数。
func recheckSpans(s tc.Scope, m tc.Mapping, spans []tc.Span) ([]tc.Span, int32) {
	if s.Unrestricted {
		return spans, 0
	}
	kept := spans[:0]
	var hidden int32
	for i := range spans {
		if s.Allows(SpanStd(&spans[i], m)) {
			kept = append(kept, spans[i])
		} else {
			hidden++
		}
	}
	return kept, hidden
}

// MergeLokiGrants 把范围合并成 Loki 能表达的若干个 Grant：LogQL 的一个流选择器只能表达条件的合取
// （f=~"a|b"），多个 Grant 的析取要分别查询再合并，所以先把「其余条件完全相同、只差一个字段取值」的 Grant
// 并成一个（那个字段的取值取并集），反复进行到不能再并为止。合并是精确的：不放大也不缩小范围。
//
// 返回值：范围不受限时为 nil（不需要注入）；否则是合并后的 Grant（每个对应一次查询，结果由适配器归并去重）。
// 合并后仍多于 tc.LokiMaxGrants 个返回 400 TELEMETRY_SCOPE_TOO_COMPLEX。输入须是规整过的 Scope
// （tc.NormalizeScope 的结果），不会被修改。
func MergeLokiGrants(s tc.Scope) ([]tc.Grant, error) {
	if s.Unrestricted {
		return nil, nil
	}
	grants := make([]tc.Grant, 0, len(s.Grants))
	for _, g := range s.Grants {
		grants = append(grants, cloneGrant(g))
	}
	for merged := true; merged; {
		merged = false
	search:
		for i := 0; i < len(grants); i++ {
			for j := i + 1; j < len(grants); j++ {
				if g, ok := mergeGrants(grants[i], grants[j]); ok {
					grants[i] = g
					grants = slices.Delete(grants, j, j+1)
					merged = true
					break search
				}
			}
		}
	}
	if len(grants) > tc.LokiMaxGrants {
		return nil, tc.Errorf(tc.ReasonScopeTooComplex,
			"data scope needs %d separate Loki queries, at most %d are supported; ask an administrator to simplify the scope rules", len(grants), tc.LokiMaxGrants)
	}
	return grants, nil
}

// mergeGrants 两个 Grant 的字段集合相同、且至多一个字段的取值不同时并成一个（该字段取并集）。
func mergeGrants(a, b tc.Grant) (tc.Grant, bool) {
	if len(a.Conds) != len(b.Conds) {
		return tc.Grant{}, false
	}
	diff := -1
	for i := range a.Conds {
		if a.Conds[i].Field != b.Conds[i].Field {
			return tc.Grant{}, false
		}
		if !slices.Equal(a.Conds[i].Values, b.Conds[i].Values) {
			if diff >= 0 {
				return tc.Grant{}, false
			}
			diff = i
		}
	}
	out := cloneGrant(a)
	if diff >= 0 {
		vals := append(out.Conds[diff].Values, b.Conds[diff].Values...)
		slices.SortFunc(vals, strings.Compare)
		out.Conds[diff].Values = slices.Compact(vals)
	}
	return out, true
}

func cloneGrant(g tc.Grant) tc.Grant {
	out := tc.Grant{Conds: make([]tc.Cond, len(g.Conds))}
	for i, c := range g.Conds {
		out.Conds[i] = tc.Cond{Field: c.Field, Values: slices.Clone(c.Values)}
	}
	return out
}
