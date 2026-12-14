package loki

import (
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
)

// 数据范围 → 查询计划。LogQL 的一个流选择器只能表达合取，所以一个 Grant 对应一次查询（一个 plan），
// 多个 Grant 先合并、仍多于一个就各查一次再归并。

// plan 一次查询要注入的范围。
type plan struct {
	// grant 这个计划对应的 Grant；不受限的计划为空 Grant。
	grant tc.Grant
	// matchers 要追加进流选择器的匹配器；不受限时为空。
	matchers []matcher
}

func (p plan) scope() string { return joinMatchers(p.matchers) }

// scopePlans 把数据范围换成查询计划。输入是用例层规整过的 Scope（biz.Request.Scope：tc.NormalizeScope 的结果，
// 没有空条件的 Grant、取值已去重排序、被包含的 Grant 已去掉），这里不再规整：
//
//   - 不受限 → 一个空计划（不注入）；
//   - 条件里的字段在该数据源没有映射成合法的标签名 → 这个 Grant 无法强制，丢弃（让它匹配不到任何行，
//     而不是忽略条件）。「单集群数据源」（k8s_cluster）省去 cluster 条件是 core 算范围时做的，下发的范围里
//     已经没有这类条件，这里不认识 k8s_cluster：只按收到的范围强制。从规整过的集合里去掉几个 Grant，剩下的
//     仍是规整的（不会冒出空 Grant，也不会出现新的包含关系）；
//   - 用 MergeLokiGrants 合并；合并后仍多于 tc.LokiMaxGrants 个返回 TELEMETRY_SCOPE_TOO_COMPLEX。
//
// 返回空切片表示范围匹配不到任何数据：调用方直接返回空结果，不查后端。
//
// 范围条件只进流选择器：映射的字段必须是 Loki 的流标签。映射到解析出的字段 / 结构化元数据的，选择器匹配不到
// 任何流，受限用户查不到数据（宁可少给）。
func scopePlans(spec *tc.DatasourceSpec, s tc.Scope) ([]plan, error) {
	if s.Unrestricted {
		return []plan{{}}, nil
	}
	resolved := make([]tc.Grant, 0, len(s.Grants))
	for _, g := range s.Grants {
		if enforceable(spec, g) {
			resolved = append(resolved, g)
		}
	}
	grants, err := biz.MergeLokiGrants(tc.Scope{Grants: resolved})
	if err != nil {
		return nil, err
	}
	plans := make([]plan, 0, len(grants))
	for _, g := range grants {
		p := plan{grant: g}
		for _, c := range g.Conds {
			p.matchers = append(p.matchers, inMatcher(spec.Mapping.Field(c.Field), c.Values, false))
		}
		plans = append(plans, p)
	}
	return plans, nil
}

// enforceable 一个 Grant 能否在该数据源上强制：每个条件的字段都映射成了合法的标签名且有取值。
func enforceable(spec *tc.DatasourceSpec, g tc.Grant) bool {
	for _, c := range g.Conds {
		if !validLabelName(spec.Mapping.Field(c.Field)) || len(c.Values) == 0 {
			return false
		}
	}
	return true
}

// grantAllows 一组标准字段值是否满足这个计划的 Grant（不受限的计划恒真）。
func (p plan) allows(std map[string]string) bool {
	return tc.Scope{Grants: []tc.Grant{p.grant}}.Allows(std)
}
