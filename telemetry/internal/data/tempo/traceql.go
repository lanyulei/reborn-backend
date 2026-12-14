package tempo

import (
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
)

// TraceQL 的生成。整条查询都由这里的 builder 拼出（本期不做原生 TraceQL），用户输入只以两种形态进入查询：
// 字符串字面量（quote 转义）与属性名（attrRef：不是简单标识符的一律加引号并转义）。

// serviceAttr 服务名的资源属性。
const serviceAttr = "resource.service.name"

// quote TraceQL 的字符串字面量。Tempo 的词法器按 Go 的字符串语法解析（strconv.Unquote），strconv.Quote 正是它的
// 逆运算：引号、反斜杠、换行与不可打印字符都被转义。
func quote(s string) string { return strconv.Quote(s) }

// attrRef 属性引用。scope 是 "resource"、"span" 或空（空 = 两处都找，写作 .key）。键的每一段都是简单标识符时
// 直接写（各版本都认）；否则写成带引号的形态（scope."k8s/app-name"）。
func attrRef(scope, key string) string {
	if simpleAttr(key) {
		return scope + "." + key
	}
	return scope + "." + quote(key)
}

// simpleAttr 键是否由点分隔的简单标识符（[A-Za-z_][A-Za-z0-9_]*）组成。
func simpleAttr(key string) bool {
	for seg := range strings.SplitSeq(key, ".") {
		if seg == "" {
			return false
		}
		for i := 0; i < len(seg); i++ {
			c := seg[i]
			switch {
			case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c == '_':
			case i > 0 && c >= '0' && c <= '9':
			default:
				return false
			}
		}
	}
	return true
}

// inExpr 「ref 的值在 values 之内」：单值用 =，多值用 =~ 正则（每个值做正则转义，显式加 ^…$——
// 不依赖 Tempo 各版本对正则是否整串匹配的缺省行为）。values 须非空。
func inExpr(ref string, values []string) string {
	if len(values) == 1 {
		return ref + " = " + quote(values[0])
	}
	escaped := make([]string, len(values))
	for i, v := range values {
		escaped[i] = regexp.QuoteMeta(v)
	}
	return ref + " =~ " + quote("^(?:"+strings.Join(escaped, "|")+")$")
}

// tagExpr 用户的一个 tag 条件（等值）。检索条件里的值都是字符串，而 TraceQL 区分属性的类型（整数属性
// http.status_code = 500 不等于字符串 "500"），所以值长得像整数或布尔时同时按两种类型比较。
func tagExpr(key, value string) string {
	ref := attrRef("", key)
	expr := ref + " = " + quote(value)
	typed := ""
	if n, err := strconv.ParseInt(value, 10, 64); err == nil && strconv.FormatInt(n, 10) == value {
		typed = value
	} else if value == "true" || value == "false" {
		typed = value
	}
	if typed == "" {
		return expr
	}
	return "(" + expr + " || " + ref + " = " + typed + ")"
}

// scopeRef 范围条件里的标准字段对应的属性引用；该字段没有映射时返回空。service 固定是 resource.service.name；
// 其余字段只认资源属性（resource.<映射的键>）：k8s / 主机这类属性按 OTel 约定就在资源上，资源属性的条件 Tempo
// 能用专门的列加速，而且比用例层复核用的 SpanStd（先资源、后 span 属性）只严不松——注入放行的 span，复核一定放行。
func scopeRef(field string, m tc.Mapping) string {
	if field == tc.StdService {
		return serviceAttr
	}
	if key := m.Field(field); key != "" {
		return attrRef("resource", key)
	}
	return ""
}

// grantExpr 一个 Grant 的条件（合取）。有字段没有映射、或某个条件没有取值时这个 Grant 匹配不到任何 span，
// 返回 false（不得忽略该条件）。
func grantExpr(g tc.Grant, m tc.Mapping) (string, bool) {
	parts := make([]string, 0, len(g.Conds))
	for _, c := range g.Conds {
		ref := scopeRef(c.Field, m)
		if ref == "" || len(c.Values) == 0 {
			return "", false
		}
		parts = append(parts, inExpr(ref, c.Values))
	}
	return strings.Join(parts, " && "), len(parts) > 0
}

// scopeExpr 整个范围的条件：各 Grant 是用 || 连接的括号组。不受限返回空串；没有任何一个 Grant 能表达
// （全都用到了未映射的字段）返回 false——什么都匹配不到，调用方不必发请求。
func scopeExpr(scope tc.Scope, m tc.Mapping) (string, bool) {
	if scope.Unrestricted {
		return "", true
	}
	groups := make([]string, 0, len(scope.Grants))
	for _, g := range scope.Grants {
		if expr, ok := grantExpr(g, m); ok {
			groups = append(groups, "("+expr+")")
		}
	}
	switch len(groups) {
	case 0:
		return "", false
	case 1:
		return groups[0], true
	}
	return "(" + strings.Join(groups, " || ") + ")", true
}

// selectClause 范围受限时让 Tempo 把判定范围所需的资源属性随命中的 span 带回（检索接口只返回摘要，
// 用例层的复核要靠它们）。
func selectClause(scope tc.Scope, m tc.Mapping) string {
	if scope.Unrestricted {
		return ""
	}
	refs := []string{serviceAttr}
	for _, f := range scope.Fields() {
		if ref := scopeRef(f, m); ref != "" && ref != serviceAttr {
			refs = append(refs, ref)
		}
	}
	return " | select(" + strings.Join(refs, ", ") + ")"
}

// searchQuery 把检索条件与数据范围翻译成一条 TraceQL。全部条件写在同一个 span 选择器里：命中的 span 既满足
// 用户的条件、又在数据范围内。返回 false 表示范围里没有任何可表达的 Grant，结果必为空。
//
//	{ resource.service.name = "checkout" && name = "POST /checkout" && duration >= 100ms && status = error
//	  && .http.method = "POST" && ((resource.k8s.namespace.name = "shop") || (…)) } | select(…)
func searchQuery(q *tc.TraceQuery, scope tc.Scope, m tc.Mapping) (string, bool) {
	var conds []string
	if q.Service != "" {
		conds = append(conds, serviceAttr+" = "+quote(q.Service))
	}
	if q.Operation != "" {
		conds = append(conds, "name = "+quote(q.Operation))
	}
	// 耗时范围是「链路总耗时」（与结果列表里的总耗时同一口径），用 trace 级内禀字段 traceDuration；span 级的
	// duration 只要链路里有任一短 span 就命中，上限条件等于失效。
	if q.MinDurationMs > 0 {
		conds = append(conds, "traceDuration >= "+strconv.FormatInt(q.MinDurationMs, 10)+"ms")
	}
	if q.MaxDurationMs > 0 {
		conds = append(conds, "traceDuration <= "+strconv.FormatInt(q.MaxDurationMs, 10)+"ms")
	}
	if q.Status == tc.TraceStatusError {
		conds = append(conds, "status = error")
	}
	keys := make([]string, 0, len(q.Tags))
	for k := range q.Tags {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		conds = append(conds, tagExpr(k, q.Tags[k]))
	}
	scoped, ok := scopeExpr(scope, m)
	if !ok {
		return "", false
	}
	if scoped != "" {
		conds = append(conds, scoped)
	}
	return selector(conds) + selectClause(scope, m), true
}

// selector 把条件合取成一个 span 选择器；没有条件时是 { }（匹配全部）。
func selector(conds []string) string {
	if len(conds) == 0 {
		return "{ }"
	}
	return "{ " + strings.Join(conds, " && ") + " }"
}

// tagValueQueries 取标签取值（服务列表、操作列表）时要发的过滤条件，每个对应一次请求、结果取并集。
// base 是与范围无关的固定条件（如限定服务）。
//
// Tempo 的标签取值接口只认「纯合取」的过滤条件：带 || 的条件会被整个忽略、返回未过滤的全部取值
// （在 2.6.1 上实测如此，不报错）。所以多个 Grant 不能拼成一条，必须每个 Grant 各发一次——这里先用与 Loki
// 相同的合并规则把「只差一个字段取值」的 Grant 并掉，仍多于上限则拒绝。
//
// 返回空切片表示范围里没有可表达的 Grant（结果为空）；切片里的空串表示不带过滤条件。
func tagValueQueries(scope tc.Scope, m tc.Mapping, base []string) ([]string, error) {
	if scope.Unrestricted {
		if len(base) == 0 {
			return []string{""}, nil
		}
		return []string{selector(base)}, nil
	}
	// 先筛掉标签取值接口执行不了的 Grant，再合并：合并会把「只差一个取值」的 Grant 并成一个，晚筛的话一个带空格的
	// 取值会连累同组里正常的取值。
	scope.Grants = slices.DeleteFunc(slices.Clone(scope.Grants), func(g tc.Grant) bool { return !tagValueGrantSafe(g, m) })
	grants, err := biz.MergeLokiGrants(scope)
	if err != nil {
		return nil, tc.Errorf(tc.ReasonScopeTooComplex,
			"data scope needs more than %d separate Tempo queries; ask an administrator to simplify the scope rules", tc.LokiMaxGrants)
	}
	queries := make([]string, 0, len(grants))
	for _, g := range grants {
		if expr, ok := grantExpr(g, m); ok {
			queries = append(queries, selector(append(slices.Clone(base), expr)))
		}
	}
	return queries, nil
}

// tagValueGrantSafe 这个 Grant 的条件能否被标签取值接口可靠地执行。该接口不走完整的 TraceQL 解析，而是用正则逐个
// 摘出「键 运算符 值」：键只认字母、数字与 . _ -，值里不能有空白与控制字符。认不出来的条件它不报错，而是悄悄丢掉——
// 在 2.6.1 上实测，命名空间的取值带空格、或键要加引号（k8s/ns）时，返回的是未过滤的全部取值；一个 Grant 里只有部分
// 条件被丢，结果就比授权的范围宽。所以含这类键或取值的 Grant 在这里不发请求（它名下的服务 / 操作不出现在下拉里，
// 检索与详情走完整的 TraceQL，不受影响）：宁可少列，不可越权。
func tagValueGrantSafe(g tc.Grant, m tc.Mapping) bool {
	for _, c := range g.Conds {
		if c.Field != tc.StdService && !tagValueKeySafe(m.Field(c.Field)) {
			return false
		}
		if slices.ContainsFunc(c.Values, func(v string) bool { return !tagValueLiteralSafe(v) }) {
			return false
		}
	}
	return true
}

// tagValueKeySafe 属性键只含字母、数字与 . _ -。
func tagValueKeySafe(key string) bool {
	for _, r := range key {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '.' && r != '_' && r != '-' {
			return false
		}
	}
	return key != ""
}

// tagValueLiteralSafe 取值非空，只含字母、数字、标点、符号与组合记号（没有空白与控制字符），且不含 { } |：
// 这三个字符同样会让取值接口丢掉整个过滤条件（2.6.1 实测）。
func tagValueLiteralSafe(v string) bool {
	for _, r := range v {
		if r == '{' || r == '}' || r == '|' || !unicode.In(r, unicode.L, unicode.N, unicode.P, unicode.S, unicode.M) {
			return false
		}
	}
	return v != ""
}
