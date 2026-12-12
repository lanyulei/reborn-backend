package elasticsearch

import (
	"strings"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// 查询翻译：全是纯函数，输出的是待序列化的 JSON 值（map / slice / string），不拼任何查询字符串。
//
// 生成的查询永远是这个形状——
//
//	{"bool": {
//	    "must":     [ 用户的全文条件：原生 query_string，或关键字 ],
//	    "filter":   [ 时间范围, 数据范围（受限时）, 其后才是用户的过滤条件与调用方追加的条件 ],
//	    "must_not": [ 用户的否定条件、翻页时排除的行 ]
//	}}
//
// 数据范围固定在 filter[1]：filter 里的各项是合取，用户的任何输入都只能再收窄结果，放不宽。

// obj 一个 JSON 对象。
type obj = map[string]any

// builder 查询翻译的上下文：字段映射与本次用到的字段的类型。
type builder struct {
	m    tc.Mapping
	caps capsView
}

// parts 最外层 bool 查询的三个子句。
type parts struct {
	must, filter, mustNot []any
}

// query 组装成最外层的 bool 查询。
func (p *parts) query() obj {
	b := obj{"filter": p.filter}
	if len(p.must) > 0 {
		b["must"] = p.must
	}
	if len(p.mustNot) > 0 {
		b["must_not"] = p.mustNot
	}
	return obj{"bool": b}
}

var matchNone = obj{"match_none": obj{}}

// timeRange 时间范围 [fromMs, toMs)。
func timeRange(field string, fromMs, toMs int64) obj {
	return obj{"range": obj{field: obj{"gte": fromMs, "lt": toMs, "format": "epoch_millis"}}}
}

// base 每个查询都有的两项：时间范围与数据范围。
func (b builder) base(scope tc.Scope, fromMs, toMs int64) (*parts, error) {
	p := &parts{filter: []any{timeRange(b.m.Time, fromMs, toMs)}}
	sc, err := b.scopeClause(scope)
	if err != nil {
		return nil, err
	}
	if sc != nil {
		p.filter = append(p.filter, sc)
	}
	return p, nil
}

// logQuery 把检索条件连同数据范围翻译成查询。q.Native 非空时只用它（忽略 Filters / Keyword）。
func (b builder) logQuery(scope tc.Scope, q *tc.LogQuery) (*parts, error) {
	p, err := b.base(scope, q.FromMs, q.ToMs)
	if err != nil {
		return nil, err
	}
	if q.Native != "" {
		if strings.TrimSpace(q.Native) != "" {
			p.must = append(p.must, b.native(q.Native))
		}
		return p, nil
	}
	for _, f := range q.Filters {
		clause, negate, err := b.filterClause(f)
		if err != nil {
			return nil, err
		}
		if negate {
			p.mustNot = append(p.mustNot, clause)
		} else {
			p.filter = append(p.filter, clause)
		}
	}
	if strings.TrimSpace(q.Keyword) != "" {
		p.must = append(p.must, b.keyword(q.Keyword))
	}
	return p, nil
}

// scopeClause 数据范围 → 一个 filter 子句：各 Grant 的析取（should + minimum_should_match: 1），Grant 内是各条件的
// 合取（filter 里的 terms）。不受限返回 nil。
//
// 范围条件必须是精确匹配，放宽一点都不行（聚合类结果没有逐行复核兜底）：
//   - 条件的字段没有映射 → 这个 Grant 匹配不到任何行（不是忽略该条件）；
//   - 字段是 text 且没有 .keyword 子字段 → 无法精确匹配，整个查询拒绝执行，而不是退到分词匹配。
func (b builder) scopeClause(scope tc.Scope) (any, error) {
	if scope.Unrestricted {
		return nil, nil
	}
	should := make([]any, 0, len(scope.Grants))
	for _, g := range scope.Grants {
		conds := make([]any, 0, len(g.Conds))
		for _, c := range g.Conds {
			field := b.m.Field(c.Field)
			if !tc.IsScopeField(c.Field) || !tc.ValidFieldName(field) || len(c.Values) == 0 {
				conds = []any{matchNone}
				break
			}
			targets := b.caps.exact(field)
			if len(targets) == 0 {
				return nil, tc.Errorf(tc.ReasonUnsupported,
					"data scope cannot be enforced: field %q is a text field without a .keyword sub-field; map the %s field to a keyword field", field, c.Field)
			}
			conds = append(conds, onTargets(targets, func(f string) obj { return obj{"terms": obj{f: c.Values}} }))
		}
		if len(conds) == 0 {
			// 规整后的范围不会带空 Grant（它等于不受限）；真出现了按字面语义处理。
			should = append(should, obj{"match_all": obj{}})
			continue
		}
		should = append(should, obj{"bool": obj{"filter": conds}})
	}
	if len(should) == 0 {
		// 无权的范围不该到这里（用例层已拒绝）；到了也不能当成不受限。
		return matchNone, nil
	}
	return obj{"bool": obj{"should": should, "minimum_should_match": 1}}, nil
}

// onTargets 把一个字段级的子句铺到各落点上：落点限定了索引的再与 _index 合取，多个落点取析取。
func onTargets(targets []target, clause func(field string) obj) any {
	out := make([]any, 0, len(targets))
	for _, t := range targets {
		c := clause(t.field)
		if len(t.indices) > 0 {
			c = obj{"bool": obj{"filter": []any{c, obj{"terms": obj{"_index": t.indices}}}}}
		}
		out = append(out, c)
	}
	if len(out) == 1 {
		return out[0]
	}
	return obj{"bool": obj{"should": out, "minimum_should_match": 1}}
}

// filterClause 一个过滤条件 → 子句；negate 为真时调用方把它放进 must_not。字段名只接受契约校验过的名字
// （标准字段键经映射换成后端字段，未映射报错）。
//
//	eq / in        精确匹配（terms，落点见 capsView.exact）；字段只有 text、没有 .keyword 时退到 match_phrase
//	               （按词元的短语匹配，是近似：会多匹配到「包含这个短语」的值）
//	contains       消息字段用 match_phrase（按词元，走倒排，快）；其它字段用 wildcard *值*（值里的通配符转义）
//	regex          regexp（Lucene 正则，整值匹配）
//	exists         exists
func (b builder) filterClause(f tc.Filter) (clause any, negate bool, err error) {
	field, std, ok := tc.ResolveField(b.m, f.Field)
	if !ok {
		return nil, false, tc.Errorf(tc.ReasonQueryInvalid, "filter field %q is not a valid field name or is not mapped on this datasource", f.Field)
	}
	if err := f.Validate(); err != nil {
		return nil, false, err
	}
	targets := b.caps.exact(field)
	switch f.Op {
	case tc.OpEq, tc.OpIn, tc.OpNe, tc.OpNotIn:
		clause = b.equals(field, f.Values)
	case tc.OpContains, tc.OpNotContains:
		if std == tc.StdMessage && b.caps.hasText(field) || len(targets) == 0 {
			clause = obj{"match_phrase": obj{field: obj{"query": f.Values[0]}}}
		} else {
			pattern := "*" + escapeWildcard(f.Values[0]) + "*"
			clause = onTargets(targets, func(tf string) obj { return obj{"wildcard": obj{tf: obj{"value": pattern}}} })
		}
	case tc.OpRegex, tc.OpNotRegex:
		if len(targets) == 0 {
			targets = []target{{field: field}}
		}
		clause = onTargets(targets, func(tf string) obj { return obj{"regexp": obj{tf: obj{"value": f.Values[0]}}} })
	case tc.OpExists, tc.OpNotExists:
		clause = obj{"exists": obj{"field": field}}
	}
	switch f.Op {
	case tc.OpNe, tc.OpNotIn, tc.OpNotContains, tc.OpNotRegex, tc.OpNotExists:
		negate = true
	}
	return clause, negate, nil
}

// equals 字段值在 values 之内（用户条件的口径：没有精确落点时退到 match_phrase）。
func (b builder) equals(field string, values []string) any {
	targets := b.caps.exact(field)
	if len(targets) > 0 {
		return onTargets(targets, func(tf string) obj { return obj{"terms": obj{tf: values}} })
	}
	phrases := make([]any, 0, len(values))
	for _, v := range values {
		phrases = append(phrases, obj{"match_phrase": obj{field: obj{"query": v}}})
	}
	if len(phrases) == 1 {
		return phrases[0]
	}
	return obj{"bool": obj{"should": phrases, "minimum_should_match": 1}}
}

// keyword 关键字（全文包含）。消息字段是 text 时用 match_phrase：按词元的短语匹配，是倒排索引能高效回答的
// 「包含」里最接近子串语义的（不匹配词的一部分：搜 err 找不到 error）。消息字段不分词（keyword 等）时用
// wildcard 做真正的子串匹配；没有映射消息字段时对索引的缺省检索字段做短语匹配。
func (b builder) keyword(kw string) obj {
	msg := b.m.Message
	switch {
	case !tc.ValidFieldName(msg):
		return obj{"multi_match": obj{"query": kw, "type": "phrase", "lenient": true}}
	case len(b.caps[msg].types) > 0 && !b.caps.hasText(msg):
		return obj{"wildcard": obj{msg: obj{"value": "*" + escapeWildcard(kw) + "*"}}}
	}
	return obj{"match_phrase": obj{msg: obj{"query": kw}}}
}

// native 原生查询：用户文本原样作为 query_string 的 query 值。它只是 bool.must 里的一个叶子子句——
// 文本里写什么（*、_exists_、括号、OR）都只在这个子句内部解释，改不了外层结构，更碰不到 filter 里的范围。
func (b builder) native(text string) obj {
	qs := obj{"query": text, "analyze_wildcard": true, "lenient": true}
	if tc.ValidFieldName(b.m.Message) {
		qs["default_field"] = b.m.Message
	}
	return obj{"query_string": qs}
}

// escapeWildcard 转义 wildcard 查询里的特殊字符（* ? \），让用户的值只按字面匹配。
func escapeWildcard(s string) string {
	var sb strings.Builder
	sb.Grow(len(s) + 8)
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '*', '?', '\\':
			sb.WriteByte('\\')
		}
		sb.WriteByte(s[i])
	}
	return sb.String()
}
