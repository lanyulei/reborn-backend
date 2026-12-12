package loki

import (
	"regexp"
	"strings"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// 检索条件 → LogQL。built 是 builder 模式（filters + keyword）翻译后的形态，source 把 builder / native 两种
// 来源统一成「按范围计划渲染出查询文本」。

// built builder 模式的查询条件。
type built struct {
	// sel 流选择器里的匹配器（不含范围）。
	sel []matcher
	// line 行过滤（|= "kw" 等），紧跟选择器。
	line []string
	// pre 解析器之前的标签过滤：结构化元数据字段，不需要解析行。
	pre []matcher
	// post 解析器之后的标签过滤：行里解析出的字段。
	post []matcher
}

// buildQuery 翻译 builder 模式的条件。labels 是该数据源当前的流标签名集合：过滤字段是流标签的进流选择器
// （走索引），不是的放到管道里做标签过滤。
func buildQuery(spec *tc.DatasourceSpec, labels map[string]bool, filters []tc.Filter, keyword string) (*built, error) {
	b := &built{}
	if keyword != "" {
		b.line = append(b.line, "|= "+quote(keyword))
	}
	parser := parserOf(spec)
	for _, f := range filters {
		if err := b.add(spec.Mapping, parser, labels, f); err != nil {
			return nil, err
		}
	}
	return b, nil
}

func (b *built) add(m tc.Mapping, parser string, labels map[string]bool, f tc.Filter) error {
	std := f.Field
	if !tc.IsStdKey(std) {
		std = m.Std(f.Field)
	}
	switch {
	case f.Field == tc.StdTime:
		return tc.Errorf(tc.ReasonQueryInvalid, "the time field cannot be used in a filter; use the time range instead")
	case f.Field == tc.StdMessage && m.Message == "":
		// 没有映射 message：消息就是日志行本身，用行过滤。
		return b.addLine(f)
	case std == tc.StdLevel:
		ref := resolveLevel(m, parser, labels)
		if ref.kind == levelNone {
			return tc.Errorf(tc.ReasonQueryInvalid, "field %q is not mapped on this datasource", f.Field)
		}
		ms, err := filterMatchers(ref.name, f, ref.kind != levelLabel)
		if err != nil {
			return err
		}
		switch ref.kind {
		case levelLabel:
			b.sel = append(b.sel, ms...)
		case levelMeta:
			b.pre = append(b.pre, ms...)
		default:
			b.post = append(b.post, ms...)
		}
		return nil
	}
	backend, _, ok := tc.ResolveField(m, f.Field)
	if !ok {
		return tc.Errorf(tc.ReasonQueryInvalid, "field %q is not mapped on this datasource", f.Field)
	}
	switch {
	case labels[backend]:
		ms, err := filterMatchers(backend, f, false)
		b.sel = append(b.sel, ms...)
		return err
	case validLabelName(backend) && (backend == detectedLevel || parser == tc.LokiParserNone && std != ""):
		// 结构化元数据不用解析行就能过滤。没有解析器时，管理员映射成标准字段而又不是流标签的字段只可能是
		// 结构化元数据（例如 OTLP 接入时的 trace_id）；detected_level 是 Loki 自己写的结构化元数据。
		ms, err := filterMatchers(backend, f, true)
		b.pre = append(b.pre, ms...)
		return err
	case parser != tc.LokiParserNone:
		ms, err := filterMatchers(sanitizeName(backend), f, true)
		b.post = append(b.post, ms...)
		return err
	}
	return tc.Errorf(tc.ReasonUnsupported,
		"field %q is not a stream label, and this datasource has no line parser (parser = none), so Loki cannot filter on it; filter on a stream label, use the keyword search, or set the datasource parser to json / logfmt", f.Field)
}

// addLine 对日志行本身的过滤。
func (b *built) addLine(f tc.Filter) error {
	op := ""
	switch f.Op {
	case tc.OpContains:
		op = "|="
	case tc.OpNotContains:
		op = "!="
	case tc.OpRegex:
		op = "|~"
	case tc.OpNotRegex:
		op = "!~"
	default:
		return tc.Errorf(tc.ReasonUnsupported, "the message of a Loki datasource only supports contains / not_contains / regex / not_regex")
	}
	if f.Op == tc.OpRegex || f.Op == tc.OpNotRegex {
		if err := checkRegex(f.Values[0]); err != nil {
			return err
		}
	}
	b.line = append(b.line, op+" "+quote(f.Values[0]))
	return nil
}

func checkRegex(expr string) error {
	// Loki 用的也是 Go 的 regexp（RE2 语法）：这里编译得过，Loki 就认。
	if _, err := regexp.Compile(expr); err != nil {
		return tc.Errorf(tc.ReasonQueryInvalid, "invalid regular expression (RE2 syntax): %s", strings.TrimPrefix(err.Error(), "error parsing regexp: "))
	}
	return nil
}

// filterMatchers 一个过滤条件对应的匹配器。pipeline 为真时用于管道的标签过滤（解析出的值可能带换行，
// 包含匹配要加 (?s)；「存在」写成不等于空串），否则用于流选择器。
func filterMatchers(name string, f tc.Filter, pipeline bool) ([]matcher, error) {
	one := func(op, value string) ([]matcher, error) { return []matcher{{name, op, value}}, nil }
	sub := func() string {
		prefix := ""
		if pipeline {
			prefix = "(?s)"
		}
		return prefix + ".*" + regexp.QuoteMeta(f.Values[0]) + ".*"
	}
	switch f.Op {
	case tc.OpEq:
		return one("=", f.Values[0])
	case tc.OpNe:
		return one("!=", f.Values[0])
	case tc.OpIn:
		return []matcher{inMatcher(name, f.Values, false)}, nil
	case tc.OpNotIn:
		return []matcher{inMatcher(name, f.Values, true)}, nil
	case tc.OpContains:
		return one("=~", sub())
	case tc.OpNotContains:
		return one("!~", sub())
	case tc.OpRegex, tc.OpNotRegex:
		if err := checkRegex(f.Values[0]); err != nil {
			return nil, err
		}
		if f.Op == tc.OpRegex {
			return one("=~", f.Values[0])
		}
		return one("!~", f.Values[0])
	case tc.OpExists:
		if pipeline {
			return one("!=", "")
		}
		return one("=~", ".+")
	case tc.OpNotExists:
		return one("=", "")
	}
	return nil, tc.Errorf(tc.ReasonQueryInvalid, "filter operator %q is not supported", f.Op)
}

// fallbackLabel 流选择器里没有任何「不匹配空值」的匹配器时用来兜底的标签（写成 label=~".+"，Loki 要求
// 选择器至少有一个这样的匹配器）。优先取映射里确实是流标签的标准字段，其次是 Loki 3.x 给每条流都加的
// service_name，再其次是任意一个现有标签。兜底会漏掉没有这个标签的流——Loki 没有「全部流」的写法。
func fallbackLabel(m tc.Mapping, labels map[string]bool) string {
	for _, k := range []string{tc.StdService, tc.StdNamespace, tc.StdCluster, tc.StdPod, tc.StdHost, tc.StdLevel} {
		if f := m.Field(k); labels[f] {
			return f
		}
	}
	const serviceName = "service_name"
	if labels[serviceName] {
		return serviceName
	}
	best := ""
	for l := range labels {
		if best == "" || l < best {
			best = l
		}
	}
	if best == "" {
		return serviceName
	}
	return best
}

// source 一次查询的条件来源：builder 或 native。按范围计划渲染出 LogQL 文本。
type source struct {
	native   *nativeQuery
	built    *built
	parser   string
	fallback string
}

// newSource 编译查询条件。q.Native 非空时忽略 Filters / Keyword。
func newSource(spec *tc.DatasourceSpec, labels map[string]bool, q *tc.LogQuery) (*source, error) {
	s := &source{parser: parserOf(spec), fallback: fallbackLabel(spec.Mapping, labels)}
	var err error
	if q.Native != "" {
		s.native, err = compileNative(q.Native)
	} else {
		s.built, err = buildQuery(spec, labels, q.Filters, q.Keyword)
	}
	if err != nil {
		return nil, err
	}
	return s, nil
}

// selectorMatchers builder 模式下流选择器的全部匹配器：条件 + 范围，必要时加兜底匹配器。
func (s *source) selectorMatchers(p plan, needPositive bool) []matcher {
	ms := append(append([]matcher{}, s.built.sel...), p.matchers...)
	if needPositive && !hasPositive(ms) {
		ms = append(ms, matcher{s.fallback, "=~", ".+"})
	}
	return ms
}

// selector 流选择器文本（标签取值 / 字段探测接口的 query 参数）。needPositive 为假且没有任何匹配器时返回空串。
func (s *source) selector(p plan, needPositive bool) string {
	if s.native != nil {
		return s.native.selector(p.scope())
	}
	ms := s.selectorMatchers(p, needPositive)
	if len(ms) == 0 {
		return ""
	}
	return "{" + joinMatchers(ms) + "}"
}

// logExpr 日志查询文本。withParser：builder 模式下即使没有需要解析器的过滤条件也带上解析器阶段
// （检索要把解析出的字段带回来；直方图只在按解析出的级别分组时才需要）。原生查询原样执行，不加阶段。
func (s *source) logExpr(p plan, withParser bool) string {
	if s.native != nil {
		return s.native.render(p.scope())
	}
	var b strings.Builder
	b.WriteString("{" + joinMatchers(s.selectorMatchers(p, true)) + "}")
	for _, l := range s.built.line {
		b.WriteString(" " + l)
	}
	for _, m := range s.built.pre {
		b.WriteString(" | " + m.String())
	}
	if s.parser != tc.LokiParserNone && (withParser || len(s.built.post) > 0) {
		b.WriteString(" | " + s.parser)
	}
	for _, m := range s.built.post {
		b.WriteString(" | " + m.String())
	}
	return b.String()
}
