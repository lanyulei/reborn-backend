package loki

import (
	"regexp"
	"strconv"
	"strings"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// LogQL 文本的基础构件：字符串字面量、正则转义、标签匹配器。全部是纯函数。

// matcher 一个标签匹配器：流选择器里与管道的标签过滤里写法相同（name op "value"）。
type matcher struct {
	name  string
	op    string // = != =~ !~
	value string
}

func (m matcher) String() string { return m.name + m.op + quote(m.value) }

// quote 把任意文本写成 LogQL 的双引号字符串字面量。LogQL 的双引号字符串按 Go 的转义规则解析，
// strconv.Quote 的产物（\" \\ \n \xNN \uNNNN ……）都在其中。
func quote(s string) string { return strconv.Quote(s) }

// alternation 把若干取值写成只匹配这些字面值的正则（Loki 的标签正则是整串锚定的，不需要再加 ^$）。
func alternation(values []string) string {
	parts := make([]string, len(values))
	for i, v := range values {
		parts[i] = regexp.QuoteMeta(v)
	}
	return strings.Join(parts, "|")
}

// inMatcher name IN values：一个取值用等值，多个用正则。negate 时取反。
func inMatcher(name string, values []string, negate bool) matcher {
	if len(values) == 1 {
		if negate {
			return matcher{name, "!=", values[0]}
		}
		return matcher{name, "=", values[0]}
	}
	if negate {
		return matcher{name, "!~", alternation(values)}
	}
	return matcher{name, "=~", alternation(values)}
}

// validLabelName 报告 s 是否合法的 LogQL 标签名（[A-Za-z_][A-Za-z0-9_]*）。
func validLabelName(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !isLetter(c) && (i == 0 || !isDigit(c)) {
			return false
		}
	}
	return true
}

// sanitizeName 把字段名换成 Loki 解析器（json / logfmt）产出的标签名：不合法的字符换成下划线，
// 数字开头的前面补下划线（与 Loki 对解析出的键的处理一致，所以 a.b 能对上嵌套 JSON 的 a_b）。
func sanitizeName(s string) string {
	b := []byte(s)
	for i, c := range b {
		if !isLetter(c) && !isDigit(c) {
			b[i] = '_'
		}
	}
	if len(b) > 0 && isDigit(b[0]) {
		return "_" + string(b)
	}
	return string(b)
}

func isLetter(c byte) bool { return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_' }

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

// matchesEmpty 报告匹配器是否也匹配「没有这个标签」（空值）。Loki 要求流选择器里至少有一个不匹配空值的匹配器。
func matchesEmpty(m matcher) bool {
	switch m.op {
	case "=":
		return m.value == ""
	case "!=":
		return m.value != ""
	}
	re, err := regexp.Compile("^(?:" + m.value + ")$")
	if err != nil {
		// 编译不了的正则交给 Loki 报错；这里按「匹配空值」算，让调用方补一个兜底匹配器，不影响结果。
		return true
	}
	if m.op == "=~" {
		return re.MatchString("")
	}
	return !re.MatchString("")
}

// hasPositive 是否存在不匹配空值的匹配器。
func hasPositive(ms []matcher) bool {
	for _, m := range ms {
		if !matchesEmpty(m) {
			return true
		}
	}
	return false
}

func joinMatchers(ms []matcher) string {
	parts := make([]string, len(ms))
	for i, m := range ms {
		parts[i] = m.String()
	}
	return strings.Join(parts, ", ")
}

// parserOf 数据源配置的行解析器（缺省 none）。
func parserOf(spec *tc.DatasourceSpec) string {
	if spec.Loki != nil {
		switch spec.Loki.Parser {
		case tc.LokiParserJSON, tc.LokiParserLogfmt:
			return spec.Loki.Parser
		}
	}
	return tc.LokiParserNone
}

// detectedLevel Loki 3.x 自动识别日志级别后写进结构化元数据的标签名。
const detectedLevel = "detected_level"

// 级别字段落在哪里。
const (
	levelNone   = iota // 没有映射 level
	levelLabel         // 流标签：进流选择器
	levelMeta          // 结构化元数据：不需要解析器就能在管道里过滤 / 分组
	levelParsed        // 行里解析出的字段：要先过解析器
)

// levelRef 级别字段的位置与标签名。
type levelRef struct {
	kind int
	name string
}

// resolveLevel 级别字段的落点：映射的字段是流标签 → 用它；映射的就是 detected_level → 结构化元数据；
// 配了解析器 → 当作解析出的字段；都不是（没有解析器、也不是标签）→ 退到 Loki 3.x 自动识别的 detected_level。
func resolveLevel(m tc.Mapping, parser string, labels map[string]bool) levelRef {
	switch {
	case m.Level == "":
		return levelRef{}
	case labels[m.Level]:
		return levelRef{levelLabel, m.Level}
	case m.Level == detectedLevel:
		return levelRef{levelMeta, detectedLevel}
	case parser != tc.LokiParserNone:
		return levelRef{levelParsed, sanitizeName(m.Level)}
	}
	return levelRef{levelMeta, detectedLevel}
}
