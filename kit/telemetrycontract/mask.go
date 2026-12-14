package telemetrycontract

import (
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"
)

// 脱敏：规则是一条 Go RE2 正则 + 替换方式，数据面对日志的消息与字段值、span 的属性应用；core 的「测试规则」
// 用同一份实现，所见即所得。

// 脱敏方式（telemetry_mask_rule.mode）。
const (
	// MaskModeReplace 命中的片段整体替换为 ***。
	MaskModeReplace int32 = 1
	// MaskModeKeep 保留命中片段的首 keep_head、尾 keep_tail 个字符，中间每个字符换成 *。
	MaskModeKeep int32 = 2
)

// 脱敏规则的边界。
const (
	MaxMaskRules       = 50
	MaxMaskPatternLen  = 512
	MaxMaskKeep        = 32
	MaxMaskFields      = 50
	MaxMaskDatasources = 100
	// MaskReplacement MaskModeReplace 的替换文本。
	MaskReplacement = "***"
	// MaskFieldMessage 作用字段里表示「日志消息」的名字。
	MaskFieldMessage = StdMessage
)

// MaskRule 一条脱敏规则（telemetry_mask_rule 的一行）。
type MaskRule struct {
	ID      string `json:"id,omitempty"`
	Name    string `json:"name,omitempty"`
	Pattern string `json:"pattern"`
	Mode    int32  `json:"mode"`
	// KeepHead / KeepTail 只在 MaskModeKeep 下有意义。
	KeepHead int32 `json:"keep_head,omitempty"`
	KeepTail int32 `json:"keep_tail,omitempty"`
	// DatasourceIDs 作用的数据源；空 = 全部。
	DatasourceIDs []string `json:"datasource_ids,omitempty"`
	// Fields 作用的字段名（message 指日志消息，其余是字段 / 属性键）；空 = 消息与全部字段值。
	Fields  []string `json:"fields,omitempty"`
	Enabled bool     `json:"enabled"`
}

// AppliesTo 规则是否作用于该数据源。
func (r MaskRule) AppliesTo(datasourceID string) bool {
	return len(r.DatasourceIDs) == 0 || slices.Contains(r.DatasourceIDs, datasourceID)
}

// CompiledMaskRule 编译好的规则。
type CompiledMaskRule struct {
	rule MaskRule
	re   *regexp.Regexp
}

// CompileMaskRule 校验并编译一条规则（保存时与加载时都用它）：pattern 非空、不超过 MaxMaskPatternLen、是合法的
// RE2 正则且不匹配空串（匹配空串的规则会在每个字符间插入替换文本）；mode 合法；keep_head / keep_tail 在范围内。
func CompileMaskRule(r MaskRule) (*CompiledMaskRule, error) {
	if r.Pattern == "" || len(r.Pattern) > MaxMaskPatternLen {
		return nil, Errorf(ReasonQueryInvalid, "mask pattern is required and at most %d characters", MaxMaskPatternLen)
	}
	if r.Mode != MaskModeReplace && r.Mode != MaskModeKeep {
		return nil, Errorf(ReasonQueryInvalid, "mask mode must be 1 or 2")
	}
	if r.KeepHead < 0 || r.KeepHead > MaxMaskKeep || r.KeepTail < 0 || r.KeepTail > MaxMaskKeep {
		return nil, Errorf(ReasonQueryInvalid, "keep_head / keep_tail must be between 0 and %d", MaxMaskKeep)
	}
	if len(r.Fields) > MaxMaskFields {
		return nil, Errorf(ReasonQueryInvalid, "at most %d fields are supported", MaxMaskFields)
	}
	for _, f := range r.Fields {
		if !ValidFieldName(f) {
			return nil, Errorf(ReasonQueryInvalid, "mask field %q is not a valid field name", f)
		}
	}
	re, err := regexp.Compile(r.Pattern)
	if err != nil {
		return nil, Errorf(ReasonQueryInvalid, "mask pattern is not a valid regular expression: %s", err.Error())
	}
	if re.MatchString("") {
		return nil, Errorf(ReasonQueryInvalid, "mask pattern must not match the empty string")
	}
	return &CompiledMaskRule{rule: r, re: re}, nil
}

// Rule 原始规则。
func (c *CompiledMaskRule) Rule() MaskRule { return c.rule }

// Apply 对一段文本应用规则，返回替换后的文本。
func (c *CompiledMaskRule) Apply(s string) string {
	if s == "" {
		return s
	}
	if c.rule.Mode == MaskModeReplace {
		return c.re.ReplaceAllLiteralString(s, MaskReplacement)
	}
	head, tail := int(c.rule.KeepHead), int(c.rule.KeepTail)
	return c.re.ReplaceAllStringFunc(s, func(m string) string { return keepEnds(m, head, tail) })
}

// Count 文本里命中的片段数（「测试规则」展示用）。
func (c *CompiledMaskRule) Count(s string) int { return len(c.re.FindAllStringIndex(s, -1)) }

// keepEnds 保留首 head、尾 tail 个字符，中间每个字符换成 *。片段不比 head+tail 长时全部换成 *：否则短片段
// 会被原样放出去，等于没脱敏。
func keepEnds(m string, head, tail int) string {
	n := utf8.RuneCountInString(m)
	if n <= head+tail {
		return strings.Repeat("*", n)
	}
	runes := []rune(m)
	var b strings.Builder
	b.Grow(len(m))
	b.WriteString(string(runes[:head]))
	b.WriteString(strings.Repeat("*", n-head-tail))
	b.WriteString(string(runes[n-tail:]))
	return b.String()
}

// appliesToField 规则是否作用于该字段名（message 指日志消息）。按 sameFieldLoosely 宽松匹配：行与 span 里的键是
// 各后端的规范名（Elasticsearch 的 phone、ClickHouse 的 LogAttributes.user.phone、Loki 解析出的 phone），而管理员
// 在字段列表里看到、写进规则的可能是别名（phone.keyword、user.phone）；按名字精确匹配的话，规则在字段取值统计里
// 生效、在行里却漏遮。宁可多遮（phone 的规则也会遮 user.phone），不可漏遮。
func (c *CompiledMaskRule) appliesToField(name string) bool {
	if len(c.rule.Fields) == 0 {
		return true
	}
	for _, f := range c.rule.Fields {
		if f == name || sameFieldLoosely(f, name) {
			return true
		}
	}
	return false
}

// Masker 一个数据源上生效的全部规则，按给定顺序依次应用。零值 / nil 不做任何替换。
type Masker struct {
	rules []*CompiledMaskRule
}

// NewMasker 取 rules 里启用且作用于 datasourceID 的规则并编译。编译不过的规则跳过并在 invalid 里给出它的 ID
// （保存时已校验过，出现即数据被绕过接口改坏了；调用方记日志）。datasourceID 为空 = 不按数据源筛选。
func NewMasker(rules []MaskRule, datasourceID string) (m *Masker, invalid []string) {
	m = &Masker{}
	for _, r := range rules {
		if !r.Enabled || (datasourceID != "" && !r.AppliesTo(datasourceID)) {
			continue
		}
		c, err := CompileMaskRule(r)
		if err != nil {
			invalid = append(invalid, r.ID)
			continue
		}
		m.rules = append(m.rules, c)
	}
	return m, invalid
}

// Empty 没有任何生效的规则。
func (m *Masker) Empty() bool { return m == nil || len(m.rules) == 0 }

// Message 脱敏日志消息。
func (m *Masker) Message(s string) string { return m.Value(MaskFieldMessage, s) }

// Value 脱敏名为 field 的字段值。
func (m *Masker) Value(field, s string) string {
	if m.Empty() || s == "" {
		return s
	}
	for _, c := range m.rules {
		if c.appliesToField(field) {
			s = c.Apply(s)
		}
	}
	return s
}

// QueriedValue 脱敏「按字段名查出来的取值」（字段取值统计）。与 Value 的区别：调用者给的字段名可能只是规则里那个
// 字段的别名——Elasticsearch 的 phone.keyword 与 phone、ClickHouse 里 user.phone 与 LogAttributes.user.phone 是
// 同一份数据，映射成日志消息的后端字段（isMessage）与 message 也是。按名字精确匹配的话，换个别名就拿到了规则要遮的
// 原文，所以这里宽松匹配（sameFieldLoosely）：一个名字按「.」分段连续地出现在另一个里，规则就生效。
// 宁可多遮（phone 的规则也会遮 user.phone 的取值），不可漏遮。
func (m *Masker) QueriedValue(field string, isMessage bool, s string) string {
	if m.Empty() || s == "" {
		return s
	}
	for _, c := range m.rules {
		applies := len(c.rule.Fields) == 0
		for _, f := range c.rule.Fields {
			if applies {
				break
			}
			applies = (isMessage && f == MaskFieldMessage) || sameFieldLoosely(f, field)
		}
		if applies {
			s = c.Apply(s)
		}
	}
	return s
}

// sameFieldLoosely 去掉 .keyword 后，较短的字段名按「.」分段连续地出现在较长的那个里：相同、是它的后缀
// （user.phone 与 LogAttributes.user.phone）、或是它的前缀（phone 与子字段 phone.raw——Elasticsearch 的多字段
// 是同一份数据）。
func sameFieldLoosely(a, b string) bool {
	a, b = strings.TrimSuffix(a, ".keyword"), strings.TrimSuffix(b, ".keyword")
	if len(a) > len(b) {
		a, b = b, a
	}
	return a != "" && strings.Contains("."+b+".", "."+a+".")
}

// Map 就地脱敏一组字段值（键是字段名）。
func (m *Masker) Map(fields map[string]string) {
	if m.Empty() {
		return
	}
	for k, v := range fields {
		if nv := m.Value(k, v); nv != v {
			fields[k] = nv
		}
	}
}

// Row 就地脱敏一行日志：消息与 Fields 的值。Std 里的值不动——它们是数据范围判定与关联跳转用的标识
// （集群、命名空间、服务、主机、容器组、trace id），改了就对不上了。
func (m *Masker) Row(row *LogRow) {
	if m.Empty() {
		return
	}
	row.Message = m.Message(row.Message)
	m.Map(row.Fields)
}

// MaskFieldOperation / MaskFieldEventName 操作名与事件名在脱敏规则里的字段名：操作名常是带标识的 URL 路径
// （GET /users/13812345678），不限定字段的规则对它们同样生效；限定了字段的规则写这两个名字可以只遮它们。
const (
	MaskFieldOperation = "operation"
	MaskFieldEventName = "event.name"
)

// Span 就地脱敏一个 span：操作名、attributes / resource 的值、事件名与事件属性的值。
func (m *Masker) Span(sp *Span) {
	if m.Empty() {
		return
	}
	sp.Operation = m.Value(MaskFieldOperation, sp.Operation)
	m.Map(sp.Attributes)
	m.Map(sp.Resource)
	for i := range sp.Events {
		sp.Events[i].Name = m.Value(MaskFieldEventName, sp.Events[i].Name)
		m.Map(sp.Events[i].Attributes)
	}
}

// Operation 脱敏一个操作名（链路摘要的根操作、操作列表）；与 Span 里对操作名的处理同一口径。
func (m *Masker) Operation(s string) string { return m.Value(MaskFieldOperation, s) }
