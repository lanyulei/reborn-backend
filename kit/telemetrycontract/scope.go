package telemetrycontract

import (
	"slices"
	"strings"
)

// 数据范围：core 算出、随信封下发，数据面注入查询并逐行复核。
//
//	Cond  field IN values
//	Grant conds 的合取；空 conds = 该数据源不受限
//	Scope grants 的析取；Unrestricted=false 且 grants 为空 = 无权（core 直接 403，不会发到数据面）

// 数据范围的边界。
const (
	// MaxGrants 规整后 Grant 数的上限（超出 core 返回 400 TELEMETRY_SCOPE_TOO_COMPLEX）。
	MaxGrants = 64
	// MaxCondValues 一个条件的取值个数上限。
	MaxCondValues = 500
	// MaxCondValueLen 单个取值的长度上限。
	MaxCondValueLen = 253
	// LokiMaxGrants Loki 合并后仍需分别查询的 Grant 数上限（超出数据面返回 400 TELEMETRY_SCOPE_TOO_COMPLEX）。
	LokiMaxGrants = 8
)

// scopeFields 数据范围条件可用的标准字段键。
var scopeFields = []string{StdCluster, StdNamespace, StdService, StdHost, StdPod}

// ScopeFields 数据范围条件可用的标准字段键（固定顺序）。返回副本。
func ScopeFields() []string { return slices.Clone(scopeFields) }

// IsScopeField 报告 field 能否用在数据范围条件里。
func IsScopeField(field string) bool { return slices.Contains(scopeFields, field) }

// Cond 一个条件：标准字段 field 的值在 values 之内。
type Cond struct {
	Field  string   `json:"field"`
	Values []string `json:"values"`
}

// Grant 一组条件的合取。
type Grant struct {
	Conds []Cond `json:"conds"`
}

// Scope 一次查询的数据范围。
type Scope struct {
	Unrestricted bool    `json:"unrestricted"`
	Grants       []Grant `json:"grants,omitempty"`
}

// Unrestricted 不受限的范围。
func Unrestricted() Scope { return Scope{Unrestricted: true} }

// Denied 报告范围是否为「无权」：既不是不受限，也没有任何 Grant。
func (s Scope) Denied() bool { return !s.Unrestricted && len(s.Grants) == 0 }

// Allows 报告一行数据（按标准字段键取好的值）是否在范围内：不受限恒为真；否则至少满足一个 Grant——
// 该 Grant 的每个条件，行里对应字段的值都在取值集合内。行里缺某个字段按空串处理，空串不在任何取值集合里
// （规整时空取值已被剔除），所以缺字段的行一律不通过：宁可少给，不可多给。
func (s Scope) Allows(std map[string]string) bool {
	if s.Unrestricted {
		return true
	}
	for _, g := range s.Grants {
		if g.allows(std) {
			return true
		}
	}
	return false
}

func (g Grant) allows(std map[string]string) bool {
	if len(g.Conds) == 0 {
		// 规整后的 Scope 不会带空 Grant（它等于不受限）；未规整的输入按字面语义放行。
		return true
	}
	for _, c := range g.Conds {
		v := std[c.Field]
		if v == "" || !slices.Contains(c.Values, v) {
			return false
		}
	}
	return true
}

// Fields 范围里用到的全部字段（去重，按 ScopeFields 的顺序）。
func (s Scope) Fields() []string {
	var out []string
	for _, f := range scopeFields {
		if s.uses(f) {
			out = append(out, f)
		}
	}
	return out
}

func (s Scope) uses(field string) bool {
	for _, g := range s.Grants {
		for _, c := range g.Conds {
			if c.Field == field {
				return true
			}
		}
	}
	return false
}

// ValidateConds 校验一条范围规则的条件（保存时用）：字段须是 ScopeFields 之一且不重复，取值非空、无首尾空白、
// 不超过长度与个数上限。空 conds 合法（= 该数据源不受限）。
func ValidateConds(conds []Cond) error {
	seen := map[string]bool{}
	for _, c := range conds {
		if !IsScopeField(c.Field) {
			return Errorf(ReasonQueryInvalid, "scope field %q is not one of %s", c.Field, strings.Join(scopeFields, ", "))
		}
		if seen[c.Field] {
			return Errorf(ReasonQueryInvalid, "scope field %q appears more than once", c.Field)
		}
		seen[c.Field] = true
		if len(c.Values) == 0 || len(c.Values) > MaxCondValues {
			return Errorf(ReasonQueryInvalid, "scope field %q needs 1-%d values", c.Field, MaxCondValues)
		}
		for _, v := range c.Values {
			if !trimmed(v) || len(v) > MaxCondValueLen {
				return Errorf(ReasonQueryInvalid, "scope field %q has an empty, padded or over-long value", c.Field)
			}
		}
	}
	return nil
}

// NormalizeScope 把各来源的 Grant 规整成下发用的 Scope：
//  1. 每个 Grant 内：同一字段的多个条件取交集（合取），取值去重排序、剔除空串，条件按 ScopeFields 的顺序排；
//     某个条件的取值为空（交集为空）时这个 Grant 什么都匹配不到，整个丢弃；字段不是 ScopeFields 之一的 Grant
//     无法强制，同样丢弃。
//  2. 任一 Grant 的条件为空 → 不受限。
//  3. 去掉被其它 Grant 包含的 Grant（A 包含 B：A 的每个条件，B 都有同字段的条件且取值是 A 的子集）。
//  4. 结果按内容排序（同一输入集合的输出稳定，可直接比较与缓存）；超过 MaxGrants 返回
//     TELEMETRY_SCOPE_TOO_COMPLEX。
//
// 输入为空返回「无权」的 Scope（Denied() 为真）。输入不会被修改。
func NormalizeScope(grants []Grant) (Scope, error) {
	norm := make([]Grant, 0, len(grants))
	for _, g := range grants {
		ng, ok := normalizeGrant(g)
		if !ok {
			continue
		}
		if len(ng.Conds) == 0 {
			return Unrestricted(), nil
		}
		norm = append(norm, ng)
	}
	// 条件少的（更宽）排前面：包含关系只可能是「前面的包含后面的」或两者相等，一趟就能筛完。
	slices.SortStableFunc(norm, compareGrants)
	out := make([]Grant, 0, len(norm))
	for _, g := range norm {
		covered := false
		for _, kept := range out {
			if kept.contains(g) {
				covered = true
				break
			}
		}
		if covered {
			continue
		}
		// g 更宽时替换掉已保留的被包含者（同条件数但取值更大的情况）。
		out = slices.DeleteFunc(out, func(kept Grant) bool { return g.contains(kept) })
		out = append(out, g)
	}
	if len(out) > MaxGrants {
		return Scope{}, Errorf(ReasonScopeTooComplex, "data scope has %d grants after merging, at most %d are supported", len(out), MaxGrants)
	}
	slices.SortStableFunc(out, compareGrants)
	if len(out) == 0 {
		out = nil
	}
	return Scope{Grants: out}, nil
}

// normalizeGrant 规整一个 Grant；ok=false 表示它匹配不到任何行或无法强制，应丢弃。
func normalizeGrant(g Grant) (Grant, bool) {
	byField := map[string][]string{}
	for _, c := range g.Conds {
		if !IsScopeField(c.Field) {
			return Grant{}, false
		}
		vals := make([]string, 0, len(c.Values))
		for _, v := range c.Values {
			if v != "" {
				vals = append(vals, v)
			}
		}
		slices.Sort(vals)
		vals = slices.Compact(vals)
		if prev, dup := byField[c.Field]; dup {
			vals = intersectSorted(prev, vals)
		}
		if len(vals) == 0 {
			return Grant{}, false
		}
		byField[c.Field] = vals
	}
	out := Grant{Conds: make([]Cond, 0, len(byField))}
	for _, f := range scopeFields {
		if vals, ok := byField[f]; ok {
			out.Conds = append(out.Conds, Cond{Field: f, Values: vals})
		}
	}
	return out, true
}

// contains 报告 g 是否包含 other（other 允许的行 g 都允许）。两者都须已规整。
func (g Grant) contains(other Grant) bool {
	for _, c := range g.Conds {
		oc, ok := other.cond(c.Field)
		if !ok || !subsetSorted(oc.Values, c.Values) {
			return false
		}
	}
	return true
}

func (g Grant) cond(field string) (Cond, bool) {
	for _, c := range g.Conds {
		if c.Field == field {
			return c, true
		}
	}
	return Cond{}, false
}

// compareGrants 排序键：条件数升序，其次逐条件比较字段与取值。
func compareGrants(a, b Grant) int {
	if d := len(a.Conds) - len(b.Conds); d != 0 {
		return d
	}
	for i := range a.Conds {
		if d := strings.Compare(a.Conds[i].Field, b.Conds[i].Field); d != 0 {
			return d
		}
		if d := slices.Compare(a.Conds[i].Values, b.Conds[i].Values); d != 0 {
			return d
		}
	}
	return 0
}

// intersectSorted 两个已排序去重切片的交集。
func intersectSorted(a, b []string) []string {
	out := make([]string, 0, min(len(a), len(b)))
	for i, j := 0, 0; i < len(a) && j < len(b); {
		switch d := strings.Compare(a[i], b[j]); {
		case d == 0:
			out = append(out, a[i])
			i++
			j++
		case d < 0:
			i++
		default:
			j++
		}
	}
	return out
}

// subsetSorted 报告已排序去重的 sub 是否是 super 的子集。
func subsetSorted(sub, super []string) bool {
	if len(sub) > len(super) {
		return false
	}
	j := 0
	for _, v := range sub {
		for j < len(super) && super[j] < v {
			j++
		}
		if j == len(super) || super[j] != v {
			return false
		}
		j++
	}
	return true
}
