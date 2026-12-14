package biz

import (
	"cmp"
	"slices"
	"strings"
	"time"
)

// 分摊规则条件的属性与比较方式（与 api/cost/v1 的取值一致）。
const (
	FieldAccount      = "account"
	FieldSubAccount   = "sub_account"
	FieldService      = "service"
	FieldRegion       = "region"
	FieldProject      = "project"
	FieldResourceID   = "resource_id"
	FieldResourceName = "resource_name"
	FieldTag          = "tag"
	FieldCIEnv        = "ci_env"
	FieldCIOwner      = "ci_owner"
	FieldCITag        = "ci_tag"
	FieldCIModel      = "ci_model"

	OpIn     = "in"
	OpPrefix = "prefix"
	OpExists = "exists"
)

// 规则数量与条件规模的上限。
const (
	MaxAllocRules      = 200
	maxConditions      = 10
	maxConditionValues = 100
	// maxShares 一条共享规则至多分给的部门数；maxShareWeight 固定比例的权重上限。
	maxShares      = 20
	maxShareWeight = 10000
)

// 分摊方式。
const (
	// ShareSingle 命中的资源整体归到一个部门。
	ShareSingle int32 = 0
	// ShareFixed 按固定权重拆给几个部门（权重归一化）。
	ShareFixed int32 = 1
	// ShareProportional 按候选部门在同一账号、同一账单月份里的直接成本（单一归属资源的费用）比例拆；都没有时平均分。
	ShareProportional int32 = 2
)

// Share 共享规则里的一个部门（cost_alloc_rule.shares 的元素；json 标签是落库契约，发布后不改）。
type Share struct {
	DeptID string `json:"dept_id"`
	// Weight 固定比例的权重（1-10000）；按比例分时忽略（落库为 0）。
	Weight int32 `json:"weight,omitempty"`
	// DeptName 部门名称（列表时填，不落库）。
	DeptName string `json:"-"`
}

// Condition 一个匹配条件（cost_alloc_rule.conditions 的元素；json 标签是落库契约，发布后不改）。
type Condition struct {
	Field  string   `json:"field"`
	Key    string   `json:"key,omitempty"`
	Op     string   `json:"op"`
	Values []string `json:"values,omitempty"`
}

// AllocRule 分摊规则。
type AllocRule struct {
	ID         string
	Name       string
	Priority   int32
	Enabled    bool
	Conditions []Condition
	// DeptID 命中后归到的部门；共享规则（ShareMode ≠ ShareSingle）为空，费用按 Shares 拆给多个部门。
	DeptID      string
	DeptName    string
	ShareMode   int32
	Shares      []Share
	Description string
	// ResourceCount 当前归在这条规则下的资源数（列表时填）。
	ResourceCount int64
	Version       int64
	CreateTime    time.Time
	UpdateTime    time.Time
}

// CIRef 账单资源关联到的 CMDB 资源（只带分摊用得上的几项）。
type CIRef struct {
	ID    string
	Model string
	Env   string
	Owner string
	Tags  []string
}

// AllocSubject 参与规则匹配的一个资源。
type AllocSubject struct {
	AccountID string
	*ResourceDim
}

// validateConditions 校验条件（proto 已限制取值范围，这里补字段之间的约束）。
func validateConditions(conds []Condition) error {
	if len(conds) == 0 || len(conds) > maxConditions {
		return Detail(ErrInvalidArgument, "a rule needs 1 to %d conditions", maxConditions)
	}
	for i := range conds {
		c := &conds[i]
		c.Key = strings.TrimSpace(c.Key)
		switch c.Field {
		case FieldTag:
			if c.Key == "" {
				return Detail(ErrInvalidArgument, "condition %d: a tag condition needs the tag key", i+1)
			}
		case FieldAccount, FieldSubAccount, FieldService, FieldRegion, FieldProject, FieldResourceID, FieldResourceName,
			FieldCIEnv, FieldCIOwner, FieldCITag, FieldCIModel:
			if c.Key != "" {
				return Detail(ErrInvalidArgument, "condition %d: key is only used by tag conditions", i+1)
			}
		default:
			return Detail(ErrInvalidArgument, "condition %d: unknown field %q", i+1, c.Field)
		}
		switch c.Op {
		case OpExists:
			if len(c.Values) != 0 {
				return Detail(ErrInvalidArgument, "condition %d: exists takes no values", i+1)
			}
			if c.Field == FieldAccount || c.Field == FieldService {
				return Detail(ErrInvalidArgument, "condition %d: %s always has a value, exists would match everything", i+1, c.Field)
			}
		case OpIn, OpPrefix:
			if len(c.Values) == 0 || len(c.Values) > maxConditionValues {
				return Detail(ErrInvalidArgument, "condition %d: %s needs 1 to %d values", i+1, c.Op, maxConditionValues)
			}
			if c.Op == OpPrefix && c.Field == FieldAccount {
				return Detail(ErrInvalidArgument, "condition %d: account only supports in", i+1)
			}
			for j, v := range c.Values {
				if c.Values[j] = strings.TrimSpace(v); c.Values[j] == "" {
					return Detail(ErrInvalidArgument, "condition %d: values must not be blank", i+1)
				}
			}
			slices.Sort(c.Values)
			c.Values = slices.Compact(c.Values)
		default:
			return Detail(ErrInvalidArgument, "condition %d: unknown op %q", i+1, c.Op)
		}
	}
	return nil
}

// validateShares 校验共享规则的分摊方式与部门列表（部门是否存在由用例层查）。
func validateShares(mode int32, shares []Share) error {
	switch mode {
	case ShareSingle:
		if len(shares) != 0 {
			return Detail(ErrInvalidArgument, "a single-department rule has no shares")
		}
		return nil
	case ShareFixed, ShareProportional:
	default:
		return Detail(ErrInvalidArgument, "unknown share mode %d", mode)
	}
	if len(shares) < 2 || len(shares) > maxShares {
		return Detail(ErrInvalidArgument, "a shared rule needs 2 to %d departments", maxShares)
	}
	seen := make(map[string]bool, len(shares))
	for i := range shares {
		sh := &shares[i]
		if sh.DeptID == "" {
			return Detail(ErrInvalidArgument, "share %d: department is required", i+1)
		}
		if seen[sh.DeptID] {
			return Detail(ErrInvalidArgument, "share %d: the department appears more than once", i+1)
		}
		seen[sh.DeptID] = true
		if mode == ShareFixed {
			if sh.Weight < 1 || sh.Weight > maxShareWeight {
				return Detail(ErrInvalidArgument, "share %d: weight must be 1 to %d", i+1, maxShareWeight)
			}
		} else {
			sh.Weight = 0
		}
	}
	return nil
}

// subjectValues 取出资源在某个属性上的全部取值（多值属性——CMDB 标签——有多个；没有值返回空）。
func subjectValues(s AllocSubject, c Condition) []string {
	one := func(v string) []string {
		if v == "" {
			return nil
		}
		return []string{v}
	}
	switch c.Field {
	case FieldAccount:
		return one(s.AccountID)
	case FieldSubAccount:
		return one(s.SubAccount)
	case FieldService:
		return one(s.ServiceCode)
	case FieldRegion:
		return one(s.Region)
	case FieldProject:
		return one(s.Project)
	case FieldResourceID:
		return one(s.ResourceID)
	case FieldResourceName:
		return one(s.ResourceName)
	case FieldTag:
		return one(s.Tags[c.Key])
	}
	if s.CI == nil {
		return nil
	}
	switch c.Field {
	case FieldCIEnv:
		return one(s.CI.Env)
	case FieldCIOwner:
		return one(s.CI.Owner)
	case FieldCIModel:
		return one(s.CI.Model)
	case FieldCITag:
		return s.CI.Tags
	}
	return nil
}

// matches 报告资源是否满足一个条件。
func (c Condition) matches(s AllocSubject) bool {
	vals := subjectValues(s, c)
	switch c.Op {
	case OpExists:
		return len(vals) > 0
	case OpIn:
		for _, v := range vals {
			if _, ok := slices.BinarySearch(c.Values, v); ok {
				return true
			}
		}
	case OpPrefix:
		for _, v := range vals {
			for _, p := range c.Values {
				if strings.HasPrefix(v, p) {
					return true
				}
			}
		}
	}
	return false
}

// RuleSet 一份规则集的快照：启用的规则按优先级排好，Version 是取快照时的规则集版本。
type RuleSet struct {
	Version int64
	rules   []*AllocRule
}

// NewRuleSet 由规则列表构造快照：只留启用的，按（优先级, 创建时间, ID）排序；条件的取值排序以便二分查找。
func NewRuleSet(version int64, rules []*AllocRule) *RuleSet {
	rs := &RuleSet{Version: version, rules: make([]*AllocRule, 0, len(rules))}
	for _, r := range rules {
		if !r.Enabled {
			continue
		}
		cp := *r
		cp.Conditions = make([]Condition, len(r.Conditions))
		for i, c := range r.Conditions {
			c.Values = slices.Clone(c.Values)
			slices.Sort(c.Values)
			cp.Conditions[i] = c
		}
		rs.rules = append(rs.rules, &cp)
	}
	slices.SortStableFunc(rs.rules, func(a, b *AllocRule) int {
		if c := cmp.Compare(a.Priority, b.Priority); c != 0 {
			return c
		}
		if c := a.CreateTime.Compare(b.CreateTime); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return rs
}

// Match 返回第一条命中的规则；都不命中返回 nil（未分摊）。没有条件的规则不命中任何资源（防御：校验保证至少一个）。
func (rs *RuleSet) Match(s AllocSubject) *AllocRule {
	for _, r := range rs.rules {
		if len(r.Conditions) == 0 {
			continue
		}
		hit := true
		for _, c := range r.Conditions {
			if !c.matches(s) {
				hit = false
				break
			}
		}
		if hit {
			return r
		}
	}
	return nil
}

// Apply 给一批资源填上归属（DeptID / RuleID）；未命中的清空。共享规则命中的资源 DeptID 为空、RuleID 指向规则。
func (rs *RuleSet) Apply(accountID string, dims []*ResourceDim) {
	for _, d := range dims {
		d.DeptID, d.RuleID = "", ""
		if r := rs.Match(AllocSubject{AccountID: accountID, ResourceDim: d}); r != nil {
			d.DeptID, d.RuleID = r.DeptID, r.ID
		}
	}
}
