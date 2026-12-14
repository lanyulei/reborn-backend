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
)

// Condition 一个匹配条件（cost_alloc_rule.conditions 的元素；json 标签是落库契约，发布后不改）。
type Condition struct {
	Field  string   `json:"field"`
	Key    string   `json:"key,omitempty"`
	Op     string   `json:"op"`
	Values []string `json:"values,omitempty"`
}

// AllocRule 分摊规则。
type AllocRule struct {
	ID          string
	Name        string
	Priority    int32
	Enabled     bool
	Conditions  []Condition
	DeptID      string
	DeptName    string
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

// Apply 给一批资源填上归属（DeptID / RuleID）；未命中的清空。
func (rs *RuleSet) Apply(accountID string, dims []*ResourceDim) {
	for _, d := range dims {
		d.DeptID, d.RuleID = "", ""
		if r := rs.Match(AllocSubject{AccountID: accountID, ResourceDim: d}); r != nil {
			d.DeptID, d.RuleID = r.DeptID, r.ID
		}
	}
}
