package provisioncontract

import (
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// ---------------------------------------------------------------------------
// 变量表单定义的扩展（三期：表单化服务目录）
//
// 都只增字段，缺省为零值，旧模板版本的定义照常可用。这里只有结构与纯校验，前端按它渲染表单。
// ---------------------------------------------------------------------------

// 实时候选项的查询（VarOptionsSource.Query）。候选项取自栈所在云账号的云上实际数据，由执行引擎用只读凭据查。
const (
	OptionsZones          = "zones"           // 可用区
	OptionsInstanceTypes  = "instance_types"  // 实例规格
	OptionsImages         = "images"          // 镜像
	OptionsVPCs           = "vpcs"            // 专有网络
	OptionsVSwitches      = "vswitches"       // 子网 / 交换机（可依赖一个取值为专有网络标识的变量）
	OptionsSecurityGroups = "security_groups" // 安全组（可依赖一个取值为专有网络标识的变量）
)

// optionQueries 查询与它可依赖的参数名（空 = 不依赖）。依赖的变量在表单里取值，随请求带给引擎。
var optionQueries = map[string]string{
	OptionsZones: "", OptionsInstanceTypes: "zone", OptionsImages: "zone",
	OptionsVPCs: "", OptionsVSwitches: "vpc", OptionsSecurityGroups: "vpc",
}

// ValidOptionsQuery 报告查询名是否受支持。
func ValidOptionsQuery(q string) bool {
	_, ok := optionQueries[q]
	return ok
}

// VarCondition 显隐联动：被引用的变量取 Values 之一时，这个变量才显示（也才要求必填）。
type VarCondition struct {
	Variable string            `json:"variable"`
	Values   []json.RawMessage `json:"values"`
}

// VarRule 取值校验。按变量类型只用其中一部分：字符串用 MinLen / MaxLen / Pattern，数字用 Min / Max，
// 列表与映射用 MinItems / MaxItems；其余须为零值（数字的上下限是指针，未设为 nil）。
type VarRule struct {
	MinLen   int      `json:"min_len,omitempty"`
	MaxLen   int      `json:"max_len,omitempty"`
	Pattern  string   `json:"pattern,omitempty"`
	Min      *float64 `json:"min,omitempty"`
	Max      *float64 `json:"max,omitempty"`
	MinItems int      `json:"min_items,omitempty"`
	MaxItems int      `json:"max_items,omitempty"`
}

// VarOptionsSource 实时候选项：取值从这个云账号所在的云上实时查，替代静态的 Options。Param 是查询依赖的变量名
// （子网依赖取值为专有网络标识的变量、规格与镜像可依赖取值为可用区的变量），空 = 不依赖。
type VarOptionsSource struct {
	Query string `json:"query"`
	Param string `json:"param,omitempty"`
}

// 限额（字符数、条数）。
const (
	MaxVarGroupLen   = 64
	MaxVarPatternLen = 512
	MaxVarStringLen  = 4096
	MaxVarCollection = 1000
	MaxConditionVals = 50
)

var varNameRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_-]*$`)

// ValidVariableName 报告变量名是否合法（HCL 标识符，另允许连字符，与 core 登记模板时的校验一致）。
func ValidVariableName(name string) bool { return len(name) <= 64 && varNameRe.MatchString(name) }

// ValidateVariables 校验一组变量定义：名字合法且不重复，每个定义自身合法（见 Variable.Validate），联动引用的变量
// 存在、类型相符、不成环。index 是名字到定义的索引（调用方一般已有）；传 nil 时在这里重建。
func ValidateVariables(vars []Variable) error {
	byName := make(map[string]*Variable, len(vars))
	for i := range vars {
		v := &vars[i]
		if !ValidVariableName(v.Name) {
			return fmt.Errorf("provisioncontract: variable %q: the name must be a valid identifier", v.Name)
		}
		if _, dup := byName[v.Name]; dup {
			return fmt.Errorf("provisioncontract: variable %q is declared twice", v.Name)
		}
		byName[v.Name] = v
	}
	for i := range vars {
		if err := vars[i].validateIn(byName); err != nil {
			return err
		}
	}
	return checkConditionCycles(vars, byName)
}

// validateIn 在同组定义的上下文里校验一个变量。
func (v *Variable) validateIn(byName map[string]*Variable) error {
	if !ValidVarType(v.Type) {
		return fmt.Errorf("provisioncontract: variable %q: unknown type %q", v.Name, v.Type)
	}
	if len([]rune(v.Group)) > MaxVarGroupLen || strings.ContainsAny(v.Group, "\x00\r\n") {
		return fmt.Errorf("provisioncontract: variable %q: the group name is too long or contains control characters", v.Name)
	}
	if v.OptionsSource != nil {
		if len(v.Options) > 0 {
			return fmt.Errorf("provisioncontract: variable %q: options and options_source are exclusive", v.Name)
		}
		if v.Type != VarString && v.Type != VarList {
			return fmt.Errorf("provisioncontract: variable %q: live options need the string or list type", v.Name)
		}
		allowed, ok := optionQueries[v.OptionsSource.Query]
		switch {
		case !ok:
			return fmt.Errorf("provisioncontract: variable %q: unknown options query %q", v.Name, v.OptionsSource.Query)
		case v.OptionsSource.Param == "":
		case allowed == "":
			return fmt.Errorf("provisioncontract: variable %q: query %q takes no parameter", v.Name, v.OptionsSource.Query)
		case v.OptionsSource.Param == v.Name:
			return fmt.Errorf("provisioncontract: variable %q: options cannot depend on the variable itself", v.Name)
		}
	}
	if v.ShowIf != nil {
		c := v.ShowIf
		dep := byName[c.Variable]
		switch {
		case dep == nil || c.Variable == v.Name:
			return fmt.Errorf("provisioncontract: variable %q: show_if must name another declared variable", v.Name)
		case dep.Type != VarString && dep.Type != VarNumber && dep.Type != VarBool:
			return fmt.Errorf("provisioncontract: variable %q: show_if must reference a string, number or bool variable", v.Name)
		case len(c.Values) == 0 || len(c.Values) > MaxConditionVals:
			return fmt.Errorf("provisioncontract: variable %q: show_if needs between 1 and %d values", v.Name, MaxConditionVals)
		}
		for _, raw := range c.Values {
			var probe any
			if json.Unmarshal(raw, &probe) != nil {
				return fmt.Errorf("provisioncontract: variable %q: show_if value %s is not valid JSON", v.Name, string(raw))
			}
			if !valueHasType(probe, dep.Type) {
				return fmt.Errorf("provisioncontract: variable %q: show_if value %s does not have the type of %s", v.Name, string(raw), dep.Name)
			}
		}
	}
	return v.validateRule()
}

// valueHasType 报告一个已解码的 JSON 值是否属于某变量类型。
func valueHasType(probe any, typ string) bool {
	switch typ {
	case VarString:
		_, ok := probe.(string)
		return ok
	case VarNumber:
		_, ok := probe.(float64)
		return ok
	case VarBool:
		_, ok := probe.(bool)
		return ok
	case VarList:
		_, ok := probe.([]any)
		return ok
	case VarMap:
		_, ok := probe.(map[string]any)
		return ok
	}
	return false
}

// validateRule 校验取值校验规则：只用了所属类型的字段，取值自洽，正则写得出来。
func (v *Variable) validateRule() error {
	r := v.Rule
	if r == nil {
		return nil
	}
	bad := func(what string) error {
		return fmt.Errorf("provisioncontract: variable %q: rule: %s", v.Name, what)
	}
	empty := VarRule{}
	switch v.Type {
	case VarString:
		if *r == empty || r.Min != nil || r.Max != nil || r.MinItems != 0 || r.MaxItems != 0 {
			return bad("only length limits and pattern apply to strings")
		}
		if r.MinLen < 0 || (r.MaxLen != 0 && r.MaxLen < r.MinLen) || r.MaxLen > MaxVarStringLen {
			return bad("the length limits are out of range")
		}
		if len(r.Pattern) > MaxVarPatternLen {
			return bad("the pattern is too long")
		}
		if r.Pattern != "" {
			if _, err := regexp.Compile(r.Pattern); err != nil {
				return bad("the pattern is not a valid regular expression")
			}
		}
	case VarNumber:
		if r.MinLen != 0 || r.MaxLen != 0 || r.Pattern != "" || r.MinItems != 0 || r.MaxItems != 0 {
			return bad("only min and max apply to numbers")
		}
		if r.Min != nil && r.Max != nil && *r.Max < *r.Min {
			return bad("max is less than min")
		}
	case VarBool:
		if *r != empty {
			return bad("bool variables take no rule")
		}
	case VarList, VarMap:
		if r.MinLen != 0 || r.MaxLen != 0 || r.Pattern != "" || r.Min != nil || r.Max != nil {
			return bad("only item limits apply to lists and maps")
		}
		if r.MinItems < 0 || (r.MaxItems != 0 && r.MaxItems < r.MinItems) || r.MaxItems > MaxVarCollection {
			return bad("the item limits are out of range")
		}
	}
	return nil
}

// checkConditionCycles 报告显隐联动是否成环（A 看 B、B 看 A，或更长的环）：成环时两个变量可能互相把对方藏起来。
func checkConditionCycles(vars []Variable, byName map[string]*Variable) error {
	const (
		white = 0
		grey  = 1
		black = 2
	)
	color := make(map[string]int8, len(vars))
	var visit func(name string) error
	visit = func(name string) error {
		switch color[name] {
		case grey:
			return fmt.Errorf("provisioncontract: variable %q: show_if conditions form a cycle", name)
		case black:
			return nil
		}
		color[name] = grey
		if v := byName[name]; v != nil && v.ShowIf != nil {
			if err := visit(v.ShowIf.Variable); err != nil {
				return err
			}
		}
		color[name] = black
		return nil
	}
	for i := range vars {
		if err := visit(vars[i].Name); err != nil {
			return err
		}
	}
	return nil
}

// VisibleVariables 报告在给定取值下各变量是否显示：没有联动条件的恒显示；有的要看被引用的变量此刻是否显示、
// 且它的取值在条件里。被引用的变量没有取值时按不满足处理。values 是变量名到 JSON 字面量。
func VisibleVariables(vars []Variable, values map[string]json.RawMessage) map[string]bool {
	byName := make(map[string]*Variable, len(vars))
	for i := range vars {
		byName[vars[i].Name] = &vars[i]
	}
	shown, resolved := make(map[string]bool, len(vars)), make(map[string]bool, len(vars))
	var visible func(name string, path map[string]bool) bool
	visible = func(name string, path map[string]bool) bool {
		if resolved[name] {
			return shown[name]
		}
		v := byName[name]
		if v == nil || path[name] {
			return false // 没有这个变量，或联动成了环（校验已拦）
		}
		path[name] = true
		ok := v.ShowIf == nil ||
			(visible(v.ShowIf.Variable, path) && conditionHolds(v.ShowIf, values[v.ShowIf.Variable]))
		delete(path, name)
		shown[name], resolved[name] = ok, true
		return ok
	}
	for i := range vars {
		visible(vars[i].Name, map[string]bool{})
	}
	return shown
}

// conditionHolds 报告被引用变量的取值是否在条件里。
func conditionHolds(c *VarCondition, raw json.RawMessage) bool {
	if c == nil || len(raw) == 0 {
		return false
	}
	want, err := canonicalJSON(raw)
	if err != nil {
		return false
	}
	for _, v := range c.Values {
		cv, err := canonicalJSON(v)
		if err == nil && string(cv) == string(want) {
			return true
		}
	}
	return false
}

// CheckVarRule 按规则校验一个取值（类型已由调用方的类型校验把过关）。不合规则返回错误。
func CheckVarRule(v *Variable, raw json.RawMessage) error {
	r := v.Rule
	if r == nil {
		return nil
	}
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	var val any
	if err := dec.Decode(&val); err != nil {
		return nil
	}
	bad := func(what string) error {
		return fmt.Errorf("variable %q: %s", v.Name, what)
	}
	switch t := val.(type) {
	case string:
		switch n := len([]rune(t)); {
		case n < r.MinLen && r.MaxLen > 0, r.MaxLen > 0 && n > r.MaxLen:
			return bad(fmt.Sprintf("must be between %d and %d characters", r.MinLen, r.MaxLen))
		case n < r.MinLen:
			return bad(fmt.Sprintf("must be at least %d characters", r.MinLen))
		}
		if r.Pattern != "" {
			// 整串匹配（与接口说明一致）：规则里写不写 ^ $ 结果相同，不让「包含一段合法子串」的取值通过。
			// 编译不过的规则在登记模板时已被拒绝；这里再遇到按不匹配处理，不放行。
			re, err := regexp.Compile(`^(?:` + r.Pattern + `)$`)
			if err != nil || !re.MatchString(t) {
				return bad("does not match the required format")
			}
		}
	case json.Number:
		f, err := t.Float64()
		if err != nil {
			// 超出 float64 能表示的范围（如 1e999）：有上下限时一定越界，不放行。
			if r.Min != nil || r.Max != nil {
				return bad("is outside the allowed range")
			}
			return nil
		}
		if (r.Min != nil && f < *r.Min) || (r.Max != nil && f > *r.Max) {
			return bad("is outside the allowed range")
		}
	case []any:
		if len(t) < r.MinItems || (r.MaxItems > 0 && len(t) > r.MaxItems) {
			return bad(fmt.Sprintf("must have between %d and %d items", r.MinItems, r.MaxItems))
		}
	case map[string]any:
		if len(t) < r.MinItems || (r.MaxItems > 0 && len(t) > r.MaxItems) {
			return bad(fmt.Sprintf("must have between %d and %d items", r.MinItems, r.MaxItems))
		}
	}
	return nil
}

// 服务目录里模板的分类（provision_template.category）。空串 = 未分类。
const (
	CategoryCompute  = "compute"  // 计算
	CategoryDatabase = "database" // 数据库
	CategoryNetwork  = "network"  // 网络
	CategoryStorage  = "storage"  // 存储
	CategoryCache    = "cache"    // 缓存
	CategoryOther    = "other"    // 其它
)

// TemplateCategories 全部分类（展示顺序）。
var TemplateCategories = []string{CategoryCompute, CategoryDatabase, CategoryNetwork, CategoryStorage, CategoryCache, CategoryOther}

// ValidCategory 报告分类是否受支持（空串也算：未分类）。
func ValidCategory(c string) bool {
	return c == "" || slices.Contains(TemplateCategories, c)
}
