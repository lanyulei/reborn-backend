package provisioncontract

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
)

// ---------------------------------------------------------------------------
// 费用预估（三期）：模板版本自带的估价规则
//
// 平台不去调各云的定价接口：价格由模板的维护者按资源写在模板版本里，随版本一起留痕。一份计划（或执行后的
// 结果）的中性变更集里有每个资源变化前后的属性，按「资源地址前缀 + 某个属性的取值」查月费用，即可得出这次变更
// 每月增加 / 减少多少。估不出来的资源如实列为「未估价」，不凑数。
// ---------------------------------------------------------------------------

// 估价限额。
const (
	// MaxPriceItems 一个模板版本至多多少条估价规则。
	MaxPriceItems = 200
	// MaxPriceEntries 一条规则至多多少个取值 → 价格。
	MaxPriceEntries = 500
	// MaxMoneyWhole 金额整数部分的上限（足够容纳任何一个月费用）。
	MaxMoneyWhole = 1 << 40
)

// Pricing 模板版本的估价规则（provision_template_version.pricing）。零值 = 不估价。
type Pricing struct {
	// Currency 币种（ISO 4217，如 CNY）；三条字母。
	Currency string      `json:"currency"`
	Items    []PriceItem `json:"items"`
}

// PriceItem 一条估价规则：匹配的资源按哪个属性的取值查月费用。
type PriceItem struct {
	// Resource 资源地址前缀（去掉下标）：`alicloud_instance.` 匹配这个类型的全部资源，`alicloud_instance.web` 只匹配它。
	Resource string `json:"resource"`
	// Attribute 按这个顶层属性的取值查 Prices；空 = 不分取值，一律按 Monthly。
	Attribute string `json:"attribute,omitempty"`
	// Prices 属性取值（按 JSON 字面量的规范形式，字符串不带引号）→ 月费用，如 {"ecs.g7.large": "320.50"}。
	Prices map[string]string `json:"prices,omitempty"`
	// Monthly 不分取值时的月费用（十进制字符串，至多两位小数）。
	Monthly string `json:"monthly,omitempty"`
	// Label 说明（页面上显示「云主机 按规格」）。
	Label string `json:"label,omitempty"`
}

// ParseMoney 把十进制字符串的金额解析成「分」（整数，避免浮点误差）；至多两位小数，非负，整数部分不超上限。
func ParseMoney(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, fmt.Errorf("provisioncontract: empty amount")
	}
	whole, frac, hasFrac := strings.Cut(s, ".")
	if whole == "" && hasFrac {
		return 0, fmt.Errorf("provisioncontract: amount %q is malformed", s)
	}
	if whole == "" {
		whole = "0"
	}
	if len(frac) > 2 {
		return 0, fmt.Errorf("provisioncontract: amount %q has more than two decimal places", s)
	}
	if strings.ContainsFunc(whole+frac, func(r rune) bool { return r < '0' || r > '9' }) {
		return 0, fmt.Errorf("provisioncontract: amount %q is not a non-negative decimal", s)
	}
	w, err := strconv.ParseInt(whole, 10, 64)
	if err != nil || w > MaxMoneyWhole {
		return 0, fmt.Errorf("provisioncontract: amount %q is out of range", s)
	}
	for len(frac) < 2 {
		frac += "0"
	}
	var f int64
	if frac != "" {
		if f, err = strconv.ParseInt(frac, 10, 64); err != nil {
			return 0, fmt.Errorf("provisioncontract: amount %q is malformed", s)
		}
	}
	return w*100 + f, nil
}

// FormatMoney 把「分」格式化成十进制字符串（两位小数）。
func FormatMoney(cents int64) string {
	sign := ""
	if cents < 0 {
		sign, cents = "-", -cents
	}
	return fmt.Sprintf("%s%d.%02d", sign, cents/100, cents%100)
}

// ErrPricing 估价规则不合法；以 %w 包装具体原因。
var ErrPricing = fmt.Errorf("provisioncontract: invalid pricing rules")

// Validate 校验估价规则：币种是三个大写字母；规则条数、地址前缀、金额、条目数都在限内；同一前缀 + 属性不重复。
func (p *Pricing) Validate() error {
	bad := func(format string, args ...any) error {
		return fmt.Errorf("%w: %s", ErrPricing, fmt.Sprintf(format, args...))
	}
	if p == nil {
		return nil
	}
	if len(p.Currency) != 3 || strings.ToUpper(p.Currency) != p.Currency || !isAlpha(p.Currency) {
		return bad("currency must be a three-letter upper-case code such as CNY")
	}
	if len(p.Items) > MaxPriceItems {
		return bad("at most %d price items", MaxPriceItems)
	}
	seen := make(map[string]struct{}, len(p.Items))
	for i := range p.Items {
		it := &p.Items[i]
		prefix := strings.TrimSuffix(strings.TrimSpace(it.Resource), ".")
		key := prefix + "\x00" + it.Attribute
		switch {
		case prefix == "" || !ValidResourceAddress(prefix):
			return bad("price item %d: resource must be an address prefix such as alicloud_instance. or alicloud_instance.web", i)
		case it.Attribute != "" && len(it.Attribute) > 128:
			return bad("price item %d: attribute name is too long", i)
		case it.Attribute == "" && len(it.Prices) > 0:
			return bad("price item %d: prices need an attribute", i)
		case it.Attribute != "" && it.Monthly != "":
			return bad("price item %d: monthly and prices are exclusive", i)
		case it.Attribute != "" && len(it.Prices) == 0:
			return bad("price item %d: monthly and prices are exclusive", i)
		case len(it.Prices) > MaxPriceEntries:
			return bad("price item %d: at most %d prices", i, MaxPriceEntries)
		}
		if _, dup := seen[key]; dup {
			return bad("price item %d: resource %q with attribute %q appears twice", i, it.Resource, it.Attribute)
		}
		seen[key] = struct{}{}
		if it.Monthly != "" {
			if _, err := ParseMoney(it.Monthly); err != nil {
				return bad("price item %d: %v", i, err)
			}
		}
		for _, v := range it.Prices {
			if _, err := ParseMoney(v); err != nil {
				return bad("price item %d: %v", i, err)
			}
		}
	}
	return nil
}

func isAlpha(s string) bool {
	for _, r := range s {
		if r < 'A' || r > 'Z' {
			return false
		}
	}
	return s != ""
}

// item 匹配到的规则，以及解析好的金额。
type pricedItem struct {
	prefix, attribute string
	label             string
	monthly           int64
	prices            map[string]int64
}

// compile 校验并整理规则；p 为 nil 或没有规则时返回空。
func (p *Pricing) compile() ([]pricedItem, string, error) {
	if p == nil {
		return nil, "", nil
	}
	if err := p.Validate(); err != nil {
		return nil, "", err
	}
	items := make([]pricedItem, 0, len(p.Items))
	for _, it := range p.Items {
		pi := pricedItem{
			prefix: strings.TrimSuffix(strings.TrimSpace(it.Resource), "."), attribute: it.Attribute, label: it.Label,
			prices: make(map[string]int64, len(it.Prices)),
		}
		if it.Attribute == "" {
			pi.monthly, _ = ParseMoney(it.Monthly)
		} else {
			for k, v := range it.Prices {
				pi.prices[strings.TrimSpace(k)], _ = ParseMoney(v)
			}
		}
		items = append(items, pi)
	}
	// 前缀长的在前：alicloud_instance.web 先于 alicloud_instance.。
	slices.SortFunc(items, func(a, b pricedItem) int { return len(b.prefix) - len(a.prefix) })
	return items, p.Currency, nil
}

// CostEstimate 一份变更集的估价结果。金额都是「分」。
type CostEstimate struct {
	// Currency 币种；没有规则时为空。
	Currency string `json:"currency,omitempty"`
	// Before / After 变更前后、计划涉及的那部分资源的月费用；Delta = After − Before。
	Before, After, Delta int64
	// Unpriced 会改动云上资源、但没有匹配规则的资源地址（按地址升序，去下标）。
	Unpriced []string
	// Lines 逐类资源的月费用（变更后）：页面上列出来。
	Lines []CostLine
}

// CostLine 一类资源的月费用。
type CostLine struct {
	Resource string `json:"resource"`
	// Label 规则的说明；空 = 用资源类型。
	Label string `json:"label,omitempty"`
	// Count 这类资源的实例数；Monthly 这类资源的月费用合计（变更后）。
	Count   int32 `json:"count"`
	Monthly int64 `json:"monthly"`
}

// HasPrices 报告是否有可用的估价规则。
func (p *Pricing) HasPrices() bool { return p != nil && len(p.Items) > 0 }

// Estimate 对一份变更集估价：只看会改动云上资源的动作（导入、移出、改地址不改费用）。新建的按变化后的属性，
// 销毁的按变化前的属性，修改 / 替换按前后之差。p 为 nil 或没有规则时返回空的估计。
func (p *Pricing) Estimate(cs *ChangeSet) (CostEstimate, error) {
	items, currency, err := p.compile()
	if err != nil || len(items) == 0 || cs == nil {
		return CostEstimate{}, err
	}
	est := CostEstimate{Currency: currency}
	lines := map[string]*CostLine{}
	for i := range cs.Resources {
		r := &cs.Resources[i]
		if !ActionWritesCloud(r.Action) {
			continue
		}
		base, _, _ := strings.Cut(r.Address, "[")
		item := matchItem(items, base)
		if item == nil {
			est.Unpriced = append(est.Unpriced, base)
			continue
		}
		// 属性还没定时（执行后才知道的值）估不出来，按未估价计。
		after, okAfter := item.cost(r.After)
		before, okBefore := item.cost(r.Before)
		// 变化前（要销毁 / 要修改的）与变化后（要新建 / 要修改的）的属性里只要该估的那一侧读不出来，就估不出来。
		needBefore := r.Action == ActionDelete || r.Action == ActionUpdate || r.Action == ActionReplace
		needAfter := r.Action == ActionCreate || r.Action == ActionUpdate || r.Action == ActionReplace
		if (needBefore && !okBefore) || (needAfter && !okAfter) {
			est.Unpriced = append(est.Unpriced, base)
			continue
		}
		switch r.Action {
		case ActionCreate:
			est.After += after
		case ActionDelete:
			est.Before += before
		case ActionUpdate, ActionReplace:
			est.Before += before
			est.After += after
		}
		if r.Action != ActionDelete {
			line := lines[base]
			if line == nil {
				line = &CostLine{Resource: base, Label: item.label}
				lines[base] = line
			}
			line.Count++
			line.Monthly += after
		}
	}
	est.Delta = est.After - est.Before
	slices.Sort(est.Unpriced)
	est.Unpriced = slices.Compact(est.Unpriced)
	for _, base := range slices.Sorted(maps.Keys(lines)) {
		est.Lines = append(est.Lines, *lines[base])
	}
	return est, nil
}

// matchItem 找前缀最长的那条规则（items 已按前缀长度降序）。
func matchItem(items []pricedItem, address string) *pricedItem {
	for i := range items {
		if address == items[i].prefix || strings.HasPrefix(address, items[i].prefix+".") {
			return &items[i]
		}
	}
	return nil
}

// cost 取一个资源在一份属性下的月费用；估不出来返回 ok = false。
func (it *pricedItem) cost(attrs json.RawMessage) (cents int64, ok bool) {
	if it.attribute == "" {
		return it.monthly, true
	}
	var m map[string]json.RawMessage
	if json.Unmarshal(attrs, &m) != nil {
		return 0, false
	}
	raw, has := m[it.attribute]
	if !has || len(raw) == 0 || string(raw) == "null" {
		return 0, false
	}
	key := string(raw)
	if s, err := strconv.Unquote(key); err == nil {
		key = s
	}
	cents, has = it.prices[key]
	return cents, has
}
