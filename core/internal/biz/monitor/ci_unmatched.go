package biz

import (
	"context"
	"slices"
	"strings"
	"time"

	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
	"github.com/lanyulei/reborn/backend/kit/monitorpipeline"
)

// 登记完整性核对：告警带着能用来关联资源的标签取值（实例地址或名称），却在 CMDB 里找不到对应资源，
// 说明这台机器在监控里却没有登记。core 从告警事件里反推，不改引擎热路径、不加表：窗口期内 ci_id 为空、
// 规则没有关闭关联的告警，按规则的关联配置取标签值，按流水线同样的办法归一（kit/monitorpipeline.CIKey），
// 在资源索引里再找一遍，仍找不到的按取值聚合。资源登记之后下一次查询自然消失，不需要人工「处理」。

const (
	// unmatchedRuleNames 每个取值最多列出的规则名个数。
	unmatchedRuleNames = 5
)

// UnmatchedAlert 一条没有关联到资源的告警（核对需要的字段）。
type UnmatchedAlert struct {
	RuleName  string
	Labels    map[string]string
	CIMatch   mc.CIMatch
	FirstTime time.Time
	LastTime  time.Time
}

// UnmatchedTarget 在监控里出现、CMDB 里没有登记的对象（按归一后的取值聚合）。
type UnmatchedTarget struct {
	// Label 取值来自哪个标签（instance / ident / 规则自定义的标签）。
	Label string
	// Value 归一后的取值（去首尾空白、小写、去端口）。
	Value string
	// By / Attr 流水线按什么找资源：name = 资源名称；attr = 属性 Attr（缺省 ip）。
	By   string
	Attr string
	// Alerts 窗口期内涉及的告警数。
	Alerts int64
	// RuleNames 涉及的规则名（去重，至多 unmatchedRuleNames 个）。
	RuleNames []string
	// FirstTime / LastTime 最早与最近一次告警时间。
	FirstTime time.Time
	LastTime  time.Time
}

// CIUnmatchedRepo 登记完整性核对的仓储。
type CIUnmatchedRepo interface {
	// UnmatchedAlerts 窗口期内没有关联到资源、规则没有关闭关联的告警，按最近告警时间倒序，至多 limit 条。
	UnmatchedAlerts(ctx context.Context, since time.Time, limit int) ([]*UnmatchedAlert, error)
	// IndexedKeys 资源索引里（未退役的资源）存在的键：by = name 时比对资源名称，否则比对属性 attr 的取值；
	// keys 与返回的键都是归一后的（CIKey）。
	IndexedKeys(ctx context.Context, by, attr string, keys []string) (map[string]struct{}, error)
}

// CIUnmatchedUsecase 登记完整性核对。
type CIUnmatchedUsecase struct {
	repo CIUnmatchedRepo
}

// NewCIUnmatchedUsecase new a CIUnmatchedUsecase.
func NewCIUnmatchedUsecase(repo CIUnmatchedRepo) *CIUnmatchedUsecase {
	return &CIUnmatchedUsecase{repo: repo}
}

// List 窗口期（since 之后）内在监控里出现、CMDB 里没有登记的对象：最多扫 scan 条告警，返回至多 limit 个，
// 告警多的在前。
func (uc *CIUnmatchedUsecase) List(ctx context.Context, since time.Time, scan, limit int) ([]*UnmatchedTarget, error) {
	alerts, err := uc.repo.UnmatchedAlerts(ctx, since, scan)
	if err != nil {
		return nil, err
	}
	targets := aggregateUnmatched(alerts)
	if len(targets) == 0 {
		return nil, nil
	}
	// 按（by, attr）分组去索引里再找一遍：告警触发之后登记的资源不再算未登记。
	type group struct{ by, attr string }
	keys := map[group][]string{}
	for _, t := range targets {
		g := group{t.By, t.Attr}
		keys[g] = append(keys[g], t.Value)
	}
	indexed := map[group]map[string]struct{}{}
	for g, ks := range keys {
		found, err := uc.repo.IndexedKeys(ctx, g.by, g.attr, ks)
		if err != nil {
			return nil, err
		}
		indexed[g] = found
	}
	out := make([]*UnmatchedTarget, 0, len(targets))
	for _, t := range targets {
		if _, ok := indexed[group{t.By, t.Attr}][t.Value]; ok {
			continue
		}
		out = append(out, t)
	}
	slices.SortFunc(out, func(a, b *UnmatchedTarget) int {
		if a.Alerts != b.Alerts {
			return int(min(max(b.Alerts-a.Alerts, -1), 1))
		}
		return strings.Compare(a.Value, b.Value)
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// aggregateUnmatched 从告警里取出候选取值并按（by, attr, value）聚合。候选的取法与流水线一致：规则指定了
// 标签就只看那个标签；否则按全局缺省依次看 ident（→ 名称）与 instance（→ ip 属性），两者都有时取 instance，
// 地址才是登记时要填的。
func aggregateUnmatched(alerts []*UnmatchedAlert) []*UnmatchedTarget {
	type key struct{ by, attr, value string }
	byKey := map[key]*UnmatchedTarget{}
	var order []key
	for _, a := range alerts {
		label, by, attr, value := unmatchedCandidate(a.CIMatch, a.Labels)
		if value == "" {
			continue
		}
		k := key{by, attr, value}
		t := byKey[k]
		if t == nil {
			t = &UnmatchedTarget{Label: label, Value: value, By: by, Attr: attr, FirstTime: a.FirstTime, LastTime: a.LastTime}
			byKey[k] = t
			order = append(order, k)
		}
		t.Alerts++
		if a.FirstTime.Before(t.FirstTime) {
			t.FirstTime = a.FirstTime
		}
		if a.LastTime.After(t.LastTime) {
			t.LastTime = a.LastTime
		}
		if a.RuleName != "" && len(t.RuleNames) < unmatchedRuleNames && !slices.Contains(t.RuleNames, a.RuleName) {
			t.RuleNames = append(t.RuleNames, a.RuleName)
		}
	}
	out := make([]*UnmatchedTarget, 0, len(order))
	for _, k := range order {
		out = append(out, byKey[k])
	}
	return out
}

// unmatchedCandidate 一条告警用来核对的（标签, by, attr, 归一取值）；没有可用取值时 value 为空。
func unmatchedCandidate(m mc.CIMatch, labels map[string]string) (label, by, attr, value string) {
	if m.Disabled {
		return "", "", "", ""
	}
	pick := func(c mc.CIMatch) (string, string, string, string) {
		v := monitorpipeline.CIKey(labels[c.Label])
		if v == "" {
			return "", "", "", ""
		}
		by, attr := c.By, c.Attr
		if by != mc.CIMatchByName {
			by = mc.CIMatchByAttr
			if attr == "" {
				attr = mc.DefaultCIMatchAttr
			}
		} else {
			attr = ""
		}
		return c.Label, by, attr, v
	}
	if m.Label != "" {
		return pick(m)
	}
	defaults := mc.DefaultCIMatches()
	// 优先地址（instance → ip），其次名称（ident）。
	for i := len(defaults) - 1; i >= 0; i-- {
		if l, b, a, v := pick(defaults[i]); v != "" {
			return l, b, a, v
		}
	}
	return "", "", "", ""
}
