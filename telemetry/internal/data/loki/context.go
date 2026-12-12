package loki

import (
	"context"
	"maps"
	"slices"
	"strconv"
	"time"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
)

// contextWindow 上下文查询在锚点前后各看多远。Loki 的查询必须给时间范围；同一条流里前后 100 行
// 通常就在几分钟之内，两小时足够，也不至于在稀疏的流上扫太多。
const contextWindow = 2 * time.Hour

// contextTieSlack 上下文向后查询多取的行数：用来在与锚点同一纳秒的行里找到锚点本身（并列的行多于它时找不到，
// 顺序照 Loki 给的）。
const contextTieSlack = 100

// Context 一行日志的上下文：定位键里是该行所在流的完整流标签，以锚点时间为界向前、向后各查一次同一条流。
//
// 定位键来自客户端、不可信：先用它带的标签算出标准字段，找到一个允许这条流的范围计划（找不到 = 这条流不在
// 范围内，返回空），再把该计划的匹配器照常注入选择器——即便键是伪造的，查到的也只能是范围内的流。
//
// 选择器是「这些标签都相等」，标签更多的流（键的超集）也会被选中；同一采集器产生的流标签集通常一致，
// 不另做过滤。
func (a *Adapter) Context(ctx context.Context, req *biz.Request, q *tc.LogContextQuery) (*tc.SearchLogsResult, error) {
	res := &tc.SearchLogsResult{Rows: []tc.LogRow{}}
	spec := &req.Target.Spec
	labels, err := decodeContextKey(q.ContextKey)
	if err != nil {
		return nil, err
	}
	ts, err := strconv.ParseInt(q.TsNs, 10, 64)
	if err != nil || ts <= 0 {
		return nil, tc.Errorf(tc.ReasonQueryInvalid, "ts_ns must be a positive nanosecond timestamp")
	}
	plans, err := scopePlans(spec, req.Scope)
	if err != nil {
		return nil, err
	}
	std := map[string]string{}
	for _, k := range tc.ScopeFields() {
		if v := labels[spec.Mapping.Field(k)]; v != "" {
			std[k] = v
		}
	}
	i := slices.IndexFunc(plans, func(p plan) bool { return p.allows(std) })
	if i < 0 {
		return res, nil
	}
	ms := make([]matcher, 0, len(labels)+len(plans[i].matchers))
	for _, k := range slices.Sorted(maps.Keys(labels)) {
		ms = append(ms, matcher{k, "=", labels[k]})
	}
	ms = append(ms, plans[i].matchers...)
	if !hasPositive(ms) {
		return nil, tc.Errorf(tc.ReasonQueryInvalid, "context_key is malformed")
	}
	expr := "{" + joinMatchers(ms) + "}"
	if p := parserOf(spec); p != tc.LokiParserNone {
		expr += " | " + p
	}
	window := int64(min(contextWindow, time.Duration(req.Limits.MaxRangeHours)*time.Hour))
	rm := &rowMaker{spec: spec, restricted: !req.Scope.Unrestricted, labels: func() map[string]bool {
		// 只有老版本 Loki（不分类返回）才用得到；取不到就把返回的标签全部当作流标签。
		known, _ := a.labelNames(ctx, req.Target, (ts-window)/nsPerMs, (ts+window)/nsPerMs)
		return known
	}}
	// 向前：(锚点-窗口, 锚点) 倒序取 before 行；向后：[锚点, 锚点+窗口) 正序取锚点本身与其后的 after 行。
	// 与锚点同一纳秒的其它行算在「之后」。同一纳秒的行 Loki 按它自己的次序给，锚点不一定在最前面的 after+1 行里：
	// 向后多取 contextTieSlack 行，把锚点找出来排到最前面之后再截到 after+1 行。
	forwardLimit := int(q.After) + 1 + contextTieSlack
	sides := []bool{false, true}
	pages, err := fanOut(ctx, sides, func(ctx context.Context, forward bool) (page, error) {
		if forward {
			return a.queryRows(ctx, req.Target, rm, expr, ts, ts+window, forwardLimit, true)
		}
		if q.Before == 0 {
			return page{}, nil
		}
		return a.queryRows(ctx, req.Target, rm, expr, ts-window, ts, int(q.Before), false)
	})
	if err != nil {
		return nil, err
	}
	before, _ := mergeRows(pages[:1], false, nil, int(q.Before))
	after, _ := mergeRows(pages[1:], true, nil, forwardLimit)
	// 锚点排在同一纳秒的行的最前面（按行标识认；原生查询改写过行内容时认不出来，顺序照旧）。
	if j := slices.IndexFunc(after, func(r row) bool { return r.id == q.ID && r.ts == ts }); j > 0 {
		anchor := after[j]
		copy(after[1:j+1], after[:j])
		after[0] = anchor
	}
	after = after[:min(len(after), int(q.After)+1)]
	slices.Reverse(before)
	for _, r := range append(before, after...) {
		res.Rows = append(res.Rows, r.log)
	}
	return res, nil
}
