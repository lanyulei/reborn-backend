package loki

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
)

// Fields 字段列表：流标签（类型 label），加上 Loki 3.x 的字段探测接口给出的解析字段 / 结构化元数据。
// 探测接口不存在（老版本）或失败时静默只返回标签。范围受限时两个接口都带上范围选择器。
func (a *Adapter) Fields(ctx context.Context, req *biz.Request, q *tc.LogFieldsQuery) (*tc.FieldsResult, error) {
	res := &tc.FieldsResult{Fields: []tc.FieldInfo{}}
	plans, err := scopePlans(&req.Target.Spec, req.Scope)
	if err != nil || len(plans) == 0 {
		return res, err
	}
	all, err := a.labelNames(ctx, req.Target, q.FromMs, q.ToMs)
	if err != nil {
		return nil, err
	}
	src := &source{built: &built{}, fallback: fallbackLabel(req.Target.Spec.Mapping, all)}
	type found struct {
		labels   []string
		detected []detectedField
	}
	results, err := fanOut(ctx, plans, func(ctx context.Context, p plan) (found, error) {
		var f found
		if len(p.matchers) == 0 {
			f.labels = slices.Collect(maps.Keys(all))
		} else {
			// 局部变量：fanOut 并发跑多个计划，不能写外层函数的 err。
			labels, err := a.fetchLabels(ctx, req.Target, q.FromMs, q.ToMs, src.selector(p, true))
			if err != nil {
				return f, err
			}
			f.labels = labels
		}
		params := rangeParams(q.FromMs*nsPerMs, q.ToMs*nsPerMs)
		params.Set("query", src.selector(p, true))
		// 这个接口的响应没有 {status, data} 包装。老版本没有它，或探测失败：只返回标签。
		raw, err := a.do(ctx, req.Target, http.MethodGet, pathDetectedFields, params)
		if err != nil {
			if ctx.Err() != nil {
				return f, err
			}
			return f, nil
		}
		var d struct {
			Fields []detectedField `json:"fields"`
		}
		if json.Unmarshal(raw, &d) == nil {
			f.detected = d.Fields
		}
		return f, nil
	})
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	add := func(name, typ string) {
		if name == "" || seen[name] || slices.Contains(errorLabels, name) {
			return
		}
		seen[name] = true
		res.Fields = append(res.Fields, tc.FieldInfo{Name: name, Type: typ, Std: req.Target.Spec.Mapping.Std(name)})
	}
	// 标签在前、探测到的字段在后，各自按名排序。
	var labels []string
	for _, r := range results {
		labels = append(labels, r.labels...)
	}
	slices.Sort(labels)
	for _, l := range labels {
		add(l, "label")
	}
	var detected []detectedField
	for _, r := range results {
		detected = append(detected, r.detected...)
	}
	slices.SortFunc(detected, func(x, y detectedField) int { return strings.Compare(x.Label, y.Label) })
	for _, d := range detected {
		add(d.Label, d.Type)
	}
	return res, nil
}

// detectedField 字段探测接口（/loki/api/v1/detected_fields，Loki 3.x）的一项。
type detectedField struct {
	Label string `json:"label"`
	Type  string `json:"type"`
}

// FieldValues 字段取值。只支持流标签。先用 topk 即时查询按行数统计（带数量、按次数降序）；Loki 不接受这条指标查询时
// 退到标签取值接口（带当前流选择器与时间范围，走索引、不扫日志）——它只给取值不给次数，Count 一律为 0（未知）、
// 顺序是字典序。两条路都只认流选择器：管道里的条件（关键字、非标签字段的过滤）不参与。
func (a *Adapter) FieldValues(ctx context.Context, req *biz.Request, q *tc.LogFieldValuesQuery) (*tc.FieldValuesResult, error) {
	res := &tc.FieldValuesResult{Values: []tc.FieldValue{}}
	spec := &req.Target.Spec
	plans, err := scopePlans(spec, req.Scope)
	if err != nil {
		return nil, err
	}
	labels, err := a.labelNames(ctx, req.Target, q.FromMs, q.ToMs)
	if err != nil {
		return nil, err
	}
	src, err := newSource(spec, labels, &q.LogQuery)
	if err != nil {
		return nil, err
	}
	label, std, ok := tc.ResolveField(spec.Mapping, q.Field)
	if !ok {
		return nil, tc.Errorf(tc.ReasonQueryInvalid, "field %q is not mapped on this datasource", q.Field)
	}
	if !labels[label] {
		return nil, tc.Errorf(tc.ReasonUnsupported,
			"field %q is not a stream label; Loki can only list the values of stream labels", q.Field)
	}
	// 先按行数统计（topk 即时查询，带数量）；Loki 不接受这条指标查询（范围过长、版本过旧……）时退到只列取值、数量为 0。
	if counted, err := a.countedValues(ctx, req.Target, src, plans, label, std, q); err == nil && len(counted) > 0 {
		res.Values = counted
		return res, nil
	}
	lists, err := fanOut(ctx, plans, func(ctx context.Context, p plan) ([]string, error) {
		params := rangeParams(q.FromMs*nsPerMs, q.ToMs*nsPerMs)
		if sel := src.selector(p, false); sel != "" {
			params.Set("query", sel)
		}
		var values []string
		if err := a.call(ctx, req.Target, http.MethodGet, fmt.Sprintf(pathLabelValues, url.PathEscape(label)), params, &values); err != nil {
			return nil, err
		}
		// 要列的正是范围里限定的字段时，取值再与允许的集合取交集：即便后端忽略了 query 参数
		// （2.9 之前的版本），也不会把范围外的集群 / 命名空间名字列出来。
		for _, c := range p.grant.Conds {
			if c.Field == std {
				values = slices.DeleteFunc(values, func(v string) bool { return !slices.Contains(c.Values, v) })
			}
		}
		return values, nil
	})
	if err != nil {
		return nil, err
	}
	res.Values = mergeValues(lists)
	return res, nil
}

// countedValues 一个流标签在时间范围内出现次数最多的取值：每个计划各发一条 topk(N, sum by (label) (count_over_time(sel[range])))
// 即时查询（求值时刻 = 范围终点），结果相加、按次数降序取前 N 个。范围里限定了这个字段时，取值与允许的集合取交集。
// 多个计划的结果相加——Grant 之间有重叠时（例如一个按集群、一个按命名空间），同时满足两者的行会被计两次
// （已知局限，与 Histogram 相同：LogQL 表达不了析取）。
func (a *Adapter) countedValues(ctx context.Context, t *biz.Target, src *source, plans []plan, label, std string, q *tc.LogFieldValuesQuery) ([]tc.FieldValue, error) {
	top := q.Top()
	rangeSec := max((q.ToMs-q.FromMs+999)/1000, 1)
	lists, err := fanOut(ctx, plans, func(ctx context.Context, p plan) ([]series, error) {
		expr := fmt.Sprintf("topk(%d, sum by (%s) (count_over_time(%s[%ds])))", top, label, src.selector(p, true), rangeSec)
		return a.queryMetric(ctx, t, expr, segment{instant: true, endMs: q.ToMs}, 0)
	})
	if err != nil {
		return nil, err
	}
	counts := map[string]int64{}
	for i, list := range lists {
		for _, s := range list {
			v := s.Metric[label]
			if v == "" || s.Value == nil || !grantAllows(plans[i], std, v) {
				continue
			}
			counts[v] += sampleCount(s.Value[1])
		}
	}
	out := make([]tc.FieldValue, 0, len(counts))
	for v, n := range counts {
		out = append(out, tc.FieldValue{Value: v, Count: n})
	}
	slices.SortFunc(out, func(x, y tc.FieldValue) int {
		if x.Count != y.Count {
			return cmp.Compare(y.Count, x.Count)
		}
		return cmp.Compare(x.Value, y.Value)
	})
	if len(out) > top {
		out = out[:top]
	}
	return out, nil
}

// grantAllows 范围里限定了 std 字段时，取值必须在允许的集合里（后端忽略 query 参数的旧版本也列不出范围外的名字）。
func grantAllows(p plan, std, value string) bool {
	for _, c := range p.grant.Conds {
		if c.Field == std && !slices.Contains(c.Values, value) {
			return false
		}
	}
	return true
}
