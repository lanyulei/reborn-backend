package loki

import (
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
		} else if f.labels, err = a.fetchLabels(ctx, req.Target, q.FromMs, q.ToMs, src.selector(p, true)); err != nil {
			return f, err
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

// FieldValues 字段取值。只支持流标签：走标签取值接口（带当前流选择器与时间范围，走索引、不扫日志）。
// 这个接口只给取值、不给出现次数，所以 Count 一律为 0（未知），顺序是字典序而不是按次数降序；管道里的条件
// （关键字、非标签字段的过滤）也不参与——它只认流选择器。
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
