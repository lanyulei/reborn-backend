package elasticsearch

import (
	"cmp"
	"context"
	"net/url"
	"slices"
	"strings"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data"
)

// 字段列表（_field_caps）与字段取值 Top N（terms 聚合）。

// Fields 字段列表（log.fields）。_field_caps 只读映射、不扫数据，所以不按时间范围收窄（按时间收窄要用
// index_filter，ES 7.9 之前没有）；字段名不属于数据范围保护的内容，这里也不涉及范围。
func (a *Adapter) Fields(ctx context.Context, req *biz.Request, _ *tc.LogFieldsQuery) (*tc.FieldsResult, error) {
	index, err := indexOf(req.Target)
	if err != nil {
		return nil, err
	}
	var resp capsResponse
	q := url.Values{"fields": {"*"}, "ignore_unavailable": {"true"}, "allow_no_indices": {"true"}}
	if err := a.do(ctx, req.Target, data.Call{Path: "/" + index + "/_field_caps", Query: q}, &resp); err != nil {
		return nil, err
	}
	return &tc.FieldsResult{Fields: listFields(&resp, req.Target.Spec.Mapping)}, nil
}

// listFields 从 _field_caps 的结果里挑出给用户看的字段：去掉元字段（_id、_index……）、对象节点（object / nested，
// 它们没有值）、多字段的子字段（text 字段的 .keyword 之类——检索时适配器自己会选）。映射成标准字段的排在前面，
// 其余按名字排序，至多 tc.MaxFieldCount 个。类型在各索引里不一致时把几个类型都列出来。
func listFields(resp *capsResponse, m tc.Mapping) []tc.FieldInfo {
	leaf := func(name string) bool {
		byType, ok := resp.Fields[name]
		if !ok {
			return false
		}
		for typ := range byType {
			if typ != "object" && typ != "nested" {
				return true
			}
		}
		return false
	}
	out := make([]tc.FieldInfo, 0, len(resp.Fields))
	for name, byType := range resp.Fields {
		if strings.HasPrefix(name, "_") || !leaf(name) {
			continue
		}
		if i := strings.LastIndexByte(name, '.'); i > 0 && leaf(name[:i]) {
			continue
		}
		types := make([]string, 0, len(byType))
		meta := false
		for typ, c := range byType {
			meta = meta || c.MetadataField
			if typ != "object" && typ != "nested" {
				types = append(types, typ)
			}
		}
		if meta {
			continue
		}
		slices.Sort(types)
		out = append(out, tc.FieldInfo{Name: name, Type: strings.Join(types, ","), Std: m.Std(name)})
	}
	slices.SortFunc(out, func(a, b tc.FieldInfo) int {
		if (a.Std != "") != (b.Std != "") {
			if a.Std != "" {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.Name, b.Name)
	})
	if len(out) > tc.MaxFieldCount {
		out = out[:tc.MaxFieldCount]
	}
	return out
}

// FieldValues 字段取值 Top N（log.field_values，N = q.Top()）：与检索相同的条件（时间范围、数据范围、过滤条件 / 原生查询）下，
// 对该字段做 terms 聚合（terms 缺省按数量降序）。字段没法聚合时（见 capsView.aggField）返回 TELEMETRY_UNSUPPORTED。
func (a *Adapter) FieldValues(ctx context.Context, req *biz.Request, q *tc.LogFieldValuesQuery) (*tc.FieldValuesResult, error) {
	m := req.Target.Spec.Mapping
	field, _, ok := tc.ResolveField(m, q.Field)
	if !ok {
		return nil, tc.Errorf(tc.ReasonQueryInvalid, "field %q is not a valid field name or is not mapped on this datasource", q.Field)
	}
	p, err := a.plan(ctx, req, append(p0Fields(m, &q.LogQuery), field)...)
	if err != nil {
		return nil, err
	}
	aggField, ok := p.b.caps.aggField(field)
	if !ok {
		return nil, tc.Errorf(tc.ReasonUnsupported,
			"values of field %q cannot be listed: it is a text field without a .keyword sub-field, or its type differs between indices", field)
	}
	ps, err := p.b.logQuery(req.Scope, &q.LogQuery)
	if err != nil {
		return nil, err
	}
	body := obj{
		"size": 0, "track_total_hits": false, "query": ps.query(),
		"aggs": obj{"v": obj{"terms": obj{"field": aggField, "size": q.Top()}}},
	}
	resp, err := a.search(ctx, req, p.index, body)
	if err != nil {
		return nil, err
	}
	var agg termsAgg
	if err := decodeAgg(resp.Aggregations["v"], &agg); err != nil {
		return nil, err
	}
	return &tc.FieldValuesResult{Values: agg.values()}, nil
}
