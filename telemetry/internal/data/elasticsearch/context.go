package elasticsearch

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"time"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
)

// 一行日志的上下文：同一来源（pod + namespace + cluster，或 host，再或 service）里，排序键紧挨着锚点行的前后若干行。
// 只在锚点前后 biz.ContextWindow 的时间里找（各日志适配器同一个口径）：给查询一个时间范围，ES 才能跳过不相干的索引。

// Context 上下文（log.context）。三次检索：锚点之前（降序取 before 行再倒过来）、锚点行本身、锚点之后。
// 每一次都带数据范围；来源取自定位键——它由客户端带回、可以被改写，但改写只会换成另一个来源，范围照样生效。
// 与锚点排序键完全相同的行（同一索引的其它分片上时间与 _seq_no 都相同）不会出现在上下文里。
func (a *Adapter) Context(ctx context.Context, req *biz.Request, q *tc.LogContextQuery) (*tc.SearchLogsResult, error) {
	key, err := decodeContextKey(q.ContextKey)
	if err != nil {
		return nil, err
	}
	index, id, ok := strings.Cut(q.ID, "/")
	tsNs, tsErr := strconv.ParseInt(q.TsNs, 10, 64)
	if !ok || !validIndexName(index) || id == "" || len(id) > maxDocIDBytes || tsErr != nil {
		return nil, tc.Errorf(tc.ReasonQueryInvalid, "id or ts_ns does not identify a log row of this datasource")
	}
	m := req.Target.Spec.Mapping
	var sourceFields []string
	for _, std := range sourceKeys {
		if key.Source[std] != "" && tc.ValidFieldName(m.Field(std)) {
			sourceFields = append(sourceFields, m.Field(std))
		}
	}
	p, err := a.plan(ctx, req, sourceFields...)
	if err != nil {
		return nil, err
	}
	source := p.contextSource(m, key)
	centerMs := tsNs / int64(time.Millisecond)
	windowMs := biz.ContextWindow(req).Milliseconds()
	fetch := func(size int32, asc bool, r *resume, extra ...any) ([]tc.LogRow, error) {
		if size <= 0 {
			return nil, nil
		}
		body, err := p.contextBody(req.Scope, centerMs, windowMs, source, int(size), asc, r, extra...)
		if err != nil {
			return nil, err
		}
		resp, err := a.search(ctx, req, p.index, body)
		if err != nil {
			return nil, err
		}
		rows, _, err := p.rows(resp.Hits.Hits)
		return rows, err
	}
	before, err := fetch(q.Before, false, &resume{after: key.values(0)})
	if err != nil {
		return nil, err
	}
	anchor, err := fetch(1, true, nil, obj{"term": obj{"_index": index}}, obj{"ids": obj{"values": []string{id}}})
	if err != nil {
		return nil, err
	}
	after, err := fetch(q.After, true, &resume{after: key.values(0)})
	if err != nil {
		return nil, err
	}
	slices.Reverse(before)
	return &tc.SearchLogsResult{Rows: slices.Concat(before, anchor, after)}, nil
}

// contextSource 定位键里的来源 → 各来源字段的等值条件（没有映射的字段跳过）。
func (p *plan) contextSource(m tc.Mapping, key *contextKey) []any {
	source := make([]any, 0, len(key.Source))
	for _, std := range sourceKeys {
		if v := key.Source[std]; v != "" && tc.ValidFieldName(m.Field(std)) {
			source = append(source, p.b.equals(m.Field(std), []string{v}))
		}
	}
	return source
}

// contextBody 上下文一次检索的请求体：filter 依次是时间范围（锚点 ± windowMs）、数据范围、来源条件、追加的条件。
// 来源与续取位置（r）都来自客户端的定位键、可以被改写，但它们只决定「哪个来源、从哪一行起」——范围固定在
// filter 的第二项，改写键换不来范围外的行。
func (p *plan) contextBody(scope tc.Scope, centerMs, windowMs int64, source []any, size int, asc bool, r *resume, extra ...any) (obj, error) {
	ps, err := p.b.base(scope, centerMs-windowMs, centerMs+windowMs+1)
	if err != nil {
		return nil, err
	}
	ps.filter = append(append(ps.filter, source...), extra...)
	return p.searchBody(ps, size, asc, r), nil
}
