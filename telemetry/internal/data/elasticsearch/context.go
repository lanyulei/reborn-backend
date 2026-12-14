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

// contextWindow 上下文只在锚点前后这么长的时间里找：给查询一个时间范围，ES 才能跳过不相干的索引。
const contextWindow = 24 * time.Hour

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
	source := make([]any, 0, len(key.Source))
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
	for _, std := range sourceKeys {
		if v := key.Source[std]; v != "" && tc.ValidFieldName(m.Field(std)) {
			source = append(source, p.b.equals(m.Field(std), []string{v}))
		}
	}
	centerMs := tsNs / int64(time.Millisecond)
	fetch := func(size int32, asc bool, r *resume, extra ...any) ([]tc.LogRow, error) {
		if size <= 0 {
			return nil, nil
		}
		ps, err := p.b.base(req.Scope, centerMs-contextWindow.Milliseconds(), centerMs+contextWindow.Milliseconds()+1)
		if err != nil {
			return nil, err
		}
		ps.filter = append(append(ps.filter, source...), extra...)
		resp, err := a.search(ctx, req, p.index, p.searchBody(ps, int(size), asc, r))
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
