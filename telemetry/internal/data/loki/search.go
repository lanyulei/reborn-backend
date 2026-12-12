package loki

import (
	"context"
	"net/http"
	"strconv"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
)

// 方向参数。
const (
	dirForward  = "forward"
	dirBackward = "backward"
)

// queryRows 发一次 query_range（日志查询），返回行与「是否取满」。Loki 对单次查询的行数有上限
// （max_entries_limit_per_query，默认 5000）：请求超过它时按它重发一次，页会短一些，靠「取满」继续翻。
func (a *Adapter) queryRows(ctx context.Context, t *biz.Target, rm *rowMaker, expr string, startNs, endNs int64, limit int, asc bool) (page, error) {
	params := rangeParams(startNs, endNs)
	params.Set("query", expr)
	params.Set("direction", dirBackward)
	if asc {
		params.Set("direction", dirForward)
	}
	var d queryData
	for attempt := 0; ; attempt++ {
		params.Set("limit", strconv.Itoa(limit))
		d = queryData{}
		err := a.call(ctx, t, http.MethodPost, pathQueryRange, params, &d)
		if err == nil {
			break
		}
		if capped := maxEntriesOf(err); attempt == 0 && capped > 0 && capped < limit {
			limit = capped
			continue
		}
		return page{}, err
	}
	rows, err := rm.decode(&d)
	if err != nil {
		return page{}, err
	}
	return page{rows: rows, full: len(rows) >= limit}, nil
}

// Search 日志检索。范围受限时每个计划（合并后的 Grant）各查一次再归并；翻页见 cursor.go。
func (a *Adapter) Search(ctx context.Context, req *biz.Request, q *tc.LogQuery) (*tc.SearchLogsResult, error) {
	asc := q.Asc()
	res := &tc.SearchLogsResult{Rows: []tc.LogRow{}}
	cur, err := decodeCursor(q.Cursor, asc)
	if err != nil {
		return nil, err
	}
	plans, err := scopePlans(&req.Target.Spec, req.Scope)
	if err != nil {
		return nil, err
	}
	labels, err := a.labelNames(ctx, req.Target, q.FromMs, q.ToMs)
	if err != nil {
		return nil, err
	}
	// 先编译条件再看范围：查询写错了要报错，哪怕范围里什么都查不到。
	src, err := newSource(&req.Target.Spec, labels, q)
	if err != nil {
		return nil, err
	}
	if q.Tail {
		// 实时追踪（tc.LogQuery.Tail 的契约）：没有新行也要给出能接着用的游标——传入的那个；首次调用还没有游标时
		// 是时间范围起点的位置（边界时间戳 = 起点、没有已返回的行），下一次从起点重新查，后来写入的行都拿得到。
		res.NextCursor = q.Cursor
		if cur == nil {
			res.NextCursor = encodeCursor(cursor{asc: true, ts: q.FromMs * nsPerMs})
		}
	}
	limit, done := int(q.Limit), int32(0)
	if cur != nil {
		done = cur.done
	}
	if q.Tail {
		// max_rows 是一次检索（含翻页）最多取到的行数。实时追踪不计——它没有「一次检索」的终点。
		done = 0
	} else {
		limit = min(limit, int(req.Limits.MaxRows-done))
	}
	startNs, endNs := q.FromMs*nsPerMs, q.ToMs*nsPerMs
	seen := 0
	if cur != nil {
		seen = len(cur.seen)
		if asc {
			startNs = max(startNs, cur.ts)
		} else {
			endNs = min(endNs, cur.ts+1)
		}
	}
	if len(plans) == 0 || limit <= 0 || startNs >= endNs {
		return res, nil
	}
	rm := &rowMaker{spec: &req.Target.Spec, restricted: !req.Scope.Unrestricted, labels: func() map[string]bool { return labels }}
	pages, err := fanOut(ctx, plans, func(ctx context.Context, p plan) (page, error) {
		// 多取 seen 行：边界时间戳上已返回过的行会再回来一次，剔掉之后仍要够一页。
		pg, err := a.queryRows(ctx, req.Target, rm, src.logExpr(p, true), startNs, endNs, limit+seen, asc)
		if err == nil && pg.full && len(pg.rows) <= seen {
			// Loki 的单次行数上限比「边界时间戳上已返回的行数」还小：翻不动了。
			return page{}, tc.Errorf(tc.ReasonQueryInvalid, "too many log lines share one timestamp for Loki's max_entries_limit_per_query; narrow the query")
		}
		return pg, err
	})
	if err != nil {
		return nil, err
	}
	rows, more := mergeRows(pages, asc, cur, limit)
	if len(rows) == 0 {
		return res, nil
	}
	for _, r := range rows {
		res.Rows = append(res.Rows, r.log)
	}
	done += int32(len(rows)) //nolint:gosec // 行数不超过 limit（≤ 5000）
	if q.Tail || more && done < req.Limits.MaxRows {
		res.NextCursor = encodeCursor(nextCursor(cur, rows, asc, done))
	}
	return res, nil
}
