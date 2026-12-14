package clickhouse

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"time"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
)

// rows 执行取行的语句并解析。
func (a *Adapter) rows(ctx context.Context, req *biz.Request, t *table, sql string, b *binder) ([]rawRow, error) {
	raw, err := a.query(ctx, req, sql, b)
	if err != nil {
		return nil, err
	}
	return decodeRows(t, raw)
}

func logRows(t *table, rows []rawRow) []tc.LogRow {
	out := make([]tc.LogRow, len(rows))
	for i := range rows {
		out[i] = toLogRow(t, &rows[i])
	}
	return out
}

// Search 日志检索：按（时间, 次序键）排序的 keyset 翻页。
//
// 游标的给法：还有更多行时给；另外，实时追踪（q.Tail，恒为升序）按 tc.LogQuery.Tail 的契约每次都给：这一页有行
// 就是最后一行的位置，没有行就把传入的游标原样还回去（首次轮询还没有游标时给时间范围起点）——追踪要拿着
// 「最后一行的位置」一直轮询下去，而「没有更多」对它只是「暂时没有」。
// max_rows 在游标里累计，到了就不再给游标；实时追踪不累计（它由 tail_max_minutes 限制时长）。
func (a *Adapter) Search(ctx context.Context, req *biz.Request, q *tc.LogQuery) (*tc.SearchLogsResult, error) {
	t, err := a.table(ctx, req)
	if err != nil {
		return nil, err
	}
	asc := q.Asc()
	tail := q.Tail && asc
	cur, err := decodeCursor(q.Cursor, asc)
	if err != nil {
		return nil, err
	}
	res := &tc.SearchLogsResult{Rows: []tc.LogRow{}}
	limit, served, maxRows := int(q.Limit), 0, int(req.Limits.MaxRows)
	if !tail {
		if cur != nil {
			served = cur.served
		}
		limit = min(limit, maxRows-served)
	}
	if limit <= 0 {
		return res, nil
	}
	b := &binder{}
	c, err := buildConds(t, b, q, req.Scope)
	if err != nil {
		return nil, err
	}
	offset := 0
	if cur != nil {
		c.extra = append(c.extra, seekSQL(t, b, cur.pos.ts, cur.pos.h, asc, true))
		offset = cur.skip
	}
	// 多取一行用来判断后面还有没有。
	rows, err := a.rows(ctx, req, t, rowsSQL(t, c, asc, limit+1, offset), b)
	if err != nil {
		return nil, err
	}
	more := len(rows) > limit
	if more {
		rows = rows[:limit]
	}
	if len(rows) == 0 {
		// 实时追踪每次都给游标（tc.LogQuery.Tail 的契约）：没有新行时原样还回去；首次轮询还没有游标时给「起点」
		// ——时间范围起点、次序键 0、不跳过任何行，拿它续取等于从头取。
		switch {
		case tail && q.Cursor != "":
			res.NextCursor = q.Cursor
		case tail:
			res.NextCursor = encodeCursor(cursor{pos: position{ts: q.FromMs * int64(time.Millisecond)}}, true)
		}
		return res, nil
	}
	res.Rows = logRows(t, rows)
	served += len(rows)
	if tail || (more && served < maxRows) {
		positions := make([]position, len(rows))
		for i := range rows {
			positions[i] = rows[i].pos
		}
		res.NextCursor = encodeCursor(nextCursor(cur, positions, served), asc)
	}
	return res, nil
}

// Histogram 数量分布：桶宽取契约里的 tc.HistogramInterval（各适配器同一个），只返回有数据的桶。
func (a *Adapter) Histogram(ctx context.Context, req *biz.Request, q *tc.LogQuery) (*tc.HistogramResult, error) {
	t, err := a.table(ctx, req)
	if err != nil {
		return nil, err
	}
	b := &binder{}
	c, err := buildConds(t, b, q, req.Scope)
	if err != nil {
		return nil, err
	}
	interval := tc.HistogramInterval(q.FromMs, q.ToMs)
	sql, hasLevel := histogramSQL(t, b, c, interval/1000)
	raw, err := a.query(ctx, req, sql, b)
	if err != nil {
		return nil, err
	}
	lines, err := decodeLines(raw)
	if err != nil {
		return nil, err
	}
	res := &tc.HistogramResult{IntervalMs: interval, Buckets: []tc.HistogramBucket{}}
	for _, cells := range lines {
		if (hasLevel && len(cells) != 3) || (!hasLevel && len(cells) != 2) {
			return nil, errUnparsable
		}
		sec, err := cellInt(cells[0])
		if err != nil {
			return nil, err
		}
		count, err := cellInt(cells[len(cells)-1])
		if err != nil {
			return nil, err
		}
		// 结果按桶排序：同一个桶的各级别相邻。
		if n := len(res.Buckets); n == 0 || res.Buckets[n-1].TsMs != sec*1000 {
			res.Buckets = append(res.Buckets, tc.HistogramBucket{TsMs: sec * 1000})
		}
		bucket := &res.Buckets[len(res.Buckets)-1]
		bucket.Total += count
		if !hasLevel {
			continue
		}
		level, err := cellString(cells[1])
		if err != nil {
			return nil, err
		}
		if level != "" {
			if bucket.ByLevel == nil {
				bucket.ByLevel = map[string]int64{}
			}
			bucket.ByLevel[level] += count
		}
	}
	return res, nil
}

// maxMapColumns 字段列表里采样键的 Map 列个数上限（每个要发一次查询）。
const maxMapColumns = 4

// Fields 字段列表：表的列，加上各 Map 列在时间范围内（且在数据范围内）采样到的键，键写成「Map 列名.键」——
// 这个名字可以直接当过滤字段用。
func (a *Adapter) Fields(ctx context.Context, req *biz.Request, q *tc.LogFieldsQuery) (*tc.FieldsResult, error) {
	t, err := a.table(ctx, req)
	if err != nil {
		return nil, err
	}
	res := &tc.FieldsResult{Fields: make([]tc.FieldInfo, 0, len(t.cols))}
	var maps []*column
	for _, c := range t.cols {
		res.Fields = append(res.Fields, tc.FieldInfo{Name: c.name, Type: c.typ, Std: t.stdOf(c.name)})
		if c.kind == colMap && len(maps) < maxMapColumns {
			maps = append(maps, c)
		}
	}
	for _, m := range maps {
		if len(res.Fields) >= tc.MaxFieldCount {
			break
		}
		b := &binder{}
		c, err := buildConds(t, b, &tc.LogQuery{FromMs: q.FromMs, ToMs: q.ToMs}, req.Scope)
		if err != nil {
			return nil, err
		}
		raw, err := a.query(ctx, req, mapKeysSQL(t, c, m), b)
		if err != nil {
			return nil, err
		}
		lines, err := decodeLines(raw)
		if err != nil {
			return nil, err
		}
		for _, cells := range lines {
			if len(cells) != 2 {
				return nil, errUnparsable
			}
			key, err := cellString(cells[0])
			if err != nil {
				return nil, err
			}
			// 拼出来的名字不合字段名字符集的键（带空格等）没法当过滤字段，不列。
			if name := m.name + "." + key; tc.ValidFieldName(name) {
				res.Fields = append(res.Fields, tc.FieldInfo{Name: name, Type: "String", Std: t.stdOf(name)})
			}
		}
	}
	if len(res.Fields) > tc.MaxFieldCount {
		res.Fields = res.Fields[:tc.MaxFieldCount]
	}
	return res, nil
}

// FieldValues 字段取值 Top N（N = q.Top()）：在与检索相同的条件（时间范围、当前条件、数据范围）下分组计数。
func (a *Adapter) FieldValues(ctx context.Context, req *biz.Request, q *tc.LogFieldValuesQuery) (*tc.FieldValuesResult, error) {
	t, err := a.table(ctx, req)
	if err != nil {
		return nil, err
	}
	ref, ok := t.resolve(q.Field)
	if !ok {
		return nil, tc.Errorf(tc.ReasonQueryInvalid, "field %q is not a column or attribute of this datasource", q.Field)
	}
	b := &binder{}
	c, err := buildConds(t, b, &q.LogQuery, req.Scope)
	if err != nil {
		return nil, err
	}
	raw, err := a.query(ctx, req, fieldValuesSQL(t, b, c, ref, q.Top()), b)
	if err != nil {
		return nil, err
	}
	lines, err := decodeLines(raw)
	if err != nil {
		return nil, err
	}
	res := &tc.FieldValuesResult{Values: make([]tc.FieldValue, 0, len(lines))}
	for _, cells := range lines {
		if len(cells) != 2 {
			return nil, errUnparsable
		}
		v, err := cellString(cells[0])
		if err != nil {
			return nil, err
		}
		n, err := cellInt(cells[1])
		if err != nil {
			return nil, err
		}
		res.Values = append(res.Values, tc.FieldValue{Value: v, Count: n})
	}
	return res, nil
}

// Context 一行日志的上下文：同一来源（定位键里的 pod+namespace+cluster / host / service）里，按（时间, 次序键）
// 排在该行之前的 Before 行、该行本身与之后的 After 行，升序返回。数据范围照常注入。时间界取 biz.ContextWindow
// （各日志适配器同一个口径），有了界查询才能裁剪分区。
func (a *Adapter) Context(ctx context.Context, req *biz.Request, q *tc.LogContextQuery) (*tc.SearchLogsResult, error) {
	t, err := a.table(ctx, req)
	if err != nil {
		return nil, err
	}
	src, err := decodeContextKey(q.ContextKey)
	if err != nil {
		return nil, err
	}
	ts, err := strconv.ParseInt(q.TsNs, 10, 64)
	h, okID := parseRowID(q.ID)
	window := biz.ContextWindow(req).Nanoseconds()
	if err != nil || !okID || ts <= window || ts > 1<<62 {
		return nil, tc.Errorf(tc.ReasonQueryInvalid, "ts_ns / id do not identify a log row of this datasource")
	}
	// 一侧的查询。
	side := func(asc bool, limit int) ([]rawRow, error) {
		b := &binder{}
		c, err := contextConds(t, b, src, req.Scope, ts, h, window, asc)
		if err != nil {
			return nil, err
		}
		return a.rows(ctx, req, t, rowsSQL(t, c, asc, limit, 0), b)
	}
	var before []rawRow
	if q.Before > 0 {
		if before, err = side(false, int(q.Before)); err != nil {
			return nil, err
		}
		slices.Reverse(before)
	}
	after, err := side(true, int(q.After)+1)
	if err != nil {
		return nil, err
	}
	return &tc.SearchLogsResult{Rows: logRows(t, append(before, after...))}, nil
}

// contextConds 上下文一侧的查询条件：时间界（锚点 ± window 纳秒）+ 来源 + 定位 + 数据范围。来源 src 来自客户端的
// 定位键（可被改写），它只决定「哪个来源」的行；范围照常注入在最外层的合取上，伪造的键换不来范围外的行。
// 往后的一侧（asc）含该行本身，往前的一侧不含。
func contextConds(t *table, b *binder, src map[string]string, scope tc.Scope, ts int64, h uint64, window int64, asc bool) (conds, error) {
	c := conds{scope: scopeSQL(t, b, scope)}
	if asc {
		c.time = timeBounds(t, b, ts, ts+window, true)
	} else {
		c.time = timeBounds(t, b, ts-window, ts, true)
	}
	parts := make([]string, 0, len(src))
	for _, k := range contextFields {
		v, has := src[k]
		if !has {
			continue
		}
		ref, mapped := t.std[k]
		if !mapped {
			return conds{}, tc.Errorf(tc.ReasonQueryInvalid, "context_key does not belong to this datasource")
		}
		parts = append(parts, ref.sql(b)+" = "+b.str(v))
	}
	c.user = "(" + strings.Join(parts, " AND ") + ")"
	c.extra = []string{seekSQL(t, b, ts, h, asc, asc)}
	return c, nil
}

// Test 连接测试：SELECT 1 确认地址与认证；对目标表做一次 LIMIT 0 查询确认库表存在且可读；再取一次表结构，
// 确认时间列、属性列与字段映射都对得上。失败原因各不相同：连不上（传输层）、认证失败、库 / 表不存在、配置对不上。
func (a *Adapter) Test(ctx context.Context, req *biz.Request) error {
	if _, err := a.query(ctx, req, "SELECT 1 FORMAT JSONCompactEachRow", &binder{}); err != nil {
		return err
	}
	spec := req.Target.Spec.ClickHouse
	if spec == nil {
		_, _, err := buildTable(nil, req.Target.Spec.Mapping, nil)
		return err
	}
	db, okDB := quoteName(spec.Database)
	tbl, okTbl := quoteName(spec.Table)
	if !okDB || !okTbl {
		_, _, err := buildTable(spec, req.Target.Spec.Mapping, nil)
		return err
	}
	if _, err := a.query(ctx, req, "SELECT 1 FROM "+db+"."+tbl+" LIMIT 0 FORMAT JSONCompactEachRow", &binder{}); err != nil {
		return err
	}
	t, unresolved, err := a.loadTable(ctx, req)
	if err != nil {
		return err
	}
	if len(unresolved) > 0 {
		return misconfigured("mapped field(s) %s cannot be found in the table (not a column, and the table has no attribute Map column)",
			strings.Join(unresolved, ", "))
	}
	a.tables.put(cacheKey(req.Target), t)
	return nil
}
