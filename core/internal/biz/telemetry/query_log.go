package biz

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// LogQueryUsecase 日志查询网关。每个方法的流程一致（Gateway / runQuery）：
//  1. 数据面未部署 → ErrPlaneUnavailable；
//  2. 校验查询（tc.LogQuery.Validate 等）；
//  3. 取数据源：不存在 ErrDatasourceNotFound；
//  4. 算数据范围（ScopeCalculator.For）：Denied → ErrScopeDenied（先于数据源状态的判定，不向无范围的人泄露状态）；
//  5. 数据源状态：停用 ErrDatasourceDisabled，信号不是日志 ErrUnsupported，时间跨度超过数据源 max_range_hours →
//     ErrRangeTooLarge；按钮权限：原生查询 CanNative、导出 CanExport、不脱敏 CanUnmask，缺任一 → ErrForbidden；
//  6. 每用户并发限制（设置 user_concurrency，超出 ErrBusy）与超时（设置 query_timeout_seconds）；
//  7. tc.NewEnvelope 后经 Plane.Call 转发，解出结果；
//  8. 记审计（AuditUsecase.Record；成功、失败、拒绝都记，实时追踪的轮询 60 秒内只记一条）。
type LogQueryUsecase struct {
	g *Gateway
}

// NewLogQueryUsecase new a LogQueryUsecase.
func NewLogQueryUsecase(g *Gateway) *LogQueryUsecase { return &LogQueryUsecase{g: g} }

// logCall 以检索条件起一个日志操作的描述（原生查询、导出、轮询的标记都取自条件本身）。
func logCall(op string, q *tc.LogQuery, query any, validate func() error) queryCall {
	return queryCall{
		op: op, signal: tc.SignalLog, datasourceID: q.DatasourceID, fromMs: q.FromMs, toMs: q.ToMs,
		// 导出的每次调用都要记审计，所以带了 export 的不算轮询。
		native: q.Native != "", export: q.Export, tail: q.Tail && !q.Export,
		query: query, validate: validate,
	}
}

// exportKeyOf 导出的进度键：数据源 + 条件 + 时间范围 + 方向（不含游标与页大小）。
func exportKeyOf(q *tc.LogQuery) string {
	cond, _ := json.Marshal(struct {
		DS        string      `json:"ds"`
		From      int64       `json:"from"`
		To        int64       `json:"to"`
		Filters   []tc.Filter `json:"filters"`
		Keyword   string      `json:"keyword"`
		Native    string      `json:"native"`
		Direction string      `json:"direction"`
	}{q.DatasourceID, q.FromMs, q.ToMs, q.Filters, q.Keyword, q.Native, q.Direction})
	sum := sha256.Sum256(cond)
	return hex.EncodeToString(sum[:12])
}

// tailLiveSlack 轮询的结束时间至多落后此刻这么久还算「在追最新的日志」。
const tailLiveSlack = 2 * time.Minute

// tailAuditKey 实时追踪轮询的审计归并键；空串表示这次调用不算轮询、照常逐条记审计。
//
// tail 标记是调用者自己填的，不能凭它就少记审计：只有结束时间贴着此刻（确实在追最新的日志）才归并，并且键里带上
// 查询条件与开始时间——换了条件或换了时间段就是另一次查询，各记各的。同一次追踪里这几项都不变（前端只往后推结束
// 时间与游标），所以正常的轮询仍是 60 秒一条。开始时间按归并窗口取整：追踪久了、开始时间被数据源的最大跨度推着
// 往后滑时，也还是每个窗口一条，不会退化成逐次都记。
func tailAuditKey(q *tc.LogQuery, now time.Time) string {
	if !q.Tail || q.Export || q.ToMs < now.Add(-tailLiveSlack).UnixMilli() {
		return ""
	}
	cond, _ := json.Marshal(struct {
		From    int64       `json:"from"`
		Filters []tc.Filter `json:"filters"`
		Keyword string      `json:"keyword"`
		Native  string      `json:"native"`
	}{q.FromMs / tailAuditWindow.Milliseconds(), q.Filters, q.Keyword, q.Native})
	sum := sha256.Sum256(cond)
	return hex.EncodeToString(sum[:8])
}

// logRows 日志行结果的审计计数。
func logRows(r *tc.SearchLogsResult) (rows, dropped int) { return len(r.Rows), int(r.Dropped) }

// Search 检索日志（tc.OpLogSearch）。q.Tail 为实时追踪的轮询，q.Export 为导出的分页（单页上限 tc.MaxExportLimit，
// 总行数由设置 export_max_rows 约束）。
func (uc *LogQueryUsecase) Search(ctx context.Context, caller Caller, q tc.LogQuery, opt QueryOptions) (*tc.SearchLogsResult, error) {
	c := logCall(tc.OpLogSearch, &q, &q, q.Validate)
	// 要求不脱敏的轮询逐条记审计：查看未脱敏内容不归并。
	c.unmask = opt.Unmask
	if !opt.Unmask {
		c.tailKey = tailAuditKey(&q, time.Now())
	}
	if q.Export {
		c.exportKey, c.exportFirst = exportKeyOf(&q), q.Cursor == ""
	}
	return runQuery(ctx, uc.g, caller, c, logRows)
}

// Histogram 日志量直方图（tc.OpLogHistogram）。只认检索条件：翻页、导出、轮询的字段在这里没有意义，一律清掉
// （否则带 export=true 就能绕开 limit 的校验口径，也会平白要求导出权限）。
func (uc *LogQueryUsecase) Histogram(ctx context.Context, caller Caller, q tc.LogQuery) (*tc.HistogramResult, error) {
	q.Limit, q.Cursor, q.Direction, q.Tail, q.Export = 0, "", "", false, false
	c := logCall(tc.OpLogHistogram, &q, &q, q.Validate)
	return runQuery(ctx, uc.g, caller, c, func(r *tc.HistogramResult) (int, int) { return len(r.Buckets), 0 })
}

// Fields 数据源的字段清单（tc.OpLogFields）。
func (uc *LogQueryUsecase) Fields(ctx context.Context, caller Caller, q tc.LogFieldsQuery) (*tc.FieldsResult, error) {
	c := queryCall{
		op: tc.OpLogFields, signal: tc.SignalLog, datasourceID: q.DatasourceID, fromMs: q.FromMs, toMs: q.ToMs,
		query: &q, validate: q.Validate,
	}
	return runQuery(ctx, uc.g, caller, c, func(r *tc.FieldsResult) (int, int) { return len(r.Fields), 0 })
}

// FieldValues 某字段的取值分布（tc.OpLogFieldValues）。q.Limit 是返回的取值个数（0 取 tc.FieldValuesTop，
// 至多 tc.MaxFieldValues）。
func (uc *LogQueryUsecase) FieldValues(ctx context.Context, caller Caller, q tc.LogFieldValuesQuery, opt QueryOptions) (*tc.FieldValuesResult, error) {
	return uc.fieldValues(ctx, caller, q, opt, nil)
}

// fieldValues 同 FieldValues，可带一个取到数据源之后的附加校验（采集覆盖度用它要求 service 已映射）。
func (uc *LogQueryUsecase) fieldValues(ctx context.Context, caller Caller, q tc.LogFieldValuesQuery, opt QueryOptions, check func(*Datasource) error) (*tc.FieldValuesResult, error) {
	// 翻页、导出、轮询的字段在这里没有意义，一律清掉；Limit 留着：它是取值个数。
	q.Cursor, q.Direction, q.Tail, q.Export = "", "", false, false
	c := logCall(tc.OpLogFieldValues, &q.LogQuery, &q, q.Validate)
	c.unmask, c.check = opt.Unmask, check
	return runQuery(ctx, uc.g, caller, c, func(r *tc.FieldValuesResult) (int, int) { return len(r.Values), 0 })
}

// Context 一行日志的上下文（tc.OpLogContext）。没有时间范围：以目标行为中心取前后若干行。
func (uc *LogQueryUsecase) Context(ctx context.Context, caller Caller, q tc.LogContextQuery, opt QueryOptions) (*tc.SearchLogsResult, error) {
	c := queryCall{
		op: tc.OpLogContext, signal: tc.SignalLog, datasourceID: q.DatasourceID, unmask: opt.Unmask,
		query: &q, validate: q.Validate,
	}
	return runQuery(ctx, uc.g, caller, c, logRows)
}
