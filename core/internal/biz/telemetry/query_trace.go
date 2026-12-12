package biz

import (
	"context"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// TraceQueryUsecase 链路查询网关。流程同 LogQueryUsecase（信号须是链路；没有原生查询与导出）。
type TraceQueryUsecase struct {
	g *Gateway
}

// NewTraceQueryUsecase new a TraceQueryUsecase.
func NewTraceQueryUsecase(g *Gateway) *TraceQueryUsecase { return &TraceQueryUsecase{g: g} }

// optionalRange 可选时间范围的形态校验：都不给合法；给了就必须都为正且 to > from（跨度上限由网关按数据源限额判）。
func optionalRange(fromMs, toMs int64) error {
	if fromMs == 0 && toMs == 0 {
		return nil
	}
	if fromMs <= 0 || toMs <= fromMs {
		return Detail(ErrQueryInvalid, "from_ms and to_ms must be given together and to_ms must be after from_ms")
	}
	return nil
}

// Search 检索链路（tc.OpTraceSearch）。
func (uc *TraceQueryUsecase) Search(ctx context.Context, caller Caller, q tc.TraceQuery) (*tc.SearchTracesResult, error) {
	c := queryCall{
		op: tc.OpTraceSearch, signal: tc.SignalTrace, datasourceID: q.DatasourceID, fromMs: q.FromMs, toMs: q.ToMs,
		query: &q, validate: q.Validate,
	}
	return runQuery(ctx, uc.g, caller, c, func(r *tc.SearchTracesResult) (int, int) { return len(r.Traces), int(r.Dropped) })
}

// Get 链路详情（tc.OpTraceGet）；范围外的 span 被数据面隐藏并计入 hidden_spans。链路不存在与「没有任何范围内的
// span」不作区分，都是 ErrNotFound（不泄露链路是否存在）。
func (uc *TraceQueryUsecase) Get(ctx context.Context, caller Caller, q tc.GetTraceQuery, opt QueryOptions) (*tc.GetTraceResult, error) {
	c := queryCall{
		op: tc.OpTraceGet, signal: tc.SignalTrace, datasourceID: q.DatasourceID, fromMs: q.FromMs, toMs: q.ToMs,
		unmask: opt.Unmask, query: &q, validate: q.Validate,
	}
	res, err := runQuery(ctx, uc.g, caller, c, func(r *tc.GetTraceResult) (int, int) { return len(r.Spans), int(r.HiddenSpans) })
	if err != nil {
		return nil, err
	}
	if len(res.Spans) == 0 {
		return nil, Detail(ErrNotFound, "trace not found")
	}
	return res, nil
}

// Services 服务名清单（tc.OpTraceServices）。
func (uc *TraceQueryUsecase) Services(ctx context.Context, caller Caller, q tc.TraceServicesQuery) (*tc.TraceServicesResult, error) {
	c := queryCall{
		op: tc.OpTraceServices, signal: tc.SignalTrace, datasourceID: q.DatasourceID, fromMs: q.FromMs, toMs: q.ToMs,
		query: &q, validate: func() error { return optionalRange(q.FromMs, q.ToMs) },
	}
	return runQuery(ctx, uc.g, caller, c, func(r *tc.TraceServicesResult) (int, int) { return len(r.Services), 0 })
}

// Operations 某服务的操作名清单（tc.OpTraceOperations）。
func (uc *TraceQueryUsecase) Operations(ctx context.Context, caller Caller, q tc.TraceOperationsQuery) (*tc.TraceOperationsResult, error) {
	c := queryCall{
		op: tc.OpTraceOperations, signal: tc.SignalTrace, datasourceID: q.DatasourceID,
		query: &q, validate: q.Validate,
	}
	return runQuery(ctx, uc.g, caller, c, func(r *tc.TraceOperationsResult) (int, int) { return len(r.Operations), 0 })
}
