package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/telemetry/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// LogService 实现 TelemetryLogServiceHTTPServer（日志查询）。负责范围：查询网关。
// 只做身份提取（callerOf）与 proto ↔ 契约结构换算；校验、数据范围、原生查询 / 导出 / 不脱敏的权限判定、并发限制、
// 审计全部在 biz 的查询网关里——请求里的 native / export / unmask 原样交给 biz 判权，这里不做任何放行。
type LogService struct {
	uc *biz.LogQueryUsecase
}

var _ v1.TelemetryLogServiceHTTPServer = (*LogService)(nil)

// NewLogService new a LogService.
func NewLogService(uc *biz.LogQueryUsecase) *LogService {
	return &LogService{uc: uc}
}

// filtersOf proto 过滤条件 → 契约结构。
func filtersOf(in []*v1.LogFilter) []tc.Filter {
	if len(in) == 0 {
		return nil
	}
	out := make([]tc.Filter, 0, len(in))
	for _, f := range in {
		out = append(out, tc.Filter{Field: f.GetField(), Op: f.GetOp(), Values: f.GetValues()})
	}
	return out
}

// logRowsOf 契约结构的日志行 → proto。
func logRowsOf(rows []tc.LogRow) []*v1.LogRow {
	out := make([]*v1.LogRow, 0, len(rows))
	for i := range rows {
		r := &rows[i]
		out = append(out, &v1.LogRow{
			Id: r.ID, TsNs: r.TsNs, Level: r.Level, Message: r.Message, Std: r.Std, Fields: r.Fields, ContextKey: r.ContextKey,
		})
	}
	return out
}

// SearchLogs implements proto TelemetryLogService/SearchLogs.
func (s *LogService) SearchLogs(ctx context.Context, req *v1.SearchLogsRequest) (*v1.SearchLogsResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	res, err := s.uc.Search(ctx, caller, tc.LogQuery{
		DatasourceID: req.GetDatasourceId(), FromMs: req.GetFromMs(), ToMs: req.GetToMs(),
		Filters: filtersOf(req.GetFilters()), Keyword: req.GetKeyword(), Native: req.GetNative(),
		Limit: req.GetLimit(), Cursor: req.GetCursor(), Direction: req.GetDirection(),
		Tail: req.GetTail(), Export: req.GetExport(),
	}, biz.QueryOptions{Unmask: req.GetUnmask()})
	if err != nil {
		return nil, err
	}
	return &v1.SearchLogsResponse{
		Rows: logRowsOf(res.Rows), NextCursor: res.NextCursor, Dropped: res.Dropped, Truncated: res.Truncated, TookMs: res.TookMs,
	}, nil
}

// GetLogHistogram implements proto TelemetryLogService/GetLogHistogram.
func (s *LogService) GetLogHistogram(ctx context.Context, req *v1.GetLogHistogramRequest) (*v1.GetLogHistogramResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	res, err := s.uc.Histogram(ctx, caller, tc.LogQuery{
		DatasourceID: req.GetDatasourceId(), FromMs: req.GetFromMs(), ToMs: req.GetToMs(),
		Filters: filtersOf(req.GetFilters()), Keyword: req.GetKeyword(), Native: req.GetNative(),
	})
	if err != nil {
		return nil, err
	}
	out := &v1.GetLogHistogramResponse{IntervalMs: res.IntervalMs, Buckets: make([]*v1.LogHistogramBucket, 0, len(res.Buckets))}
	for _, b := range res.Buckets {
		out.Buckets = append(out.Buckets, &v1.LogHistogramBucket{TsMs: b.TsMs, Total: b.Total, ByLevel: b.ByLevel})
	}
	return out, nil
}

// ListLogFields implements proto TelemetryLogService/ListLogFields.
func (s *LogService) ListLogFields(ctx context.Context, req *v1.ListLogFieldsRequest) (*v1.ListLogFieldsResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	res, err := s.uc.Fields(ctx, caller, tc.LogFieldsQuery{DatasourceID: req.GetDatasourceId(), FromMs: req.GetFromMs(), ToMs: req.GetToMs()})
	if err != nil {
		return nil, err
	}
	out := &v1.ListLogFieldsResponse{Fields: make([]*v1.LogField, 0, len(res.Fields))}
	for _, f := range res.Fields {
		out.Fields = append(out.Fields, &v1.LogField{Name: f.Name, Type: f.Type, Std: f.Std})
	}
	return out, nil
}

// ListLogFieldValues implements proto TelemetryLogService/ListLogFieldValues.
func (s *LogService) ListLogFieldValues(ctx context.Context, req *v1.ListLogFieldValuesRequest) (*v1.ListLogFieldValuesResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	res, err := s.uc.FieldValues(ctx, caller, tc.LogFieldValuesQuery{
		LogQuery: tc.LogQuery{
			DatasourceID: req.GetDatasourceId(), FromMs: req.GetFromMs(), ToMs: req.GetToMs(),
			Filters: filtersOf(req.GetFilters()), Keyword: req.GetKeyword(), Native: req.GetNative(),
			Limit: req.GetLimit(), // 取值个数：0 由数据面取缺省的 20
		},
		Field: req.GetField(),
	}, biz.QueryOptions{Unmask: req.GetUnmask()})
	if err != nil {
		return nil, err
	}
	out := &v1.ListLogFieldValuesResponse{Values: make([]*v1.LogFieldValue, 0, len(res.Values))}
	for _, v := range res.Values {
		out.Values = append(out.Values, &v1.LogFieldValue{Value: v.Value, Count: v.Count})
	}
	return out, nil
}

// GetLogContext implements proto TelemetryLogService/GetLogContext.
func (s *LogService) GetLogContext(ctx context.Context, req *v1.GetLogContextRequest) (*v1.GetLogContextResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	res, err := s.uc.Context(ctx, caller, tc.LogContextQuery{
		DatasourceID: req.GetDatasourceId(), ContextKey: req.GetContextKey(), TsNs: req.GetTsNs(), ID: req.GetId(),
		Before: req.GetBefore(), After: req.GetAfter(),
	}, biz.QueryOptions{Unmask: req.GetUnmask()})
	if err != nil {
		return nil, err
	}
	return &v1.GetLogContextResponse{Rows: logRowsOf(res.Rows), Dropped: res.Dropped, Truncated: res.Truncated}, nil
}

// CheckLogNative implements proto TelemetryLogService/CheckLogNative：权限标记接口——「原生查询」这项按钮权限的载体，
// 真正的判定在查询网关里（biz.Permissions）；调用它本身没有任何效果。
func (s *LogService) CheckLogNative(context.Context, *v1.CheckLogNativeRequest) (*v1.CheckLogNativeResponse, error) {
	return &v1.CheckLogNativeResponse{}, nil
}

// CheckLogExport implements proto TelemetryLogService/CheckLogExport：权限标记接口——「导出」这项按钮权限的载体，
// 真正的判定在查询网关里（biz.Permissions）；调用它本身没有任何效果。
func (s *LogService) CheckLogExport(context.Context, *v1.CheckLogExportRequest) (*v1.CheckLogExportResponse, error) {
	return &v1.CheckLogExportResponse{}, nil
}
