package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/telemetry/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// TraceService 实现 TelemetryTraceServiceHTTPServer（链路查询）。负责范围：查询网关。
// 只做身份提取（callerOf）与 proto ↔ 契约结构换算；数据范围、不脱敏的权限判定、并发限制、审计全部在 biz 的查询网关里。
type TraceService struct {
	uc *biz.TraceQueryUsecase
}

var _ v1.TelemetryTraceServiceHTTPServer = (*TraceService)(nil)

// NewTraceService new a TraceService.
func NewTraceService(uc *biz.TraceQueryUsecase) *TraceService {
	return &TraceService{uc: uc}
}

// SearchTraces implements proto TelemetryTraceService/SearchTraces.
func (s *TraceService) SearchTraces(ctx context.Context, req *v1.SearchTracesRequest) (*v1.SearchTracesResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	res, err := s.uc.Search(ctx, caller, tc.TraceQuery{
		DatasourceID: req.GetDatasourceId(), FromMs: req.GetFromMs(), ToMs: req.GetToMs(),
		Service: req.GetService(), Operation: req.GetOperation(),
		MinDurationMs: req.GetMinDurationMs(), MaxDurationMs: req.GetMaxDurationMs(),
		Status: req.GetStatus(), Tags: req.GetTags(), Limit: req.GetLimit(),
	})
	if err != nil {
		return nil, err
	}
	out := &v1.SearchTracesResponse{Traces: make([]*v1.TraceSummary, 0, len(res.Traces)), Dropped: res.Dropped, TookMs: res.TookMs}
	for i := range res.Traces {
		t := &res.Traces[i]
		services := make([]*v1.TraceServiceCount, 0, len(t.Services))
		for _, sc := range t.Services {
			services = append(services, &v1.TraceServiceCount{Name: sc.Name, SpanCount: sc.SpanCount})
		}
		out.Traces = append(out.Traces, &v1.TraceSummary{
			TraceId: t.TraceID, RootService: t.RootService, RootOperation: t.RootOperation,
			StartNs: t.StartNs, DurationNs: t.DurationNs, SpanCount: t.SpanCount, ErrorCount: t.ErrorCount, Services: services,
		})
	}
	return out, nil
}

// GetTrace implements proto TelemetryTraceService/GetTrace.
func (s *TraceService) GetTrace(ctx context.Context, req *v1.GetTraceRequest) (*v1.GetTraceResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	res, err := s.uc.Get(ctx, caller, tc.GetTraceQuery{
		DatasourceID: req.GetDatasourceId(), TraceID: req.GetTraceId(), FromMs: req.GetFromMs(), ToMs: req.GetToMs(),
	}, biz.QueryOptions{Unmask: req.GetUnmask()})
	if err != nil {
		return nil, err
	}
	out := &v1.GetTraceResponse{
		TraceId: res.TraceID, Spans: make([]*v1.TraceSpan, 0, len(res.Spans)), HiddenSpans: res.HiddenSpans, Truncated: res.Truncated,
	}
	for i := range res.Spans {
		sp := &res.Spans[i]
		events := make([]*v1.TraceSpanEvent, 0, len(sp.Events))
		for _, e := range sp.Events {
			events = append(events, &v1.TraceSpanEvent{TsNs: e.TsNs, Name: e.Name, Attributes: e.Attributes})
		}
		out.Spans = append(out.Spans, &v1.TraceSpan{
			SpanId: sp.SpanID, ParentSpanId: sp.ParentSpanID, Service: sp.Service, Operation: sp.Operation,
			StartNs: sp.StartNs, DurationNs: sp.DurationNs, Error: sp.Error, Kind: sp.Kind,
			Attributes: sp.Attributes, Resource: sp.Resource, Events: events,
		})
	}
	return out, nil
}

// ListTraceServices implements proto TelemetryTraceService/ListTraceServices.
func (s *TraceService) ListTraceServices(ctx context.Context, req *v1.ListTraceServicesRequest) (*v1.ListTraceServicesResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	res, err := s.uc.Services(ctx, caller, tc.TraceServicesQuery{DatasourceID: req.GetDatasourceId(), FromMs: req.GetFromMs(), ToMs: req.GetToMs()})
	if err != nil {
		return nil, err
	}
	return &v1.ListTraceServicesResponse{Services: res.Services}, nil
}

// ListTraceOperations implements proto TelemetryTraceService/ListTraceOperations.
func (s *TraceService) ListTraceOperations(ctx context.Context, req *v1.ListTraceOperationsRequest) (*v1.ListTraceOperationsResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	res, err := s.uc.Operations(ctx, caller, tc.TraceOperationsQuery{DatasourceID: req.GetDatasourceId(), Service: req.GetService()})
	if err != nil {
		return nil, err
	}
	return &v1.ListTraceOperationsResponse{Operations: res.Operations}, nil
}
