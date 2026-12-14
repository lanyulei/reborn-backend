// Package service 实现审计域（audit）的 proto 服务接口：参数编排与模型转换，业务规则在 biz。
package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/audit/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/audit"

	"github.com/google/wire"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ProviderSet is audit 域 service providers.
var ProviderSet = wire.NewSet(NewAuditEventService)

// AuditEventService 实现 api/audit/v1 生成的 AuditEventServiceHTTPServer。
type AuditEventService struct {
	uc *biz.EventUsecase
}

// NewAuditEventService new an AuditEventService.
func NewAuditEventService(uc *biz.EventUsecase) *AuditEventService {
	return &AuditEventService{uc: uc}
}

// ListEvents implements proto AuditEventService/ListEvents.
func (s *AuditEventService) ListEvents(ctx context.Context, req *v1.ListEventsRequest) (*v1.ListEventsResponse, error) {
	filter := biz.EventFilter{
		Module: req.GetModule(), ObjectType: req.GetObjectType(), ObjectID: req.GetObjectId(), Scope: req.GetScope(),
		Action: req.GetAction(), Operator: req.GetOperator(), OperatorID: req.GetOperatorId(), Keyword: req.GetKeyword(),
		RequestID: req.GetRequestId(),
	}
	if req.StartTime != nil {
		t := req.StartTime.AsTime()
		filter.StartTime = &t
	}
	if req.EndTime != nil {
		t := req.EndTime.AsTime()
		filter.EndTime = &t
	}
	events, total, err := s.uc.List(ctx, filter, req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListEventsResponse{Items: make([]*v1.Event, 0, len(events)), Total: total}
	for _, e := range events {
		resp.Items = append(resp.Items, &v1.Event{
			Id: e.ID, Module: e.Module, ObjectType: e.ObjectType, ObjectId: e.ObjectID, ObjectName: e.ObjectName,
			Scope: e.Scope, Action: e.Action, Summary: e.Summary, Detail: detailStruct(e.Detail),
			OperatorId: e.OperatorID, OperatorName: e.OperatorName, ClientIp: e.ClientIP, RequestId: e.RequestID,
			CreateTime: timestamppb.New(e.CreateTime),
		})
	}
	return resp, nil
}

// detailStruct 把明细的 JSON 对象文本转成 Struct；解不出来（不应出现：写入口只落 JSON 对象）给空对象，
// 不让一行坏数据拖垮整页。
func detailStruct(raw string) *structpb.Struct {
	out := &structpb.Struct{}
	if raw == "" {
		return out
	}
	if err := protojson.Unmarshal([]byte(raw), out); err != nil {
		return &structpb.Struct{}
	}
	return out
}

// ListModules implements proto AuditEventService/ListModules.
func (s *AuditEventService) ListModules(_ context.Context, _ *v1.ListModulesRequest) (*v1.ListModulesResponse, error) {
	modules := s.uc.Modules()
	resp := &v1.ListModulesResponse{Items: make([]*v1.Module, 0, len(modules))}
	for _, m := range modules {
		item := &v1.Module{Code: m.Code(), Name: m.Name()}
		for _, o := range m.Objects() {
			item.Objects = append(item.Objects, &v1.ModuleObject{Type: o.Type, Name: o.Name})
		}
		for _, a := range m.Actions() {
			item.Actions = append(item.Actions, &v1.ModuleAction{Code: a.Code, Name: a.Name})
		}
		resp.Items = append(resp.Items, item)
	}
	return resp, nil
}
