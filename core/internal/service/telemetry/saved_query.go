package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/telemetry/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"

	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// SavedQueryService 实现 TelemetrySavedQueryServiceHTTPServer（保存的查询）。负责范围：管理面。
// 只做身份提取（callerOf）、参数编排与 proto ↔ 领域模型转换，业务规则全部在 biz。
type SavedQueryService struct {
	uc *biz.SavedQueryUsecase
}

var _ v1.TelemetrySavedQueryServiceHTTPServer = (*SavedQueryService)(nil)

// NewSavedQueryService new a SavedQueryService.
func NewSavedQueryService(uc *biz.SavedQueryUsecase) *SavedQueryService {
	return &SavedQueryService{uc: uc}
}

// toSavedQuery proto 的可编辑内容 → 领域模型。query 是 Struct，序列化成 JSON 对象交给用例校验大小。
func toSavedQuery(id string, spec *v1.SavedQuerySpec) (*biz.SavedQuery, error) {
	q := &biz.SavedQuery{ID: id, Name: spec.GetName(), Signal: spec.GetSignal(), Shared: spec.GetShared(), DatasourceID: spec.GetDatasourceId()}
	if spec.GetQuery() != nil {
		raw, err := spec.GetQuery().MarshalJSON()
		if err != nil {
			return nil, biz.Detail(biz.ErrInvalidArgument, "query must be a JSON object")
		}
		q.Query = raw
	}
	return q, nil
}

func toProtoSavedQuery(q *biz.SavedQuery) (*v1.SavedQuery, error) {
	query := &structpb.Struct{}
	if len(q.Query) > 0 {
		if err := query.UnmarshalJSON(q.Query); err != nil {
			return nil, err
		}
	}
	spec := &v1.SavedQuerySpec{Name: q.Name, Signal: q.Signal, Shared: q.Shared, Query: query}
	if q.DatasourceID != "" {
		spec.DatasourceId = &q.DatasourceID
	}
	return &v1.SavedQuery{
		Id: q.ID, Spec: spec, OwnerId: q.OwnerID, OwnerName: q.OwnerName, DatasourceName: q.DatasourceName, Editable: q.Editable,
		CreateTime: timestamppb.New(q.CreateTime), UpdateTime: timestamppb.New(q.UpdateTime),
	}, nil
}

// ListSavedQueries implements proto TelemetrySavedQueryService/ListSavedQueries.
func (s *SavedQueryService) ListSavedQueries(ctx context.Context, req *v1.ListSavedQueriesRequest) (*v1.ListSavedQueriesResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	items, err := s.uc.List(ctx, caller, req.GetSignal())
	if err != nil {
		return nil, err
	}
	resp := &v1.ListSavedQueriesResponse{Items: make([]*v1.SavedQuery, 0, len(items))}
	for _, q := range items {
		item, err := toProtoSavedQuery(q)
		if err != nil {
			return nil, err
		}
		resp.Items = append(resp.Items, item)
	}
	return resp, nil
}

// CreateSavedQuery implements proto TelemetrySavedQueryService/CreateSavedQuery.
func (s *SavedQueryService) CreateSavedQuery(ctx context.Context, req *v1.CreateSavedQueryRequest) (*v1.CreateSavedQueryResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	in, err := toSavedQuery("", req.GetSpec())
	if err != nil {
		return nil, err
	}
	q, err := s.uc.Create(ctx, caller, in)
	if err != nil {
		return nil, err
	}
	out, err := toProtoSavedQuery(q)
	if err != nil {
		return nil, err
	}
	return &v1.CreateSavedQueryResponse{Query: out}, nil
}

// UpdateSavedQuery implements proto TelemetrySavedQueryService/UpdateSavedQuery.
func (s *SavedQueryService) UpdateSavedQuery(ctx context.Context, req *v1.UpdateSavedQueryRequest) (*v1.UpdateSavedQueryResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	in, err := toSavedQuery(req.GetId(), req.GetSpec())
	if err != nil {
		return nil, err
	}
	q, err := s.uc.Update(ctx, caller, in)
	if err != nil {
		return nil, err
	}
	out, err := toProtoSavedQuery(q)
	if err != nil {
		return nil, err
	}
	return &v1.UpdateSavedQueryResponse{Query: out}, nil
}

// DeleteSavedQuery implements proto TelemetrySavedQueryService/DeleteSavedQuery.
func (s *SavedQueryService) DeleteSavedQuery(ctx context.Context, req *v1.DeleteSavedQueryRequest) (*v1.DeleteSavedQueryResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.Delete(ctx, caller, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteSavedQueryResponse{}, nil
}
