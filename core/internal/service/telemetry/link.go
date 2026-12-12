package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/telemetry/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// LinkService 实现 TelemetryLinkServiceHTTPServer（关联规则与关联解析）。负责范围：管理面。
// 只做身份提取（callerOf）、参数编排与 proto ↔ 领域模型转换，业务规则全部在 biz。
type LinkService struct {
	uc *biz.LinkUsecase
}

var _ v1.TelemetryLinkServiceHTTPServer = (*LinkService)(nil)

// NewLinkService new a LinkService.
func NewLinkService(uc *biz.LinkUsecase) *LinkService {
	return &LinkService{uc: uc}
}

func toLinkRule(id string, spec *v1.LinkRuleSpec) *biz.LinkRule {
	rule := &biz.LinkRule{
		ID: id, Name: spec.GetName(), Signal: spec.GetSignal(), Priority: spec.GetPriority(), DatasourceID: spec.GetDatasourceId(),
		FieldMap: spec.GetFieldMap(), Enabled: spec.GetEnabled(), Match: make([]tc.LinkMatch, 0, len(spec.GetMatch())),
	}
	for _, m := range spec.GetMatch() {
		rule.Match = append(rule.Match, tc.LinkMatch{Key: m.GetKey(), Values: m.GetValues()})
	}
	return rule
}

func toProtoLinkRule(r *biz.LinkRule) *v1.LinkRule {
	spec := &v1.LinkRuleSpec{
		Name: r.Name, Signal: r.Signal, Priority: r.Priority, DatasourceId: r.DatasourceID, FieldMap: r.FieldMap, Enabled: r.Enabled,
		Match: make([]*v1.LinkMatch, 0, len(r.Match)),
	}
	for _, m := range r.Match {
		spec.Match = append(spec.Match, &v1.LinkMatch{Key: m.Key, Values: m.Values})
	}
	return &v1.LinkRule{
		Id: r.ID, Spec: spec, DatasourceName: r.DatasourceName, DatasourceKind: r.DatasourceKind,
		CreateTime: timestamppb.New(r.CreateTime), UpdateTime: timestamppb.New(r.UpdateTime),
		UpdateUserId: r.UpdateUser, UpdateUserName: r.UpdateUserName, Version: r.Version,
	}
}

// ListLinkRules implements proto TelemetryLinkService/ListLinkRules.
func (s *LinkService) ListLinkRules(ctx context.Context, req *v1.ListLinkRulesRequest) (*v1.ListLinkRulesResponse, error) {
	items, err := s.uc.List(ctx, req.GetSignal())
	if err != nil {
		return nil, err
	}
	resp := &v1.ListLinkRulesResponse{Items: make([]*v1.LinkRule, 0, len(items))}
	for _, r := range items {
		resp.Items = append(resp.Items, toProtoLinkRule(r))
	}
	return resp, nil
}

// CreateLinkRule implements proto TelemetryLinkService/CreateLinkRule.
func (s *LinkService) CreateLinkRule(ctx context.Context, req *v1.CreateLinkRuleRequest) (*v1.CreateLinkRuleResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	rule, err := s.uc.Create(ctx, caller, toLinkRule("", req.GetSpec()))
	if err != nil {
		return nil, err
	}
	return &v1.CreateLinkRuleResponse{Rule: toProtoLinkRule(rule)}, nil
}

// UpdateLinkRule implements proto TelemetryLinkService/UpdateLinkRule.
func (s *LinkService) UpdateLinkRule(ctx context.Context, req *v1.UpdateLinkRuleRequest) (*v1.UpdateLinkRuleResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	in := toLinkRule(req.GetId(), req.GetSpec())
	in.Version = req.GetVersion()
	rule, err := s.uc.Update(ctx, caller, in)
	if err != nil {
		return nil, err
	}
	return &v1.UpdateLinkRuleResponse{Rule: toProtoLinkRule(rule)}, nil
}

// DeleteLinkRule implements proto TelemetryLinkService/DeleteLinkRule.
func (s *LinkService) DeleteLinkRule(ctx context.Context, req *v1.DeleteLinkRuleRequest) (*v1.DeleteLinkRuleResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.Delete(ctx, caller, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteLinkRuleResponse{}, nil
}

// ResolveTelemetryLink implements proto TelemetryLinkService/ResolveTelemetryLink.
func (s *LinkService) ResolveTelemetryLink(ctx context.Context, req *v1.ResolveTelemetryLinkRequest) (*v1.ResolveTelemetryLinkResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	res, err := s.uc.Resolve(ctx, caller, biz.LinkRequest{
		Signal: req.GetSignal(), Context: req.GetContext(), TraceID: req.GetTraceId(), FromMs: req.GetFromMs(), ToMs: req.GetToMs(),
	})
	if err != nil {
		return nil, err
	}
	resp := &v1.ResolveTelemetryLinkResponse{
		Matched: res.Matched, DatasourceId: res.DatasourceID, Kind: res.Kind, ExternalUrl: res.ExternalURL,
		Filters: make([]*v1.LogFilter, 0, len(res.Filters)),
	}
	for _, f := range res.Filters {
		resp.Filters = append(resp.Filters, &v1.LogFilter{Field: f.Field, Op: f.Op, Values: f.Values})
	}
	return resp, nil
}
