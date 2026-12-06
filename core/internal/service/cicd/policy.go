package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// PolicyService 实现 CicdPolicyServiceHTTPServer（策略 / 豁免 / 命中 / 统计）。
type PolicyService struct {
	uc *biz.PolicyUsecase
}

// NewPolicyService new a PolicyService.
func NewPolicyService(uc *biz.PolicyUsecase) *PolicyService { return &PolicyService{uc: uc} }

func toPolicyInput(spec *v1.CicdPolicySpec) biz.PolicyInput {
	return biz.PolicyInput{
		Name: spec.GetName(), Kind: spec.GetKind(), Scope: spec.GetScope(), ProjectID: spec.GetProjectId(), EnvClass: spec.GetEnvClass(),
		Params: structMap(spec.GetParams()), Mode: spec.GetMode(), Enabled: spec.GetEnabled(), Description: spec.GetDescription(),
	}
}

func toProtoPolicy(p *biz.Policy) *v1.CicdPolicy {
	return &v1.CicdPolicy{
		Id: p.ID,
		Spec: &v1.CicdPolicySpec{
			Name: p.Name, Kind: p.Kind, Scope: p.Scope, ProjectId: p.ProjectID, EnvClass: p.EnvClass, Params: jsonStruct(p.Params),
			Mode: p.Mode, Enabled: p.Enabled, Description: p.Description,
		},
		ProjectName: p.ProjectName, Blocked_30D: p.Blocked30d, Audited_30D: p.Audited30d, Exempted_30D: p.Exempted30d, ActiveExemptions: p.ActiveExemptions,
		Version: p.Version, CreateTime: timestamppb.New(p.CreateTime), UpdateTime: timestamppb.New(p.UpdateTime), UpdateUserId: p.UpdateUser, UpdateUserName: p.UpdateUserName,
	}
}

func toProtoExemption(e *biz.PolicyExemption, active bool) *v1.CicdPolicyExemption {
	return &v1.CicdPolicyExemption{
		Id: e.ID,
		Spec: &v1.CicdPolicyExemptionSpec{
			PolicyId: e.PolicyID, ProjectId: e.ProjectID, AppId: e.AppID, PipelineId: e.PipelineID, Reason: e.Reason, ExpireTime: timestamppb.New(e.ExpireTime),
		},
		PolicyName: e.PolicyName, PolicyKind: e.PolicyKind, ProjectName: e.ProjectName, AppName: e.AppName, PipelineName: e.PipelineName,
		Revoked: e.Revoked, Active: active, CreateUserId: e.CreateUser, CreateUserName: e.CreateUserName, CreateTime: timestamppb.New(e.CreateTime),
		RevokeUserId: e.RevokeUser, RevokeUserName: e.RevokeUserName, RevokeTime: protoTime(e.RevokeTime),
	}
}

func toProtoHit(h *biz.PolicyHit) *v1.CicdPolicyHit {
	return &v1.CicdPolicyHit{
		Id: h.ID, PolicyId: h.PolicyID, PolicyName: h.PolicyName, ProjectId: h.ProjectID, ProjectName: h.ProjectName, AppId: h.AppID, AppName: h.AppName,
		PipelineId: h.PipelineID, PipelineName: h.PipelineName, RunId: h.RunID, ReleaseId: h.ReleaseID, Result: h.Result, Message: h.Message,
		ActorId: h.Actor, ActorName: h.ActorName, CreateTime: timestamppb.New(h.CreateTime),
	}
}

// ListCicdPolicies implements proto CicdPolicyService/ListCicdPolicies.
func (s *PolicyService) ListCicdPolicies(ctx context.Context, req *v1.ListCicdPoliciesRequest) (*v1.ListCicdPoliciesResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	filter := biz.PolicyFilter{Kind: req.GetKind(), Scope: req.GetScope(), ProjectID: req.GetProjectId(), Keyword: req.GetKeyword(), Enabled: req.Enabled}
	items, total, err := s.uc.List(ctx, userID, filter, req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListCicdPoliciesResponse{Items: make([]*v1.CicdPolicy, 0, len(items)), Total: total}
	for _, p := range items {
		resp.Items = append(resp.Items, toProtoPolicy(p))
	}
	return resp, nil
}

// GetCicdPolicy implements proto CicdPolicyService/GetCicdPolicy.
func (s *PolicyService) GetCicdPolicy(ctx context.Context, req *v1.GetCicdPolicyRequest) (*v1.GetCicdPolicyResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	p, err := s.uc.Get(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.GetCicdPolicyResponse{Policy: toProtoPolicy(p)}, nil
}

// CreateCicdPolicy implements proto CicdPolicyService/CreateCicdPolicy.
func (s *PolicyService) CreateCicdPolicy(ctx context.Context, req *v1.CreateCicdPolicyRequest) (*v1.CreateCicdPolicyResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	p, err := s.uc.Create(ctx, userID, toPolicyInput(req.GetSpec()))
	if err != nil {
		return nil, err
	}
	return &v1.CreateCicdPolicyResponse{Policy: toProtoPolicy(p)}, nil
}

// UpdateCicdPolicy implements proto CicdPolicyService/UpdateCicdPolicy.
func (s *PolicyService) UpdateCicdPolicy(ctx context.Context, req *v1.UpdateCicdPolicyRequest) (*v1.UpdateCicdPolicyResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	p, err := s.uc.Update(ctx, userID, req.GetId(), toPolicyInput(req.GetSpec()), req.GetVersion())
	if err != nil {
		return nil, err
	}
	return &v1.UpdateCicdPolicyResponse{Policy: toProtoPolicy(p)}, nil
}

// DeleteCicdPolicy implements proto CicdPolicyService/DeleteCicdPolicy.
func (s *PolicyService) DeleteCicdPolicy(ctx context.Context, req *v1.DeleteCicdPolicyRequest) (*v1.DeleteCicdPolicyResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.Delete(ctx, userID, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteCicdPolicyResponse{}, nil
}

// ListCicdPolicyHits implements proto CicdPolicyService/ListCicdPolicyHits.
func (s *PolicyService) ListCicdPolicyHits(ctx context.Context, req *v1.ListCicdPolicyHitsRequest) (*v1.ListCicdPolicyHitsResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, total, err := s.uc.ListHits(ctx, userID, req.GetId(), biz.HitFilter{Result: req.GetResult(), ProjectID: req.GetProjectId()}, req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListCicdPolicyHitsResponse{Items: make([]*v1.CicdPolicyHit, 0, len(items)), Total: total}
	for _, h := range items {
		resp.Items = append(resp.Items, toProtoHit(h))
	}
	return resp, nil
}

// ListCicdPolicyExemptions implements proto CicdPolicyService/ListCicdPolicyExemptions.
func (s *PolicyService) ListCicdPolicyExemptions(ctx context.Context, req *v1.ListCicdPolicyExemptionsRequest) (*v1.ListCicdPolicyExemptionsResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	filter := biz.ExemptionFilter{PolicyID: req.GetPolicyId(), ProjectID: req.GetProjectId(), ActiveOnly: req.GetActiveOnly()}
	items, total, err := s.uc.ListExemptions(ctx, userID, filter, req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	now := timeNow()
	resp := &v1.ListCicdPolicyExemptionsResponse{Items: make([]*v1.CicdPolicyExemption, 0, len(items)), Total: total}
	for _, e := range items {
		resp.Items = append(resp.Items, toProtoExemption(e, e.Active(now)))
	}
	return resp, nil
}

// CreateCicdPolicyExemption implements proto CicdPolicyService/CreateCicdPolicyExemption.
func (s *PolicyService) CreateCicdPolicyExemption(ctx context.Context, req *v1.CreateCicdPolicyExemptionRequest) (*v1.CreateCicdPolicyExemptionResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	spec := req.GetSpec()
	e, err := s.uc.CreateExemption(ctx, userID, biz.ExemptionInput{
		PolicyID: spec.GetPolicyId(), ProjectID: spec.GetProjectId(), AppID: spec.GetAppId(), PipelineID: spec.GetPipelineId(),
		Reason: spec.GetReason(), ExpireTime: spec.GetExpireTime().AsTime(),
	})
	if err != nil {
		return nil, err
	}
	return &v1.CreateCicdPolicyExemptionResponse{Exemption: toProtoExemption(e, e.Active(timeNow()))}, nil
}

// RevokeCicdPolicyExemption implements proto CicdPolicyService/RevokeCicdPolicyExemption.
func (s *PolicyService) RevokeCicdPolicyExemption(ctx context.Context, req *v1.RevokeCicdPolicyExemptionRequest) (*v1.RevokeCicdPolicyExemptionResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	e, err := s.uc.RevokeExemption(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.RevokeCicdPolicyExemptionResponse{Exemption: toProtoExemption(e, false)}, nil
}

// GetCicdPolicyStats implements proto CicdPolicyService/GetCicdPolicyStats.
func (s *PolicyService) GetCicdPolicyStats(ctx context.Context, req *v1.GetCicdPolicyStatsRequest) (*v1.GetCicdPolicyStatsResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	st, err := s.uc.Stats(ctx, userID, int(req.GetDays()), req.GetProjectId())
	if err != nil {
		return nil, err
	}
	resp := &v1.GetCicdPolicyStatsResponse{Blocked: st.Blocked, Audited: st.Audited, Exempted: st.Exempted, ActiveExemptions: st.ActiveExemptions, FeatureEnabled: st.FeatureEnabled}
	for _, c := range st.Policies {
		resp.Policies = append(resp.Policies, &v1.CicdPolicyCount{PolicyId: c.PolicyID, PolicyName: c.PolicyName, Kind: c.Kind, Mode: c.Mode, Blocked: c.Blocked, Audited: c.Audited, Exempted: c.Exempted})
	}
	for _, p := range st.Trend {
		resp.Trend = append(resp.Trend, &v1.CicdPolicyTrendPoint{Day: p.Day, Blocked: p.Blocked, Audited: p.Audited, Exempted: p.Exempted})
	}
	return resp, nil
}
