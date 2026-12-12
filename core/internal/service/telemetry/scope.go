package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/telemetry/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
	"github.com/lanyulei/reborn/backend/kit/paging"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// ScopeService 实现 TelemetryScopeServiceHTTPServer（数据范围规则）。负责范围：管理面。
// 只做身份提取（callerOf）、参数编排与 proto ↔ 领域模型转换，业务规则全部在 biz。
type ScopeService struct {
	uc *biz.ScopeRuleUsecase
}

var _ v1.TelemetryScopeServiceHTTPServer = (*ScopeService)(nil)

// NewScopeService new a ScopeService.
func NewScopeService(uc *biz.ScopeRuleUsecase) *ScopeService {
	return &ScopeService{uc: uc}
}

func toScopeRule(id string, spec *v1.ScopeRuleSpec) *biz.ScopeRule {
	rule := &biz.ScopeRule{
		ID: id, RoleID: spec.GetRoleId(), DatasourceID: spec.GetDatasourceId(), Description: spec.GetDescription(), Enabled: spec.GetEnabled(),
		Conditions: make([]tc.Cond, 0, len(spec.GetConditions())),
	}
	for _, c := range spec.GetConditions() {
		rule.Conditions = append(rule.Conditions, tc.Cond{Field: c.GetField(), Values: c.GetValues()})
	}
	return rule
}

func toProtoScopeRule(r *biz.ScopeRule) *v1.ScopeRule {
	spec := &v1.ScopeRuleSpec{
		RoleId: r.RoleID, Description: r.Description, Enabled: r.Enabled,
		Conditions: make([]*v1.ScopeCond, 0, len(r.Conditions)),
	}
	if r.DatasourceID != "" {
		spec.DatasourceId = &r.DatasourceID
	}
	for _, c := range r.Conditions {
		spec.Conditions = append(spec.Conditions, &v1.ScopeCond{Field: c.Field, Values: c.Values})
	}
	return &v1.ScopeRule{
		Id: r.ID, Spec: spec, RoleName: r.RoleName, DatasourceName: r.DatasourceName,
		CreateTime: timestamppb.New(r.CreateTime), UpdateTime: timestamppb.New(r.UpdateTime),
		UpdateUserId: r.UpdateUser, UpdateUserName: r.UpdateUserName, Version: r.Version,
	}
}

// pageOf 取一页（规则类的表很小，用例一次读全，这里按请求的页码切）。
func pageOf[T any](items []T, page, pageSize int64) []T {
	page, pageSize = paging.Normalize(page, pageSize)
	start := (page - 1) * pageSize
	if start >= int64(len(items)) {
		return nil
	}
	return items[start:min(start+pageSize, int64(len(items)))]
}

// ListScopeRules implements proto TelemetryScopeService/ListScopeRules.
func (s *ScopeService) ListScopeRules(ctx context.Context, req *v1.ListScopeRulesRequest) (*v1.ListScopeRulesResponse, error) {
	items, err := s.uc.List(ctx, biz.ScopeRuleFilter{RoleID: req.RoleId, DatasourceID: req.DatasourceId, Enabled: req.Enabled})
	if err != nil {
		return nil, err
	}
	resp := &v1.ListScopeRulesResponse{Total: int64(len(items))}
	for _, r := range pageOf(items, req.GetPage(), int64(req.GetPageSize())) {
		resp.Items = append(resp.Items, toProtoScopeRule(r))
	}
	return resp, nil
}

// CreateScopeRule implements proto TelemetryScopeService/CreateScopeRule.
func (s *ScopeService) CreateScopeRule(ctx context.Context, req *v1.CreateScopeRuleRequest) (*v1.CreateScopeRuleResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	rule, err := s.uc.Create(ctx, caller, toScopeRule("", req.GetSpec()))
	if err != nil {
		return nil, err
	}
	return &v1.CreateScopeRuleResponse{Rule: toProtoScopeRule(rule)}, nil
}

// UpdateScopeRule implements proto TelemetryScopeService/UpdateScopeRule.
func (s *ScopeService) UpdateScopeRule(ctx context.Context, req *v1.UpdateScopeRuleRequest) (*v1.UpdateScopeRuleResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	in := toScopeRule(req.GetId(), req.GetSpec())
	in.Version = req.GetVersion()
	rule, err := s.uc.Update(ctx, caller, in)
	if err != nil {
		return nil, err
	}
	return &v1.UpdateScopeRuleResponse{Rule: toProtoScopeRule(rule)}, nil
}

// DeleteScopeRule implements proto TelemetryScopeService/DeleteScopeRule.
func (s *ScopeService) DeleteScopeRule(ctx context.Context, req *v1.DeleteScopeRuleRequest) (*v1.DeleteScopeRuleResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.Delete(ctx, caller, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteScopeRuleResponse{}, nil
}
