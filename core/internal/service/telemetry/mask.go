package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/telemetry/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// MaskService 实现 TelemetryMaskServiceHTTPServer（脱敏规则）。负责范围：管理面。
// 只做身份提取（callerOf）、参数编排与 proto ↔ 领域模型转换，业务规则全部在 biz。
type MaskService struct {
	uc *biz.MaskUsecase
}

var _ v1.TelemetryMaskServiceHTTPServer = (*MaskService)(nil)

// NewMaskService new a MaskService.
func NewMaskService(uc *biz.MaskUsecase) *MaskService {
	return &MaskService{uc: uc}
}

func toMaskRule(id string, spec *v1.MaskRuleSpec) *biz.MaskRule {
	return &biz.MaskRule{MaskRule: tc.MaskRule{
		ID: id, Name: spec.GetName(), Pattern: spec.GetPattern(), Mode: spec.GetMode(), KeepHead: spec.GetKeepHead(), KeepTail: spec.GetKeepTail(),
		DatasourceIDs: spec.GetDatasourceIds(), Fields: spec.GetFields(), Enabled: spec.GetEnabled(),
	}}
}

func toProtoMaskRule(r *biz.MaskRule) *v1.MaskRule {
	return &v1.MaskRule{
		Id: r.ID,
		Spec: &v1.MaskRuleSpec{
			Name: r.Name, Pattern: r.Pattern, Mode: r.Mode, KeepHead: r.KeepHead, KeepTail: r.KeepTail,
			DatasourceIds: r.DatasourceIDs, Fields: r.Fields, Enabled: r.Enabled,
		},
		Builtin: r.Builtin, CreateTime: timestamppb.New(r.CreateTime), UpdateTime: timestamppb.New(r.UpdateTime),
		UpdateUserId: r.UpdateUser, UpdateUserName: r.UpdateUserName, Version: r.Version,
	}
}

// ListMaskRules implements proto TelemetryMaskService/ListMaskRules.
func (s *MaskService) ListMaskRules(ctx context.Context, _ *v1.ListMaskRulesRequest) (*v1.ListMaskRulesResponse, error) {
	items, err := s.uc.List(ctx)
	if err != nil {
		return nil, err
	}
	resp := &v1.ListMaskRulesResponse{Items: make([]*v1.MaskRule, 0, len(items))}
	for _, r := range items {
		resp.Items = append(resp.Items, toProtoMaskRule(r))
	}
	return resp, nil
}

// CreateMaskRule implements proto TelemetryMaskService/CreateMaskRule.
func (s *MaskService) CreateMaskRule(ctx context.Context, req *v1.CreateMaskRuleRequest) (*v1.CreateMaskRuleResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	rule, err := s.uc.Create(ctx, caller, toMaskRule("", req.GetSpec()))
	if err != nil {
		return nil, err
	}
	return &v1.CreateMaskRuleResponse{Rule: toProtoMaskRule(rule)}, nil
}

// UpdateMaskRule implements proto TelemetryMaskService/UpdateMaskRule.
func (s *MaskService) UpdateMaskRule(ctx context.Context, req *v1.UpdateMaskRuleRequest) (*v1.UpdateMaskRuleResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	in := toMaskRule(req.GetId(), req.GetSpec())
	in.Version = req.GetVersion()
	rule, err := s.uc.Update(ctx, caller, in)
	if err != nil {
		return nil, err
	}
	return &v1.UpdateMaskRuleResponse{Rule: toProtoMaskRule(rule)}, nil
}

// DeleteMaskRule implements proto TelemetryMaskService/DeleteMaskRule.
func (s *MaskService) DeleteMaskRule(ctx context.Context, req *v1.DeleteMaskRuleRequest) (*v1.DeleteMaskRuleResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.Delete(ctx, caller, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteMaskRuleResponse{}, nil
}

// TestMaskRule implements proto TelemetryMaskService/TestMaskRule.
func (s *MaskService) TestMaskRule(ctx context.Context, req *v1.TestMaskRuleRequest) (*v1.TestMaskRuleResponse, error) {
	masked, matches, err := s.uc.Test(ctx, tc.MaskRule{
		Pattern: req.GetPattern(), Mode: req.GetMode(), KeepHead: req.GetKeepHead(), KeepTail: req.GetKeepTail(), Enabled: true,
	}, req.GetSample())
	if err != nil {
		return nil, err
	}
	return &v1.TestMaskRuleResponse{Masked: masked, Matches: int32(min(matches, 1<<30))}, nil //nolint:gosec // 已夹紧到 int32 范围内
}

// CheckUnmask implements proto TelemetryMaskService/CheckUnmask：权限标记接口——「查看未脱敏内容」这项按钮权限的载体，
// 真正的判定在查询网关里（biz.Permissions）；调用它本身没有任何效果。
func (s *MaskService) CheckUnmask(context.Context, *v1.CheckUnmaskRequest) (*v1.CheckUnmaskResponse, error) {
	return &v1.CheckUnmaskResponse{}, nil
}
