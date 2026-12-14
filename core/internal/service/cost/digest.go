package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/cost/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// DigestService 实现 CostDigestServiceHTTPServer（定期成本报告）。
type DigestService struct {
	uc *biz.DigestUsecase
}

var _ v1.CostDigestServiceHTTPServer = (*DigestService)(nil)

// NewDigestService new a DigestService.
func NewDigestService(uc *biz.DigestUsecase) *DigestService { return &DigestService{uc: uc} }

func toPlan(spec *v1.CostReportPlanSpec) *biz.ReportPlan {
	return &biz.ReportPlan{
		Name: spec.GetName(), Period: spec.GetPeriod(), ScopeKind: spec.GetScopeKind(), ScopeID: spec.GetScopeId(),
		Currency: spec.GetCurrency(), Recipients: append([]string(nil), spec.GetRecipientIds()...), Enabled: spec.GetEnabled(),
		Description: spec.GetDescription(),
	}
}

func toProtoPlan(p *biz.ReportPlan) *v1.CostReportPlan {
	return &v1.CostReportPlan{
		Id: p.ID,
		Spec: &v1.CostReportPlanSpec{
			Name: p.Name, Period: p.Period, ScopeKind: p.ScopeKind, ScopeId: p.ScopeID, Currency: p.Currency,
			RecipientIds: p.Recipients, Enabled: p.Enabled, Description: p.Description,
		},
		ScopeName: p.ScopeName, LastPeriod: biz.FormatDay(p.LastPeriod), LastSendTime: protoTime(p.LastSendTime),
		NextPeriod: biz.FormatDay(p.NextPeriod), NextSendDay: biz.FormatDay(p.NextSendDay),
		Version: p.Version, UpdateTime: timestamppb.New(p.UpdateTime),
	}
}

// ListCostReportPlans 全部计划。
func (s *DigestService) ListCostReportPlans(ctx context.Context, _ *v1.ListCostReportPlansRequest) (*v1.ListCostReportPlansResponse, error) {
	list, err := s.uc.List(ctx)
	if err != nil {
		return nil, err
	}
	out := &v1.ListCostReportPlansResponse{Items: make([]*v1.CostReportPlan, 0, len(list))}
	for _, p := range list {
		out.Items = append(out.Items, toProtoPlan(p))
	}
	return out, nil
}

// CreateCostReportPlan 新建计划。
func (s *DigestService) CreateCostReportPlan(ctx context.Context, req *v1.CreateCostReportPlanRequest) (*v1.CreateCostReportPlanResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	p, err := s.uc.Create(ctx, userID, toPlan(req.GetSpec()))
	if err != nil {
		return nil, err
	}
	return &v1.CreateCostReportPlanResponse{Plan: toProtoPlan(p)}, nil
}

// UpdateCostReportPlan 修改计划。
func (s *DigestService) UpdateCostReportPlan(ctx context.Context, req *v1.UpdateCostReportPlanRequest) (*v1.UpdateCostReportPlanResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	in := toPlan(req.GetSpec())
	in.ID, in.Version = req.GetId(), req.GetVersion()
	p, err := s.uc.Update(ctx, userID, in)
	if err != nil {
		return nil, err
	}
	return &v1.UpdateCostReportPlanResponse{Plan: toProtoPlan(p)}, nil
}

// DeleteCostReportPlan 删除计划。
func (s *DigestService) DeleteCostReportPlan(ctx context.Context, req *v1.DeleteCostReportPlanRequest) (*v1.DeleteCostReportPlanResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.Delete(ctx, userID, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteCostReportPlanResponse{}, nil
}

// SendCostReportPlan 立即发一封。
func (s *DigestService) SendCostReportPlan(ctx context.Context, req *v1.SendCostReportPlanRequest) (*v1.SendCostReportPlanResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	period, text, err := s.uc.SendNow(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.SendCostReportPlanResponse{Period: biz.FormatDay(period), PeriodText: text}, nil
}
