package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/cost/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// BudgetService 实现 CostBudgetServiceHTTPServer（月度预算）。
type BudgetService struct {
	uc *biz.BudgetUsecase
}

var _ v1.CostBudgetServiceHTTPServer = (*BudgetService)(nil)

// NewBudgetService new a BudgetService.
func NewBudgetService(uc *biz.BudgetUsecase) *BudgetService { return &BudgetService{uc: uc} }

func toBudget(spec *v1.CostBudgetSpec) (*biz.Budget, error) {
	amount, err := biz.ParseAmount(spec.GetAmount())
	if err != nil {
		return nil, biz.Detail(biz.ErrInvalidArgument, "amount is not a valid amount")
	}
	return &biz.Budget{
		Name: spec.GetName(), ScopeKind: spec.GetScopeKind(), ScopeID: spec.GetScopeId(), Period: spec.GetPeriod(), Currency: spec.GetCurrency(), Amount: amount,
		Thresholds: append([]int32(nil), spec.GetThresholds()...), Forecast: spec.GetForecast(),
		NotifyUserIDs: append([]string(nil), spec.GetNotifyUserIds()...), Enabled: spec.GetEnabled(), Description: spec.GetDescription(),
	}, nil
}

func toProtoBudget(b *biz.Budget) *v1.CostBudget {
	return &v1.CostBudget{
		Id: b.ID,
		Spec: &v1.CostBudgetSpec{
			Name: b.Name, ScopeKind: b.ScopeKind, ScopeId: b.ScopeID, Period: b.Period, Currency: b.Currency, Amount: b.Amount.String(),
			Thresholds: b.Thresholds, Forecast: b.Forecast, NotifyUserIds: b.NotifyUserIDs, Enabled: b.Enabled, Description: b.Description,
		},
		ScopeName: b.ScopeName, Month: biz.FormatMonth(b.Month), PeriodStart: biz.FormatDay(b.Month), PeriodEnd: biz.FormatDay(b.PeriodEnd), DataDay: biz.FormatDay(b.DataDay),
		Spent: b.Spent.String(), Forecast: b.ForecastValue.String(), Version: b.Version, UpdateTime: timestamppb.New(b.UpdateTime),
	}
}

// ListCostBudgets 全部预算及当月进度。
func (s *BudgetService) ListCostBudgets(ctx context.Context, _ *v1.ListCostBudgetsRequest) (*v1.ListCostBudgetsResponse, error) {
	list, err := s.uc.List(ctx)
	if err != nil {
		return nil, err
	}
	out := &v1.ListCostBudgetsResponse{Items: make([]*v1.CostBudget, 0, len(list))}
	for _, b := range list {
		out.Items = append(out.Items, toProtoBudget(b))
	}
	return out, nil
}

// CreateCostBudget 新建预算。
func (s *BudgetService) CreateCostBudget(ctx context.Context, req *v1.CreateCostBudgetRequest) (*v1.CreateCostBudgetResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	in, err := toBudget(req.GetSpec())
	if err != nil {
		return nil, err
	}
	b, err := s.uc.Create(ctx, userID, in)
	if err != nil {
		return nil, err
	}
	return &v1.CreateCostBudgetResponse{Budget: toProtoBudget(b)}, nil
}

// UpdateCostBudget 修改预算。
func (s *BudgetService) UpdateCostBudget(ctx context.Context, req *v1.UpdateCostBudgetRequest) (*v1.UpdateCostBudgetResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	in, err := toBudget(req.GetSpec())
	if err != nil {
		return nil, err
	}
	in.ID, in.Version = req.GetId(), req.GetVersion()
	b, err := s.uc.Update(ctx, userID, in)
	if err != nil {
		return nil, err
	}
	return &v1.UpdateCostBudgetResponse{Budget: toProtoBudget(b)}, nil
}

// DeleteCostBudget 删除预算。
func (s *BudgetService) DeleteCostBudget(ctx context.Context, req *v1.DeleteCostBudgetRequest) (*v1.DeleteCostBudgetResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.Delete(ctx, userID, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteCostBudgetResponse{}, nil
}
