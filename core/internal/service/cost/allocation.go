package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/cost/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// AllocationService 实现 CostAllocationServiceHTTPServer（分摊规则）。
type AllocationService struct {
	uc      *biz.AllocUsecase
	periods *biz.PeriodUsecase
}

var _ v1.CostAllocationServiceHTTPServer = (*AllocationService)(nil)

// NewAllocationService new an AllocationService.
func NewAllocationService(uc *biz.AllocUsecase, periods *biz.PeriodUsecase) *AllocationService {
	return &AllocationService{uc: uc, periods: periods}
}

func toConditions(in []*v1.CostAllocCondition) []biz.Condition {
	out := make([]biz.Condition, 0, len(in))
	for _, c := range in {
		out = append(out, biz.Condition{Field: c.GetField(), Key: c.GetKey(), Op: c.GetOp(), Values: append([]string(nil), c.GetValues()...)})
	}
	return out
}

func toRule(spec *v1.CostAllocRuleSpec) *biz.AllocRule {
	shares := make([]biz.Share, 0, len(spec.GetShares()))
	for _, sh := range spec.GetShares() {
		shares = append(shares, biz.Share{DeptID: sh.GetDeptId(), Weight: sh.GetWeight()})
	}
	return &biz.AllocRule{
		Name: spec.GetName(), Priority: spec.GetPriority(), Enabled: spec.GetEnabled(), Conditions: toConditions(spec.GetConditions()),
		DeptID: spec.GetDeptId(), ShareMode: spec.GetShareMode(), Shares: shares, Description: spec.GetDescription(),
	}
}

func toProtoRule(r *biz.AllocRule) *v1.CostAllocRule {
	conds := make([]*v1.CostAllocCondition, 0, len(r.Conditions))
	for _, c := range r.Conditions {
		conds = append(conds, &v1.CostAllocCondition{Field: c.Field, Key: c.Key, Op: c.Op, Values: c.Values})
	}
	shares := make([]*v1.CostAllocShare, 0, len(r.Shares))
	for _, sh := range r.Shares {
		shares = append(shares, &v1.CostAllocShare{DeptId: sh.DeptID, Weight: sh.Weight, DeptName: sh.DeptName})
	}
	return &v1.CostAllocRule{
		Id: r.ID,
		Spec: &v1.CostAllocRuleSpec{
			Name: r.Name, Priority: r.Priority, Enabled: r.Enabled, Conditions: conds, DeptId: r.DeptID, ShareMode: r.ShareMode, Shares: shares,
			Description: r.Description,
		},
		DeptName: r.DeptName, ResourceCount: r.ResourceCount, Version: r.Version, UpdateTime: timestamppb.New(r.UpdateTime),
	}
}

// ListCostAllocRules 全部规则与规则集的应用进度。
func (s *AllocationService) ListCostAllocRules(ctx context.Context, _ *v1.ListCostAllocRulesRequest) (*v1.ListCostAllocRulesResponse, error) {
	rules, state, err := s.uc.List(ctx)
	if err != nil {
		return nil, err
	}
	out := &v1.ListCostAllocRulesResponse{
		Items: make([]*v1.CostAllocRule, 0, len(rules)), Applying: state.Version != state.AppliedVersion,
		AppliedTime: protoTime(state.AppliedTime), UnallocatedResources: state.Unallocated,
	}
	for _, r := range rules {
		out.Items = append(out.Items, toProtoRule(r))
	}
	return out, nil
}

// CreateCostAllocRule 新建规则。
func (s *AllocationService) CreateCostAllocRule(ctx context.Context, req *v1.CreateCostAllocRuleRequest) (*v1.CreateCostAllocRuleResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	r, err := s.uc.Create(ctx, userID, toRule(req.GetSpec()))
	if err != nil {
		return nil, err
	}
	return &v1.CreateCostAllocRuleResponse{Rule: toProtoRule(r)}, nil
}

// UpdateCostAllocRule 修改规则。
func (s *AllocationService) UpdateCostAllocRule(ctx context.Context, req *v1.UpdateCostAllocRuleRequest) (*v1.UpdateCostAllocRuleResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	in := toRule(req.GetSpec())
	in.ID, in.Version = req.GetId(), req.GetVersion()
	r, err := s.uc.Update(ctx, userID, in)
	if err != nil {
		return nil, err
	}
	return &v1.UpdateCostAllocRuleResponse{Rule: toProtoRule(r)}, nil
}

// DeleteCostAllocRule 删除规则。
func (s *AllocationService) DeleteCostAllocRule(ctx context.Context, req *v1.DeleteCostAllocRuleRequest) (*v1.DeleteCostAllocRuleResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.Delete(ctx, userID, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteCostAllocRuleResponse{}, nil
}

// PreviewCostAllocRule 预览一组条件命中的资源。
func (s *AllocationService) PreviewCostAllocRule(ctx context.Context, req *v1.PreviewCostAllocRuleRequest) (*v1.PreviewCostAllocRuleResponse, error) {
	p, err := s.uc.Preview(ctx, toConditions(req.GetConditions()))
	if err != nil {
		return nil, err
	}
	return &v1.PreviewCostAllocRuleResponse{Resources: p.Matched, Scanned: p.Scanned, Truncated: p.Truncated, Samples: p.Samples}, nil
}

// ListCostPeriods 最近的账期与锁定状态。
func (s *AllocationService) ListCostPeriods(ctx context.Context, _ *v1.ListCostPeriodsRequest) (*v1.ListCostPeriodsResponse, error) {
	list, err := s.periods.List(ctx)
	if err != nil {
		return nil, err
	}
	out := &v1.ListCostPeriodsResponse{Applying: list.Applying, LockedCount: list.LockedCount, Items: make([]*v1.CostPeriod, 0, len(list.Items))}
	for _, p := range list.Items {
		item := &v1.CostPeriod{
			Month: biz.FormatMonth(p.Month), Locked: p.Locked, LockTime: protoTime(p.LockTime), Note: p.Note,
			MissingDays: p.MissingDays, MismatchAccounts: p.MismatchAccounts, PendingTasks: p.PendingTasks,
			Totals: make([]*v1.CostPeriodTotal, 0, len(p.Totals)),
		}
		for _, t := range p.Totals {
			item.Totals = append(item.Totals, &v1.CostPeriodTotal{Currency: t.Currency, BilledCost: t.Billed.String(), Unallocated: t.Unallocated.String()})
		}
		out.Items = append(out.Items, item)
	}
	return out, nil
}

// LockCostPeriod 锁定一个已经结束的月份。
func (s *AllocationService) LockCostPeriod(ctx context.Context, req *v1.LockCostPeriodRequest) (*v1.LockCostPeriodResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	month, err := parseMonth(req.GetMonth())
	if err != nil {
		return nil, err
	}
	n, err := s.periods.Lock(ctx, userID, month, req.GetNote())
	if err != nil {
		return nil, err
	}
	return &v1.LockCostPeriodResponse{Resources: n}, nil
}

// UnlockCostPeriod 解锁一个月份。
func (s *AllocationService) UnlockCostPeriod(ctx context.Context, req *v1.UnlockCostPeriodRequest) (*v1.UnlockCostPeriodResponse, error) {
	month, err := parseMonth(req.GetMonth())
	if err != nil {
		return nil, err
	}
	if err := s.periods.Unlock(ctx, month); err != nil {
		return nil, err
	}
	return &v1.UnlockCostPeriodResponse{}, nil
}
