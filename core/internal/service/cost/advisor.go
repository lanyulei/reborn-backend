package service

import (
	"context"
	"strconv"

	v1 "github.com/lanyulei/reborn/backend/core/api/cost/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"
	"github.com/lanyulei/reborn/backend/kit/paging"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// AdvisorService 实现 CostAdvisorServiceHTTPServer（到期与闲置）。
type AdvisorService struct {
	uc *biz.AdvisorUsecase
}

var _ v1.CostAdvisorServiceHTTPServer = (*AdvisorService)(nil)

// NewAdvisorService new an AdvisorService.
func NewAdvisorService(uc *biz.AdvisorUsecase) *AdvisorService { return &AdvisorService{uc: uc} }

func toProtoFinding(f *biz.Finding) *v1.CostFinding {
	out := &v1.CostFinding{
		Id: f.ID, Kind: f.Kind, Status: f.Status, CiId: f.CIID, CiName: f.CIName, ModelCode: f.Model, Provider: f.Provider,
		Region: f.Region, ExternalId: f.ExternalID, Env: f.Env, Owner: f.Owner, State: f.State, ChargeType: f.ChargeType,
		ExpireTime: protoTime(f.ExpireAt), DaysLeft: f.DaysLeft, FirstSeenTime: timestamppb.New(f.FirstSeenTime), IdleDays: f.IdleDays,
		HasCost: f.HasCost, Currency: f.Currency, DeptId: f.DeptID, DeptName: f.DeptName,
		IgnoreReason: f.IgnoreReason, IgnoreTime: protoTime(f.IgnoreTime),
	}
	if f.HasCost {
		out.MonthlyCost = f.MonthlyCost.String()
	}
	if f.UtilPercent != nil {
		out.UtilPercent = strconv.FormatFloat(*f.UtilPercent, 'f', 1, 64)
	}
	return out
}

// ListCostFindings 查询到期或闲置的资源。
func (s *AdvisorService) ListCostFindings(ctx context.Context, req *v1.ListCostFindingsRequest) (*v1.ListCostFindingsResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	page, size := paging.Normalize(req.GetPage(), req.GetPageSize())
	list, total, err := s.uc.List(ctx, userID, req.GetCategory(), req.GetKind(), req.GetStatus(), req.GetKeyword(), req.GetProvider(), page, size)
	if err != nil {
		return nil, err
	}
	out := &v1.ListCostFindingsResponse{Items: make([]*v1.CostFinding, 0, len(list)), Total: total}
	for _, f := range list {
		out.Items = append(out.Items, toProtoFinding(f))
	}
	return out, nil
}

// GetCostFindingSummary 汇总数字。
func (s *AdvisorService) GetCostFindingSummary(ctx context.Context, _ *v1.GetCostFindingSummaryRequest) (*v1.GetCostFindingSummaryResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	sum, err := s.uc.Summary(ctx, userID)
	if err != nil {
		return nil, err
	}
	out := &v1.GetCostFindingSummaryResponse{
		Expiring: sum.Expiring, ExpiringSoon: sum.ExpiringSoon, Expired: sum.Expired, Idle: sum.Idle, Currency: sum.Currency,
		Observing: sum.Observing, Ignored: sum.Ignored, LastScanTime: protoTime(sum.LastScanTime), Restricted: sum.Restricted,
	}
	if sum.Currency != "" {
		out.IdleCost = sum.IdleCost.String()
	}
	for _, kind := range biz.IdleFindingKinds {
		out.IdleKinds = append(out.IdleKinds, &v1.CostIdleKindCount{Kind: kind, Count: sum.IdleKinds[kind]})
	}
	return out, nil
}

// IgnoreCostFinding 忽略一条。
func (s *AdvisorService) IgnoreCostFinding(ctx context.Context, req *v1.IgnoreCostFindingRequest) (*v1.IgnoreCostFindingResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.SetIgnored(ctx, userID, req.GetId(), true, req.GetReason()); err != nil {
		return nil, err
	}
	return &v1.IgnoreCostFindingResponse{}, nil
}

// RestoreCostFinding 取消忽略。
func (s *AdvisorService) RestoreCostFinding(ctx context.Context, req *v1.RestoreCostFindingRequest) (*v1.RestoreCostFindingResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.SetIgnored(ctx, userID, req.GetId(), false, ""); err != nil {
		return nil, err
	}
	return &v1.RestoreCostFindingResponse{}, nil
}

func toProtoAdvisorSetting(s *biz.AdvisorSetting) *v1.CostAdvisorSetting {
	return &v1.CostAdvisorSetting{
		ExpireDays: s.ExpireDays, IdleDays: s.IdleDays, Kinds: s.Kinds, Notify: s.Notify, NotifyUserIds: s.NotifyUserIDs,
		UtilDatasourceId: s.UtilDatasourceID, UtilCpuPercent: s.UtilCPUPercent, UtilDays: s.UtilDays, UtilExpr: s.UtilExpr,
		UtilLabel: s.UtilLabel, Version: s.Version, UpdateTime: timestamppb.New(s.UpdateTime),
	}
}

// GetCostAdvisorSetting 读取设置。
func (s *AdvisorService) GetCostAdvisorSetting(ctx context.Context, _ *v1.GetCostAdvisorSettingRequest) (*v1.GetCostAdvisorSettingResponse, error) {
	setting, err := s.uc.Setting(ctx)
	if err != nil {
		return nil, err
	}
	return &v1.GetCostAdvisorSettingResponse{Setting: toProtoAdvisorSetting(setting)}, nil
}

// UpdateCostAdvisorSetting 修改设置。
func (s *AdvisorService) UpdateCostAdvisorSetting(ctx context.Context, req *v1.UpdateCostAdvisorSettingRequest) (*v1.UpdateCostAdvisorSettingResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	in := req.GetSetting()
	setting, err := s.uc.UpdateSetting(ctx, userID, &biz.AdvisorSetting{
		ExpireDays: append([]int32(nil), in.GetExpireDays()...), IdleDays: in.GetIdleDays(), Kinds: append([]int32(nil), in.GetKinds()...),
		Notify: in.GetNotify(), NotifyUserIDs: append([]string(nil), in.GetNotifyUserIds()...), Version: in.GetVersion(),
		UtilDatasourceID: in.GetUtilDatasourceId(), UtilCPUPercent: in.GetUtilCpuPercent(), UtilDays: in.GetUtilDays(),
		UtilExpr: in.GetUtilExpr(), UtilLabel: in.GetUtilLabel(),
	})
	if err != nil {
		return nil, err
	}
	return &v1.UpdateCostAdvisorSettingResponse{Setting: toProtoAdvisorSetting(setting)}, nil
}
