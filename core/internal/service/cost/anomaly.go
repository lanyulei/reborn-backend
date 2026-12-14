package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/cost/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"
	"github.com/lanyulei/reborn/backend/kit/paging"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// AnomalyService 实现 CostAnomalyServiceHTTPServer（费用异常）。
type AnomalyService struct {
	uc *biz.AnomalyUsecase
}

var _ v1.CostAnomalyServiceHTTPServer = (*AnomalyService)(nil)

// NewAnomalyService new an AnomalyService.
func NewAnomalyService(uc *biz.AnomalyUsecase) *AnomalyService { return &AnomalyService{uc: uc} }

func toProtoAnomaly(a *biz.Anomaly) *v1.CostAnomaly {
	key := a.Key
	if a.Dim == biz.DimDept && key == biz.UnallocatedKey {
		key = biz.KeyUnallocated
	}
	return &v1.CostAnomaly{
		Id: a.ID, BillingDay: biz.FormatDay(a.BillingDay), Dim: a.Dim, Key: key, Name: a.Name, Currency: a.Currency,
		Actual: a.Actual.String(), Expected: a.Expected.String(), DeviationPercent: a.DeviationPercent, Direction: a.Direction,
		Status: a.Status, DetectTime: timestamppb.New(a.DetectTime), HandleNote: a.HandleNote, HandleTime: protoTime(a.HandleTime),
	}
}

// ListCostAnomalies 查询异常。
func (s *AnomalyService) ListCostAnomalies(ctx context.Context, req *v1.ListCostAnomaliesRequest) (*v1.ListCostAnomaliesResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	start, err := parseDay("start", req.GetStart())
	if err != nil {
		return nil, err
	}
	end, err := parseDay("end", req.GetEnd())
	if err != nil {
		return nil, err
	}
	page, size := paging.Normalize(int64(req.GetPage()), int64(req.GetPageSize()))
	list, total, open, restricted, setting, err := s.uc.List(ctx, userID, req.GetStatus(), req.GetDim(), start, end, page, size)
	if err != nil {
		return nil, err
	}
	out := &v1.ListCostAnomaliesResponse{
		Items: make([]*v1.CostAnomaly, 0, len(list)), Total: total, OpenCount: open, Restricted: restricted,
		LastDetectDay: biz.FormatDay(setting.LastDetectDay),
	}
	for _, a := range list {
		out.Items = append(out.Items, toProtoAnomaly(a))
	}
	return out, nil
}

// HandleCostAnomaly 标记已处理。
func (s *AnomalyService) HandleCostAnomaly(ctx context.Context, req *v1.HandleCostAnomalyRequest) (*v1.HandleCostAnomalyResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.SetHandled(ctx, userID, req.GetId(), true, req.GetNote()); err != nil {
		return nil, err
	}
	return &v1.HandleCostAnomalyResponse{}, nil
}

// ReopenCostAnomaly 重新打开。
func (s *AnomalyService) ReopenCostAnomaly(ctx context.Context, req *v1.ReopenCostAnomalyRequest) (*v1.ReopenCostAnomalyResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.SetHandled(ctx, userID, req.GetId(), false, ""); err != nil {
		return nil, err
	}
	return &v1.ReopenCostAnomalyResponse{}, nil
}

func toProtoAnomalySetting(s *biz.AnomalySetting) *v1.CostAnomalySetting {
	return &v1.CostAnomalySetting{
		Enabled: s.Enabled, Dims: s.Dims, BaselineDays: s.BaselineDays, ThresholdPercent: s.ThresholdPercent,
		MinAmount: s.MinAmount.String(), Notify: s.Notify, NotifyUserIds: s.NotifyUserIDs, LastDetectDay: biz.FormatDay(s.LastDetectDay),
		Version: s.Version, UpdateTime: timestamppb.New(s.UpdateTime),
	}
}

// GetCostAnomalySetting 读取设置。
func (s *AnomalyService) GetCostAnomalySetting(ctx context.Context, _ *v1.GetCostAnomalySettingRequest) (*v1.GetCostAnomalySettingResponse, error) {
	setting, err := s.uc.Setting(ctx)
	if err != nil {
		return nil, err
	}
	return &v1.GetCostAnomalySettingResponse{Setting: toProtoAnomalySetting(setting)}, nil
}

// UpdateCostAnomalySetting 修改设置。
func (s *AnomalyService) UpdateCostAnomalySetting(ctx context.Context, req *v1.UpdateCostAnomalySettingRequest) (*v1.UpdateCostAnomalySettingResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	in := req.GetSetting()
	minAmount, err := biz.ParseAmount(in.GetMinAmount())
	if err != nil {
		return nil, biz.Detail(biz.ErrInvalidArgument, "min_amount is not a valid amount")
	}
	setting, err := s.uc.UpdateSetting(ctx, userID, &biz.AnomalySetting{
		Enabled: in.GetEnabled(), Dims: append([]int32(nil), in.GetDims()...), BaselineDays: in.GetBaselineDays(),
		ThresholdPercent: in.GetThresholdPercent(), MinAmount: minAmount, Notify: in.GetNotify(),
		NotifyUserIDs: append([]string(nil), in.GetNotifyUserIds()...), Version: in.GetVersion(),
	})
	if err != nil {
		return nil, err
	}
	return &v1.UpdateCostAnomalySettingResponse{Setting: toProtoAnomalySetting(setting)}, nil
}
