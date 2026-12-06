package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// DriftService 实现 CicdDriftServiceHTTPServer（漂移检测）。
type DriftService struct {
	uc *biz.DriftUsecase
}

// NewDriftService new a DriftService.
func NewDriftService(uc *biz.DriftUsecase) *DriftService { return &DriftService{uc: uc} }

func toProtoDrift(d *biz.Drift) *v1.CicdDrift {
	if d == nil {
		return nil
	}
	return &v1.CicdDrift{CheckedTime: timestamppb.New(d.CheckedTime), Drifted: d.Drifted, ExpectedImage: d.ExpectedImage, ActualImage: d.ActualImage, Message: d.Message}
}

// CheckCicdAppDrift implements proto CicdDriftService/CheckCicdAppDrift.
func (s *DriftService) CheckCicdAppDrift(ctx context.Context, req *v1.CheckCicdAppDriftRequest) (*v1.CheckCicdAppDriftResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, err := s.uc.CheckApp(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	resp := &v1.CheckCicdAppDriftResponse{Items: make([]*v1.CicdAppEnvDrift, 0, len(items))}
	for _, it := range items {
		resp.Items = append(resp.Items, &v1.CicdAppEnvDrift{EnvId: it.EnvID, EnvName: it.EnvName, Drift: toProtoDrift(it.Drift)})
	}
	return resp, nil
}
