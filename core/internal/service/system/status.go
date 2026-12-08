package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/system/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
)

// SystemStatusService 实现 api/system/v1 生成的 SystemStatusServiceHTTPServer。
type SystemStatusService struct {
	uc *biz.StatusUsecase
}

// NewSystemStatusService new a SystemStatusService.
func NewSystemStatusService(uc *biz.StatusUsecase) *SystemStatusService {
	return &SystemStatusService{uc: uc}
}

// GetSystemStatusOverview implements proto SystemStatusService/GetSystemStatusOverview。
func (s *SystemStatusService) GetSystemStatusOverview(ctx context.Context, _ *v1.GetSystemStatusOverviewRequest) (*v1.GetSystemStatusOverviewResponse, error) {
	o := s.uc.Overview(ctx)
	resp := &v1.GetSystemStatusOverviewResponse{
		Components: make([]*v1.SystemComponent, 0, len(o.Components)),
		Features:   make([]*v1.SystemFeature, 0, len(o.Features)),
		Onboarding: make([]*v1.OnboardingItem, 0, len(o.Onboarding)),
		Schema: &v1.SchemaStatus{
			State:         o.Schema.State,
			DbVersion:     int64(o.Schema.DBVersion),     //nolint:gosec // 版本号来自版本表的 bigint 列（非负），不会超出 int64
			BinaryVersion: int64(o.Schema.BinaryVersion), //nolint:gosec // 内嵌迁移编号（四位数），远小于 int64 上限
			Pending:       int32(o.Schema.Pending),       //nolint:gosec // 待执行迁移数不超过内嵌迁移个数（几百），远小于 int32 上限
			Dirty:         o.Schema.Dirty,
		},
		ForcePasswordChange: o.ForcePasswordChange,
	}
	for _, c := range o.Components {
		resp.Components = append(resp.Components, &v1.SystemComponent{Name: c.Name, State: c.State, Reason: c.Reason})
	}
	for _, f := range o.Features {
		resp.Features = append(resp.Features, &v1.SystemFeature{Name: f.Name, State: f.State, Reason: f.Reason})
	}
	for _, it := range o.Onboarding {
		resp.Onboarding = append(resp.Onboarding, &v1.OnboardingItem{Key: it.Key, Done: it.Done, Unknown: it.Unknown})
	}
	return resp, nil
}
