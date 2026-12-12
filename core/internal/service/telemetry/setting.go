package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/telemetry/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// SettingService 实现 TelemetrySettingServiceHTTPServer（模块设置与可用状态）。负责范围：管理面（GetTelemetryStatus 属查询网关）。
// 只做身份提取（callerOf）、参数编排与 proto ↔ 领域模型转换，业务规则全部在 biz。
type SettingService struct {
	uc     *biz.SettingUsecase
	status *biz.StatusUsecase
}

var _ v1.TelemetrySettingServiceHTTPServer = (*SettingService)(nil)

// NewSettingService new a SettingService.
func NewSettingService(uc *biz.SettingUsecase, status *biz.StatusUsecase) *SettingService {
	return &SettingService{uc: uc, status: status}
}

// GetTelemetrySettings implements proto TelemetrySettingService/GetTelemetrySettings.
func (s *SettingService) GetTelemetrySettings(ctx context.Context, _ *v1.GetTelemetrySettingsRequest) (*v1.GetTelemetrySettingsResponse, error) {
	st, err := s.uc.Get(ctx)
	if err != nil {
		return nil, err
	}
	return &v1.GetTelemetrySettingsResponse{
		Settings: toProtoSettings(st.Settings), Version: st.Version, UpdateTime: timestamppb.New(st.UpdateTime),
		UpdateUserId: st.UpdateUser, UpdateUserName: st.UpdateUserName,
	}, nil
}

func toProtoSettings(s tc.Settings) *v1.TelemetrySettings {
	return &v1.TelemetrySettings{
		DefaultRangeMinutes: s.DefaultRangeMinutes, QueryTimeoutSeconds: s.QueryTimeoutSeconds, UserConcurrency: s.UserConcurrency,
		ExportMaxRows: s.ExportMaxRows, AuditRetentionDays: s.AuditRetentionDays, TailMaxMinutes: s.TailMaxMinutes,
	}
}

// UpdateTelemetrySettings implements proto TelemetrySettingService/UpdateTelemetrySettings.
func (s *SettingService) UpdateTelemetrySettings(ctx context.Context, req *v1.UpdateTelemetrySettingsRequest) (*v1.UpdateTelemetrySettingsResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	in := req.GetSettings()
	st, err := s.uc.Update(ctx, caller, tc.Settings{
		DefaultRangeMinutes: in.GetDefaultRangeMinutes(), QueryTimeoutSeconds: in.GetQueryTimeoutSeconds(), UserConcurrency: in.GetUserConcurrency(),
		ExportMaxRows: in.GetExportMaxRows(), AuditRetentionDays: in.GetAuditRetentionDays(), TailMaxMinutes: in.GetTailMaxMinutes(),
	}, req.GetVersion())
	if err != nil {
		return nil, err
	}
	return &v1.UpdateTelemetrySettingsResponse{Settings: toProtoSettings(st.Settings), Version: st.Version}, nil
}

// GetTelemetryStatus implements proto TelemetrySettingService/GetTelemetryStatus（任何登录用户可调）。
func (s *SettingService) GetTelemetryStatus(ctx context.Context, _ *v1.GetTelemetryStatusRequest) (*v1.GetTelemetryStatusResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	st, err := s.status.Get(ctx, caller.UserID)
	if err != nil {
		return nil, err
	}
	return &v1.GetTelemetryStatusResponse{
		Available: st.Available, HasLog: st.HasLog, HasTrace: st.HasTrace,
		DefaultRangeMinutes: st.DefaultRangeMinutes, ExportMaxRows: st.ExportMaxRows, TailMaxMinutes: st.TailMaxMinutes,
	}, nil
}
