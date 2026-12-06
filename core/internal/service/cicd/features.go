package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"
)

// 功能开关与探针（CicdStatsService 的 R2 接口）。

func toProtoProbe(p *biz.ProbeStatus) *v1.CicdProbeStatus {
	if p == nil {
		return nil
	}
	return &v1.CicdProbeStatus{
		Enabled: p.Enabled, PipelineId: p.PipelineID, PipelineName: p.PipelineName, IntervalMinutes: p.IntervalMinutes,
		LastRunId: p.LastRunID, LastStatus: p.LastStatus, LastTime: protoTime(p.LastTime), SuccessRate_24H: p.SuccessRate24h,
	}
}

// GetCicdFeatures implements proto CicdStatsService/GetCicdFeatures.
func (s *StatsService) GetCicdFeatures(ctx context.Context, _ *v1.GetCicdFeaturesRequest) (*v1.GetCicdFeaturesResponse, error) {
	features, err := s.features.Get(ctx)
	if err != nil {
		return nil, err
	}
	return &v1.GetCicdFeaturesResponse{Features: features}, nil
}

// SetCicdFeatures implements proto CicdStatsService/SetCicdFeatures.
func (s *StatsService) SetCicdFeatures(ctx context.Context, req *v1.SetCicdFeaturesRequest) (*v1.SetCicdFeaturesResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	features, err := s.features.Set(ctx, userID, req.GetFeatures())
	if err != nil {
		return nil, err
	}
	return &v1.SetCicdFeaturesResponse{Features: features}, nil
}

// GetCicdProbe implements proto CicdStatsService/GetCicdProbe.
func (s *StatsService) GetCicdProbe(ctx context.Context, _ *v1.GetCicdProbeRequest) (*v1.GetCicdProbeResponse, error) {
	st, err := s.probe.Status(ctx)
	if err != nil {
		return nil, err
	}
	return &v1.GetCicdProbeResponse{Probe: toProtoProbe(st)}, nil
}

// SetCicdProbe implements proto CicdStatsService/SetCicdProbe.
func (s *StatsService) SetCicdProbe(ctx context.Context, req *v1.SetCicdProbeRequest) (*v1.SetCicdProbeResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	st, err := s.probe.Set(ctx, userID, req.GetEnabled(), req.GetPipelineId(), req.GetIntervalMinutes())
	if err != nil {
		return nil, err
	}
	return &v1.SetCicdProbeResponse{Probe: toProtoProbe(st)}, nil
}
