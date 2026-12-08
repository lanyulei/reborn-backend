package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// StatsService 实现 CicdStatsServiceHTTPServer（统计 / 总览 / 维护模式 / 工作台 / 账号映射）。
type StatsService struct {
	uc       *biz.StatsUsecase
	features *biz.FeatureUsecase
	probe    *biz.ProbeUsecase
}

// NewStatsService new a StatsService.
func NewStatsService(uc *biz.StatsUsecase, features *biz.FeatureUsecase, probe *biz.ProbeUsecase) *StatsService {
	return &StatsService{uc: uc, features: features, probe: probe}
}

func toProtoCounts(items []biz.NamedCount) []*v1.CicdNamedCount {
	out := make([]*v1.CicdNamedCount, 0, len(items))
	for _, c := range items {
		out = append(out, &v1.CicdNamedCount{Key: c.Key, Name: c.Name, Count: c.Count})
	}
	return out
}

// GetCicdStats implements proto CicdStatsService/GetCicdStats.
func (s *StatsService) GetCicdStats(ctx context.Context, req *v1.GetCicdStatsRequest) (*v1.GetCicdStatsResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	st, err := s.uc.Stats(ctx, userID, biz.StatsQuery{ProjectID: req.GetProjectId(), PipelineID: req.GetPipelineId(), Days: int(req.GetDays()), Timezone: req.GetTimezone()})
	if err != nil {
		return nil, err
	}
	resp := &v1.GetCicdStatsResponse{
		Total: st.Total, Succeeded: st.Succeeded, Failed: st.Failed, Cancelled: st.Cancelled, P50Seconds: st.P50Seconds, P95Seconds: st.P95Seconds,
		AvgQueueSeconds: st.AvgQueueSeconds, ByFailureClass: toProtoCounts(st.ByFailureClass), TopFailedJobs: toProtoCounts(st.TopFailedJobs),
		ByTrigger: toProtoCounts(st.ByTrigger), ReleasesTotal: st.ReleasesTotal, ReleasesSucceeded: st.ReleasesSucceeded, Timezone: st.Timezone,
	}
	for _, p := range st.Trend {
		resp.Trend = append(resp.Trend, &v1.CicdTrendPoint{Day: p.Day, Total: p.Total, Succeeded: p.Succeeded, Failed: p.Failed, AvgSeconds: p.AvgSeconds})
	}
	return resp, nil
}

// GetCicdOverview implements proto CicdStatsService/GetCicdOverview.
func (s *StatsService) GetCicdOverview(ctx context.Context, _ *v1.GetCicdOverviewRequest) (*v1.GetCicdOverviewResponse, error) {
	o, err := s.uc.Overview(ctx)
	if err != nil {
		return nil, err
	}
	return &v1.GetCicdOverviewResponse{
		QueuedJobs: o.QueuedJobs, OldestQueuedSeconds: o.OldestQueuedSeconds, RunningJobs: o.RunningJobs, UnknownJobs: o.UnknownJobs,
		RunnersOnline: o.RunnersOnline, RunnersTotal: o.RunnersTotal, CapacityTotal: o.CapacityTotal, InfraFailures_24H: o.InfraFailures24h,
		Runs_24H: o.Runs24h, Releases_24H: o.Releases24h, ReleasesFailed_24H: o.ReleasesFailed24h, Maintenance: o.Maintenance, MaintenanceReason: o.MaintenanceReason,
		AvgQueueWaitSeconds_1H: o.AvgQueueWaitSeconds1h, QueueWaitP95Seconds_1H: o.QueueWaitP95Seconds1h, InfraFailureRate_24H: o.InfraFailureRate24h,
		ReleaseSuccessRate_7D: o.ReleaseSuccessRate7d, CapacityUsed: o.CapacityUsed, PolicyBlocks_24H: o.PolicyBlocks24h, Probe: toProtoProbe(o.Probe),
	}, nil
}

// SetCicdMaintenance implements proto CicdStatsService/SetCicdMaintenance.
func (s *StatsService) SetCicdMaintenance(ctx context.Context, req *v1.SetCicdMaintenanceRequest) (*v1.SetCicdMaintenanceResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	st, err := s.uc.SetMaintenance(ctx, userID, req.GetEnabled(), req.GetReason())
	if err != nil {
		return nil, err
	}
	return &v1.SetCicdMaintenanceResponse{Maintenance: st.Maintenance, Reason: st.MaintenanceReason}, nil
}

// GetCicdWorkbench implements proto CicdStatsService/GetCicdWorkbench.
func (s *StatsService) GetCicdWorkbench(ctx context.Context, _ *v1.GetCicdWorkbenchRequest) (*v1.GetCicdWorkbenchResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	w, err := s.uc.Workbench(ctx, userID)
	if err != nil {
		return nil, err
	}
	resp := &v1.GetCicdWorkbenchResponse{
		FavoritePipelineIds: w.FavoritePipelineIDs, RecentReleases: toProtoReleases(w.RecentReleases), Maintenance: w.Settings.Maintenance, MaintenanceReason: w.Settings.MaintenanceReason,
		Features: w.Features,
	}
	for _, a := range w.Apps {
		resp.Apps = append(resp.Apps, &v1.CicdWorkbenchApp{App: toProtoApplication(a.App), ProdVersion: a.ProdVersion, PendingConfig: a.PendingConfig})
	}
	for _, p := range w.Pending {
		resp.Pending = append(resp.Pending, &v1.CicdPendingItem{Kind: p.Kind, Title: p.Title, Subtitle: p.Subtitle, Url: p.URL, Time: timestamppb.New(p.Time)})
	}
	return resp, nil
}

func toProtoIdentities(items []*biz.Identity) []*v1.CicdIdentity {
	out := make([]*v1.CicdIdentity, 0, len(items))
	for _, it := range items {
		out = append(out, &v1.CicdIdentity{SourceId: it.SourceID, SourceName: it.SourceName, Login: it.Login, Email: it.Email, Manual: it.Manual})
	}
	return out
}

// ListMyCicdIdentities implements proto CicdStatsService/ListMyCicdIdentities.
func (s *StatsService) ListMyCicdIdentities(ctx context.Context, _ *v1.ListMyCicdIdentitiesRequest) (*v1.ListMyCicdIdentitiesResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, err := s.uc.MyIdentities(ctx, userID)
	if err != nil {
		return nil, err
	}
	return &v1.ListMyCicdIdentitiesResponse{Items: toProtoIdentities(items)}, nil
}

// BindMyCicdIdentity implements proto CicdStatsService/BindMyCicdIdentity.
func (s *StatsService) BindMyCicdIdentity(ctx context.Context, req *v1.BindMyCicdIdentityRequest) (*v1.BindMyCicdIdentityResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, err := s.uc.BindIdentity(ctx, userID, req.GetSourceId(), req.GetLogin())
	if err != nil {
		return nil, err
	}
	return &v1.BindMyCicdIdentityResponse{Items: toProtoIdentities(items)}, nil
}
