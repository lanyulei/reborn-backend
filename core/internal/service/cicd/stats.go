package service

import (
	"context"
	"errors"

	v1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"
	"github.com/lanyulei/reborn/backend/kit/throttle"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// StatsService 实现 CicdStatsServiceHTTPServer（统计 / 总览 / 维护模式 / 工作台 / 账号映射）。
type StatsService struct {
	uc       *biz.StatsUsecase
	features *biz.FeatureUsecase
	probe    *biz.ProbeUsecase
	// bindStarts 发起授权绑定的窗口；bindFailures 授权回调失败的窗口。按用户与来源地址各计一份
	// （纯内存、单实例口径，与三方登录回调的限量同一量级）。
	bindStarts   *throttle.Window
	bindFailures *throttle.Window
}

// 授权绑定的限量。
const (
	// identityStartsPerMinute 一个用户 / 来源一分钟内可发起的授权绑定次数（每次发起落一行中间状态）。
	identityStartsPerMinute = 30
	// identityFailuresPerMinute 一个用户 / 来源一分钟内允许的回调失败次数（state 无效 / 换取失败）。
	identityFailuresPerMinute = 20
)

// NewStatsService new a StatsService.
func NewStatsService(uc *biz.StatsUsecase, features *biz.FeatureUsecase, probe *biz.ProbeUsecase) *StatsService {
	return &StatsService{
		uc: uc, features: features, probe: probe,
		bindStarts:   throttle.NewWindow(throttle.WindowOptions{MaxFailures: identityStartsPerMinute}),
		bindFailures: throttle.NewWindow(throttle.WindowOptions{MaxFailures: identityFailuresPerMinute}),
	}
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
		out = append(out, &v1.CicdIdentity{
			SourceId: it.SourceID, SourceName: it.SourceName, Login: it.Login, Email: it.Email, Manual: it.Manual,
			Verified: it.Verified, Oauth: it.OAuth,
		})
	}
	return out
}

// throttleKeys 授权绑定限量的键：用户与来源地址各一份（换账号或换地址都绕不过另一份）。
func throttleKeys(ctx context.Context, userID string) []string {
	keys := []string{"u:" + userID}
	if ip := systemservice.ClientIP(ctx); ip != "" {
		keys = append(keys, "i:"+ip)
	}
	return keys
}

// StartMyCicdIdentityBind implements proto CicdStatsService/StartMyCicdIdentityBind.
func (s *StatsService) StartMyCicdIdentityBind(ctx context.Context, req *v1.StartMyCicdIdentityBindRequest) (*v1.StartMyCicdIdentityBindResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	keys := throttleKeys(ctx, userID)
	for _, k := range keys {
		if !s.bindStarts.Allow(k) {
			return nil, ErrOpenThrottled
		}
	}
	for _, k := range keys {
		s.bindStarts.Fail(k)
	}
	authURL, err := s.uc.StartIdentityBind(ctx, userID, req.GetSourceId())
	if err != nil {
		return nil, err
	}
	return &v1.StartMyCicdIdentityBindResponse{Url: authURL}, nil
}

// CompleteMyCicdIdentityBind implements proto CicdStatsService/CompleteMyCicdIdentityBind。
func (s *StatsService) CompleteMyCicdIdentityBind(ctx context.Context, req *v1.CompleteMyCicdIdentityBindRequest) (*v1.CompleteMyCicdIdentityBindResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	keys := throttleKeys(ctx, userID)
	for _, k := range keys {
		if !s.bindFailures.Allow(k) {
			return nil, ErrOpenThrottled
		}
	}
	items, err := s.uc.CompleteIdentityBind(ctx, userID, req.GetState(), req.GetCode())
	if err != nil {
		if errors.Is(err, biz.ErrIdentityAuthFailed) {
			for _, k := range keys {
				s.bindFailures.Fail(k)
			}
		}
		return nil, err
	}
	return &v1.CompleteMyCicdIdentityBindResponse{Items: toProtoIdentities(items)}, nil
}

// ListCicdIdentities implements proto CicdStatsService/ListCicdIdentities（管理端）。
func (s *StatsService) ListCicdIdentities(ctx context.Context, req *v1.ListCicdIdentitiesRequest) (*v1.ListCicdIdentitiesResponse, error) {
	filter := biz.IdentityFilter{SourceID: req.GetSourceId(), UserID: req.GetUserId(), Login: req.GetLogin()}
	items, total, err := s.uc.ListIdentities(ctx, filter, req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListCicdIdentitiesResponse{Items: make([]*v1.CicdIdentity, 0, len(items)), Total: total}
	for _, it := range items {
		resp.Items = append(resp.Items, &v1.CicdIdentity{
			SourceId: it.SourceID, SourceName: it.SourceName, Login: it.Login, Manual: it.Manual, Verified: it.Verified, Oauth: it.OAuth,
			UserId: it.UserID, UserName: it.UserName, UpdateTime: timestamppb.New(it.UpdateTime),
		})
	}
	return resp, nil
}

// ReleaseCicdIdentity implements proto CicdStatsService/ReleaseCicdIdentity（管理端：只解除，不代为绑定）。
func (s *StatsService) ReleaseCicdIdentity(ctx context.Context, req *v1.ReleaseCicdIdentityRequest) (*v1.ReleaseCicdIdentityResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.ReleaseIdentity(ctx, userID, req.GetSourceId(), req.GetLogin()); err != nil {
		return nil, err
	}
	return &v1.ReleaseCicdIdentityResponse{}, nil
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
