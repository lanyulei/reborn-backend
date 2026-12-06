package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"
)

// DoraService 实现 CicdDoraServiceHTTPServer（DORA 四项指标）。
type DoraService struct {
	uc *biz.DoraUsecase
}

// NewDoraService new a DoraService.
func NewDoraService(uc *biz.DoraUsecase) *DoraService { return &DoraService{uc: uc} }

// doraCount 计数转 int32（窗口内的部署数远小于上限，截断只为类型安全）。
func doraCount(n int64) int32 {
	return int32(min(n, 1<<31-1)) //nolint:gosec // 已截到 int32 范围
}

func toProtoDoraSummary(s biz.DoraSummary) *v1.CicdDoraSummary {
	return &v1.CicdDoraSummary{
		DeploymentCount: doraCount(s.Deployments), DeploymentsPerDay: s.DeploymentsPerDay, LeadTimeP50S: s.LeadP50, LeadTimeP90S: s.LeadP90,
		LeadTimeApproxCount: doraCount(s.LeadApprox), ChangeFailureRate: s.FailureRate(), FailedCount: doraCount(s.Failed), RolledBackCount: doraCount(s.RolledBack),
		RestoreP50S: s.RestoreP50, UnrestoredCount: doraCount(s.Unrestored),
		Tiers: &v1.CicdDoraTiers{
			DeploymentFrequency: s.Tiers.DeploymentFrequency, LeadTime: s.Tiers.LeadTime, ChangeFailureRate: s.Tiers.ChangeFailureRate, TimeToRestore: s.Tiers.TimeToRestore,
		},
	}
}

// GetCicdDora implements proto CicdDoraService/GetCicdDora.
func (s *DoraService) GetCicdDora(ctx context.Context, req *v1.GetCicdDoraRequest) (*v1.GetCicdDoraResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	rep, err := s.uc.Get(ctx, userID, biz.DoraQuery{
		ProjectID: req.GetProjectId(), AppID: req.GetAppId(), EnvClass: req.GetEnvClass(), Days: int(req.GetDays()), Bucket: req.GetBucket(),
	})
	if err != nil {
		return nil, err
	}
	resp := &v1.GetCicdDoraResponse{
		Summary: toProtoDoraSummary(rep.Summary), Previous: toProtoDoraSummary(rep.Previous),
		EnvClass: rep.EnvClass, Days: int32(rep.Days), Bucket: rep.Bucket, Timezone: biz.DoraTimezone, //nolint:gosec // 天数已夹到 7-365
	}
	for _, p := range rep.Trend {
		resp.Trend = append(resp.Trend, &v1.CicdDoraTrendPoint{
			BucketStart: p.BucketStart, Deployments: doraCount(p.Deployments), Failures: doraCount(p.Failures()), LeadTimeP50S: p.LeadP50, RestoreP50S: p.RestoreP50,
		})
	}
	for _, a := range rep.Apps {
		resp.ByApp = append(resp.ByApp, &v1.CicdDoraApp{
			AppId: a.AppID, AppName: a.AppName, ProjectName: a.ProjectName, Deployments: doraCount(a.Deployments), ChangeFailureRate: a.FailureRate(), LeadTimeP50S: a.LeadP50,
		})
	}
	return resp, nil
}
