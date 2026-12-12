package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/telemetry/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
)

// CollectService 实现 TelemetryCollectServiceHTTPServer（采集接入）。负责范围：管理面（ListCollectCoverage 属查询网关）。
// 只做身份提取（callerOf）、参数编排与 proto ↔ 领域模型转换，业务规则全部在 biz。
type CollectService struct {
	uc       *biz.CollectUsecase
	coverage *biz.CoverageUsecase
}

var _ v1.TelemetryCollectServiceHTTPServer = (*CollectService)(nil)

// NewCollectService new a CollectService.
func NewCollectService(uc *biz.CollectUsecase, coverage *biz.CoverageUsecase) *CollectService {
	return &CollectService{uc: uc, coverage: coverage}
}

// RenderCollectManifest implements proto TelemetryCollectService/RenderCollectManifest.
func (s *CollectService) RenderCollectManifest(ctx context.Context, req *v1.RenderCollectManifestRequest) (*v1.RenderCollectManifestResponse, error) {
	res := req.GetResources()
	manifest, err := s.uc.Render(ctx, biz.CollectRequest{
		Mode: req.GetMode(), Namespace: req.GetNamespace(), TracesEndpoint: req.GetTracesEndpoint(), LogsEndpoint: req.GetLogsEndpoint(),
		MetricsRemoteWrite: req.GetMetricsRemoteWrite(), SamplingRatio: req.SamplingRatio, Languages: req.GetLanguages(),
		CPURequest: res.GetCpuRequest(), CPULimit: res.GetCpuLimit(), MemoryRequest: res.GetMemoryRequest(), MemoryLimit: res.GetMemoryLimit(),
		ClusterName: req.GetClusterName(),
	})
	if err != nil {
		return nil, err
	}
	out := &v1.RenderCollectManifestResponse{Files: make([]*v1.CollectFile, 0, len(manifest.Files)), Notes: manifest.Notes}
	for _, f := range manifest.Files {
		out.Files = append(out.Files, &v1.CollectFile{Name: f.Name, Content: f.Content, Kind: f.Kind})
	}
	return out, nil
}

// ListCollectCoverage implements proto TelemetryCollectService/ListCollectCoverage.
func (s *CollectService) ListCollectCoverage(ctx context.Context, req *v1.ListCollectCoverageRequest) (*v1.ListCollectCoverageResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	services, truncated, err := s.coverage.List(ctx, caller, biz.CoverageQuery{
		LogDatasourceID: req.GetLogDatasourceId(), TraceDatasourceID: req.GetTraceDatasourceId(),
		FromMs: req.GetFromMs(), ToMs: req.GetToMs(),
	})
	if err != nil {
		return nil, err
	}
	out := &v1.ListCollectCoverageResponse{Services: make([]*v1.CollectServiceCoverage, 0, len(services)), Truncated: truncated}
	for _, sc := range services {
		out.Services = append(out.Services, &v1.CollectServiceCoverage{Name: sc.Name, HasLogs: sc.HasLogs, HasTraces: sc.HasTraces})
	}
	return out, nil
}
