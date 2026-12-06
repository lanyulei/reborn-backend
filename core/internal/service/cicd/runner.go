package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// RunnerService 实现 CicdRunnerServiceHTTPServer。
type RunnerService struct {
	uc *biz.RunnerUsecase
}

// NewRunnerService new a RunnerService.
func NewRunnerService(uc *biz.RunnerUsecase) *RunnerService { return &RunnerService{uc: uc} }

func toRunnerInput(spec *v1.CicdRunnerSpec) biz.RunnerInput {
	return biz.RunnerInput{
		Name: spec.GetName(), Zone: spec.GetZone(), Labels: spec.GetLabels(), ProjectID: spec.GetProjectId(),
		Enabled: spec.GetEnabled(), Maintenance: spec.GetMaintenance(), Description: spec.GetDescription(),
	}
}

func toProtoRunner(r *biz.Runner) *v1.CicdRunner {
	return &v1.CicdRunner{
		Id: r.ID,
		Spec: &v1.CicdRunnerSpec{
			Name: r.Name, Zone: r.Zone, Labels: r.Labels, ProjectId: r.ProjectID, Enabled: r.Enabled, Maintenance: r.Maintenance, Description: r.Description,
		},
		ProjectName: r.ProjectName, Executor: r.Executor, Online: r.Online, LastSeen: protoTime(r.LastSeen), AgentVersion: r.AgentVersion,
		Hostname: r.Hostname, Capacity: r.Capacity, Running: r.Running, Version: r.Version,
		CreateTime: timestamppb.New(r.CreateTime), UpdateTime: timestamppb.New(r.UpdateTime),
	}
}

// ListCicdRunners implements proto CicdRunnerService/ListCicdRunners.
func (s *RunnerService) ListCicdRunners(ctx context.Context, req *v1.ListCicdRunnersRequest) (*v1.ListCicdRunnersResponse, error) {
	items, total, err := s.uc.List(ctx, biz.RunnerFilter{Keyword: req.GetKeyword(), ProjectID: req.GetProjectId()}, req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListCicdRunnersResponse{Items: make([]*v1.CicdRunner, 0, len(items)), Total: total}
	for _, r := range items {
		resp.Items = append(resp.Items, toProtoRunner(r))
	}
	return resp, nil
}

// CreateCicdRunner implements proto CicdRunnerService/CreateCicdRunner.
func (s *RunnerService) CreateCicdRunner(ctx context.Context, req *v1.CreateCicdRunnerRequest) (*v1.CreateCicdRunnerResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	r, token, err := s.uc.Create(ctx, userID, toRunnerInput(req.GetSpec()))
	if err != nil {
		return nil, err
	}
	return &v1.CreateCicdRunnerResponse{Runner: toProtoRunner(r), Token: token}, nil
}

// UpdateCicdRunner implements proto CicdRunnerService/UpdateCicdRunner.
func (s *RunnerService) UpdateCicdRunner(ctx context.Context, req *v1.UpdateCicdRunnerRequest) (*v1.UpdateCicdRunnerResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	r, err := s.uc.Update(ctx, userID, req.GetId(), toRunnerInput(req.GetSpec()), req.GetVersion())
	if err != nil {
		return nil, err
	}
	return &v1.UpdateCicdRunnerResponse{Runner: toProtoRunner(r)}, nil
}

// ResetCicdRunnerToken implements proto CicdRunnerService/ResetCicdRunnerToken.
func (s *RunnerService) ResetCicdRunnerToken(ctx context.Context, req *v1.ResetCicdRunnerTokenRequest) (*v1.ResetCicdRunnerTokenResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	token, err := s.uc.ResetToken(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.ResetCicdRunnerTokenResponse{Token: token}, nil
}

// DeleteCicdRunner implements proto CicdRunnerService/DeleteCicdRunner.
func (s *RunnerService) DeleteCicdRunner(ctx context.Context, req *v1.DeleteCicdRunnerRequest) (*v1.DeleteCicdRunnerResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.Delete(ctx, userID, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteCicdRunnerResponse{}, nil
}

// ListCicdRunnerZones implements proto CicdRunnerService/ListCicdRunnerZones.
func (s *RunnerService) ListCicdRunnerZones(ctx context.Context, _ *v1.ListCicdRunnerZonesRequest) (*v1.ListCicdRunnerZonesResponse, error) {
	zones, err := s.uc.Zones(ctx)
	if err != nil {
		return nil, err
	}
	return &v1.ListCicdRunnerZonesResponse{Zones: zones}, nil
}
