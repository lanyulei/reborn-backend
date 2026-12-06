package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// ReleaseService 实现 CicdReleaseServiceHTTPServer。
type ReleaseService struct {
	uc *biz.ReleaseUsecase
}

// NewReleaseService new a ReleaseService.
func NewReleaseService(uc *biz.ReleaseUsecase) *ReleaseService { return &ReleaseService{uc: uc} }

func toProtoRelease(r *biz.Release) *v1.CicdRelease {
	return &v1.CicdRelease{
		Id: r.ID, ProjectId: r.ProjectID, AppId: r.AppID, AppName: r.AppName, EnvId: r.EnvID, EnvName: r.EnvName, EnvClass: r.EnvClass,
		VersionId: r.VersionID, VersionName: r.VersionName, Image: r.Image, Kind: r.Kind, Trigger: r.Trigger, ActorId: r.Actor, ActorName: r.ActorName,
		Status: r.Status, Error: r.Error, TicketId: r.TicketID, TicketNumber: r.TicketNumber, ChangeIds: r.ChangeIDs, RunId: r.RunID, GitopsCommits: toProtoGitOpsCommits(r.GitOpsCommits),
		PreviousReleaseId: r.PreviousReleaseID, PreviousVersionName: r.PreviousVersionName, TrainId: r.TrainID, Batch: r.Batch, BatchWaiting: r.BatchWaiting,
		AutoRollbackOf: r.AutoRollbackOf, RolledBackBy: r.RolledBackBy, AutoRollbackNote: r.AutoRollbackNote, WatchUntil: protoTime(r.WatchUntil),
		CreateTime: timestamppb.New(r.CreateTime), StartTime: protoTime(r.StartTime), FinishTime: protoTime(r.FinishTime),
		Rollout: toProtoRollout(r.Rollout),
	}
}

func toProtoReleases(items []*biz.Release) []*v1.CicdRelease {
	out := make([]*v1.CicdRelease, 0, len(items))
	for _, r := range items {
		out = append(out, toProtoRelease(r))
	}
	return out
}

// PreviewCicdRelease implements proto CicdReleaseService/PreviewCicdRelease.
func (s *ReleaseService) PreviewCicdRelease(ctx context.Context, req *v1.PreviewCicdReleaseRequest) (*v1.PreviewCicdReleaseResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	p, err := s.uc.Preview(ctx, biz.ReleaseRequest{
		AppID: req.GetAppId(), EnvID: req.GetEnvId(), VersionID: req.GetVersionId(), Kind: req.GetKind(), ReleaseID: req.GetReleaseId(),
		Trigger: cc.TriggerManual, Actor: userID,
	})
	if err != nil {
		return nil, err
	}
	return toProtoReleasePreview(p), nil
}

// CreateCicdRelease implements proto CicdReleaseService/CreateCicdRelease.
func (s *ReleaseService) CreateCicdRelease(ctx context.Context, req *v1.CreateCicdReleaseRequest) (*v1.CreateCicdReleaseResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	r, err := s.uc.Create(ctx, biz.ReleaseRequest{
		AppID: req.GetAppId(), EnvID: req.GetEnvId(), VersionID: req.GetVersionId(), Kind: req.GetKind(), ReleaseID: req.GetReleaseId(),
		SkipPromotion: req.GetSkipPromotion(), RequestID: req.GetRequestId(), Trigger: cc.TriggerManual, Actor: userID,
	})
	if err != nil {
		return nil, err
	}
	return &v1.CreateCicdReleaseResponse{Release: toProtoRelease(r)}, nil
}

// ListCicdReleases implements proto CicdReleaseService/ListCicdReleases.
func (s *ReleaseService) ListCicdReleases(ctx context.Context, req *v1.ListCicdReleasesRequest) (*v1.ListCicdReleasesResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	filter := biz.ReleaseFilter{
		ProjectID: req.GetProjectId(), AppID: req.GetAppId(), EnvID: req.GetEnvId(), Statuses: req.GetStatuses(),
		StartTime: optTime(req.GetStartTime()), EndTime: optTime(req.GetEndTime()),
	}
	items, total, err := s.uc.List(ctx, userID, filter, req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	return &v1.ListCicdReleasesResponse{Items: toProtoReleases(items), Total: total}, nil
}

// GetCicdRelease implements proto CicdReleaseService/GetCicdRelease.
func (s *ReleaseService) GetCicdRelease(ctx context.Context, req *v1.GetCicdReleaseRequest) (*v1.GetCicdReleaseResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	r, err := s.uc.Get(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.GetCicdReleaseResponse{Release: toProtoRelease(r)}, nil
}

// ResumeCicdRelease implements proto CicdReleaseService/ResumeCicdRelease.
func (s *ReleaseService) ResumeCicdRelease(ctx context.Context, req *v1.ResumeCicdReleaseRequest) (*v1.ResumeCicdReleaseResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.Resume(ctx, userID, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.ResumeCicdReleaseResponse{}, nil
}

// CancelCicdRelease implements proto CicdReleaseService/CancelCicdRelease.
func (s *ReleaseService) CancelCicdRelease(ctx context.Context, req *v1.CancelCicdReleaseRequest) (*v1.CancelCicdReleaseResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.Cancel(ctx, userID, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.CancelCicdReleaseResponse{}, nil
}
