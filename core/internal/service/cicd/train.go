package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// TrainService 实现 CicdReleaseTrainServiceHTTPServer。
type TrainService struct {
	uc *biz.TrainUsecase
}

// NewTrainService new a TrainService.
func NewTrainService(uc *biz.TrainUsecase) *TrainService { return &TrainService{uc: uc} }

func toProtoTrainItem(it *biz.TrainItem) *v1.CicdReleaseTrainItem {
	return &v1.CicdReleaseTrainItem{
		AppId: it.AppID, AppName: it.AppName, VersionId: it.VersionID, VersionName: it.VersionName, Batch: it.Batch,
		ReleaseId: it.ReleaseID, Status: it.Status, Error: it.Error,
	}
}

func toProtoTrain(t *biz.Train) *v1.CicdReleaseTrain {
	spec := &v1.CicdReleaseTrainSpec{EnvId: t.EnvID, Title: t.Title, Description: t.Description, PauseBetween: t.PauseBetween}
	out := &v1.CicdReleaseTrain{
		Id: t.ID, ProjectId: t.ProjectID, ProjectName: t.ProjectName, Spec: spec, EnvName: t.EnvName, EnvClass: t.EnvClass,
		Status: t.Status, Error: t.Error, ActorId: t.Actor, ActorName: t.ActorName, TicketId: t.TicketID, TicketNumber: t.TicketNumber,
		CurrentBatch: t.CurrentBatch, BatchTotal: t.BatchTotal,
		CreateTime: timestamppb.New(t.CreateTime), StartTime: protoTime(t.StartTime), FinishTime: protoTime(t.FinishTime), UpdateTime: timestamppb.New(t.UpdateTime),
	}
	for _, it := range t.Items {
		spec.Items = append(spec.Items, &v1.CicdReleaseTrainItemSpec{AppId: it.AppID, VersionId: it.VersionID, Batch: it.Batch})
		out.Items = append(out.Items, toProtoTrainItem(it))
	}
	return out
}

func toTrainInput(spec *v1.CicdReleaseTrainSpec) biz.TrainInput {
	in := biz.TrainInput{EnvID: spec.GetEnvId(), Title: spec.GetTitle(), Description: spec.GetDescription(), PauseBetween: spec.GetPauseBetween()}
	for _, it := range spec.GetItems() {
		in.Items = append(in.Items, biz.TrainItemInput{AppID: it.GetAppId(), VersionID: it.GetVersionId(), Batch: it.GetBatch()})
	}
	return in
}

// toProtoReleasePreview 发布预览 → proto（发布与发布单共用）。
func toProtoReleasePreview(p *biz.ReleasePreview) *v1.PreviewCicdReleaseResponse {
	resp := &v1.PreviewCicdReleaseResponse{
		ApprovalRequired: p.ApprovalRequired, ApprovalTemplateName: p.ApprovalTemplateName, PromotionOk: p.PromotionOK, PromotionHint: p.PromotionHint,
		CanSkipPromotion: p.CanSkipPromotion, Locked: p.Locked, LockHint: p.LockHint, ConfigChanged: p.ConfigChanged, GitopsFiles: toProtoGitOpsFiles(p.GitOpsFiles),
	}
	if p.Version != nil {
		resp.Version = toProtoVersion(p.Version)
	}
	for _, t := range p.Targets {
		resp.Targets = append(resp.Targets, &v1.CicdReleaseTargetPreview{
			ClusterId: t.Target.ClusterID, ClusterName: t.Target.ClusterName, Namespace: t.Target.Namespace, Workload: t.Workload,
			CurrentImage: t.CurrentImage, Image: t.Image, BeforeYaml: t.BeforeYAML, AfterYaml: t.AfterYAML, ApprovalRequired: t.ApprovalRequired, Error: t.Error,
			Rollout: toProtoRolloutPreview(t),
		})
	}
	return resp
}

// ListCicdReleaseTrains implements proto CicdReleaseTrainService/ListCicdReleaseTrains.
func (s *TrainService) ListCicdReleaseTrains(ctx context.Context, req *v1.ListCicdReleaseTrainsRequest) (*v1.ListCicdReleaseTrainsResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	filter := biz.TrainFilter{ProjectID: req.GetProjectId(), EnvID: req.GetEnvId(), Statuses: req.GetStatuses()}
	if req.GetMine() {
		filter.Actor = userID
	}
	items, total, err := s.uc.List(ctx, userID, filter, req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListCicdReleaseTrainsResponse{Items: make([]*v1.CicdReleaseTrain, 0, len(items)), Total: total}
	for _, t := range items {
		resp.Items = append(resp.Items, toProtoTrain(t))
	}
	return resp, nil
}

// GetCicdReleaseTrain implements proto CicdReleaseTrainService/GetCicdReleaseTrain.
func (s *TrainService) GetCicdReleaseTrain(ctx context.Context, req *v1.GetCicdReleaseTrainRequest) (*v1.GetCicdReleaseTrainResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	t, err := s.uc.Get(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.GetCicdReleaseTrainResponse{Train: toProtoTrain(t)}, nil
}

// CreateCicdReleaseTrain implements proto CicdReleaseTrainService/CreateCicdReleaseTrain.
func (s *TrainService) CreateCicdReleaseTrain(ctx context.Context, req *v1.CreateCicdReleaseTrainRequest) (*v1.CreateCicdReleaseTrainResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	in := toTrainInput(req.GetSpec())
	in.RequestID = req.GetRequestId()
	t, err := s.uc.Create(ctx, userID, in)
	if err != nil {
		return nil, err
	}
	return &v1.CreateCicdReleaseTrainResponse{Train: toProtoTrain(t)}, nil
}

// UpdateCicdReleaseTrain implements proto CicdReleaseTrainService/UpdateCicdReleaseTrain.
func (s *TrainService) UpdateCicdReleaseTrain(ctx context.Context, req *v1.UpdateCicdReleaseTrainRequest) (*v1.UpdateCicdReleaseTrainResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	t, err := s.uc.Update(ctx, userID, req.GetId(), toTrainInput(req.GetSpec()))
	if err != nil {
		return nil, err
	}
	return &v1.UpdateCicdReleaseTrainResponse{Train: toProtoTrain(t)}, nil
}

// PreviewCicdReleaseTrain implements proto CicdReleaseTrainService/PreviewCicdReleaseTrain.
func (s *TrainService) PreviewCicdReleaseTrain(ctx context.Context, req *v1.PreviewCicdReleaseTrainRequest) (*v1.PreviewCicdReleaseTrainResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	p, err := s.uc.Preview(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	resp := &v1.PreviewCicdReleaseTrainResponse{
		ApprovalRequired: p.ApprovalRequired, ApprovalTemplateName: p.ApprovalTemplateName, Locked: p.Locked, LockHint: p.LockHint, BatchTotal: p.BatchTotal,
	}
	for _, it := range p.Items {
		ip := &v1.CicdReleaseTrainItemPreview{Item: toProtoTrainItem(it.Item), Error: it.Error}
		if it.Preview != nil {
			ip.Preview = toProtoReleasePreview(it.Preview)
		}
		resp.Items = append(resp.Items, ip)
	}
	return resp, nil
}

// SubmitCicdReleaseTrain implements proto CicdReleaseTrainService/SubmitCicdReleaseTrain.
func (s *TrainService) SubmitCicdReleaseTrain(ctx context.Context, req *v1.SubmitCicdReleaseTrainRequest) (*v1.SubmitCicdReleaseTrainResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	t, err := s.uc.Submit(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.SubmitCicdReleaseTrainResponse{Train: toProtoTrain(t)}, nil
}

// ResumeCicdReleaseTrain implements proto CicdReleaseTrainService/ResumeCicdReleaseTrain.
func (s *TrainService) ResumeCicdReleaseTrain(ctx context.Context, req *v1.ResumeCicdReleaseTrainRequest) (*v1.ResumeCicdReleaseTrainResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	t, err := s.uc.Resume(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.ResumeCicdReleaseTrainResponse{Train: toProtoTrain(t)}, nil
}

// CancelCicdReleaseTrain implements proto CicdReleaseTrainService/CancelCicdReleaseTrain.
func (s *TrainService) CancelCicdReleaseTrain(ctx context.Context, req *v1.CancelCicdReleaseTrainRequest) (*v1.CancelCicdReleaseTrainResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	t, err := s.uc.Cancel(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.CancelCicdReleaseTrainResponse{Train: toProtoTrain(t)}, nil
}

// RollbackCicdReleaseTrain implements proto CicdReleaseTrainService/RollbackCicdReleaseTrain.
func (s *TrainService) RollbackCicdReleaseTrain(ctx context.Context, req *v1.RollbackCicdReleaseTrainRequest) (*v1.RollbackCicdReleaseTrainResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, err := s.uc.Rollback(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	resp := &v1.RollbackCicdReleaseTrainResponse{}
	for _, it := range items {
		resp.Items = append(resp.Items, &v1.CicdReleaseTrainRollbackItem{AppId: it.AppID, AppName: it.AppName, ReleaseId: it.ReleaseID, Error: it.Error})
	}
	return resp, nil
}
