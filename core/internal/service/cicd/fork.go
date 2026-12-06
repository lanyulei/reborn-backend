package service

import (
	"context"
	"time"

	v1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// timeNow 服务层取当前时刻（豁免有效性展示）。
var timeNow = time.Now

// ForkService 实现 CicdForkServiceHTTPServer（派生仓库合并请求的放行）。
type ForkService struct {
	uc *biz.ForkUsecase
}

// NewForkService new a ForkService.
func NewForkService(uc *biz.ForkUsecase) *ForkService { return &ForkService{uc: uc} }

func toProtoFork(r *biz.ForkRequest) *v1.CicdForkRequest {
	return &v1.CicdForkRequest{
		Id: r.ID, ProjectId: r.ProjectID, ProjectName: r.ProjectName, AppId: r.AppID, AppName: r.AppName, DeliveryId: r.DeliveryID, MrIid: r.MRIID, MrTitle: r.MRTitle,
		SourceBranch: r.SourceBranch, TargetBranch: r.TargetBranch, Author: r.Author, Sha: r.SHA, Url: r.URL, Status: r.Status,
		DecidedById: r.DecidedBy, DecidedByName: r.DecidedByName, DecidedTime: protoTime(r.DecidedTime), RunIds: r.RunIDs, CreateTime: timestamppb.New(r.CreateTime),
	}
}

// ListCicdForkRequests implements proto CicdForkService/ListCicdForkRequests.
func (s *ForkService) ListCicdForkRequests(ctx context.Context, req *v1.ListCicdForkRequestsRequest) (*v1.ListCicdForkRequestsResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	filter := biz.ForkFilter{ProjectID: req.GetProjectId(), AppID: req.GetAppId(), Status: req.Status}
	items, total, err := s.uc.List(ctx, userID, filter, req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListCicdForkRequestsResponse{Items: make([]*v1.CicdForkRequest, 0, len(items)), Total: total}
	for _, r := range items {
		resp.Items = append(resp.Items, toProtoFork(r))
	}
	return resp, nil
}

// DecideCicdForkRequest implements proto CicdForkService/DecideCicdForkRequest.
func (s *ForkService) DecideCicdForkRequest(ctx context.Context, req *v1.DecideCicdForkRequestRequest) (*v1.DecideCicdForkRequestResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	r, err := s.uc.Decide(ctx, userID, req.GetId(), req.GetDecision() == "approve")
	if err != nil {
		return nil, err
	}
	return &v1.DecideCicdForkRequestResponse{Request: toProtoFork(r)}, nil
}
