package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// ListCicdRunArtifacts implements proto CicdRunService/ListCicdRunArtifacts.
func (s *RunService) ListCicdRunArtifacts(ctx context.Context, req *v1.ListCicdRunArtifactsRequest) (*v1.ListCicdRunArtifactsResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, err := s.uc.ListArtifacts(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	resp := &v1.ListCicdRunArtifactsResponse{Items: make([]*v1.CicdRunArtifact, 0, len(items))}
	for _, a := range items {
		resp.Items = append(resp.Items, &v1.CicdRunArtifact{
			Name: a.Name, JobId: a.JobID, JobName: a.JobName, Bytes: a.Bytes, Entries: a.Entries, Sha256: a.Sha256,
			CreateTime: timestamppb.New(a.CreateTime), ExpireTime: timestamppb.New(a.ExpireTime),
		})
	}
	return resp, nil
}
