package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// ListCicdMrCommands implements proto CicdRunService/ListCicdMrCommands.
func (s *RunService) ListCicdMrCommands(ctx context.Context, req *v1.ListCicdMrCommandsRequest) (*v1.ListCicdMrCommandsResponse, error) {
	items, total, err := s.commands.List(ctx, biz.MRCommandFilter{Repo: req.GetRepo(), Result: req.GetResult()}, req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListCicdMrCommandsResponse{Items: make([]*v1.CicdMrCommand, 0, len(items)), Total: total}
	for _, c := range items {
		resp.Items = append(resp.Items, &v1.CicdMrCommand{
			Id: c.ID, SourceId: c.SourceID, SourceName: c.SourceName, Repo: c.Repo, MrIid: c.MRIID, NoteId: c.NoteID, Command: c.Command, Args: c.Args,
			Author: c.Author, UserId: c.UserID, UserName: c.UserName, Result: c.Result, Message: c.Message, RunId: c.RunID, ReleaseId: c.ReleaseID,
			CreateTime: timestamppb.New(c.CreateTime),
		})
	}
	return resp, nil
}
