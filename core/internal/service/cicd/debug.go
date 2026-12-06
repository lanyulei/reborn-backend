package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// DebugService 调试终端：签发票据与审计查询走 proto；终端连接（WebSocket）由 server 层原生路由经 Connect 中继。
type DebugService struct {
	uc *biz.DebugUsecase
}

// NewDebugService new a DebugService.
func NewDebugService(uc *biz.DebugUsecase) *DebugService { return &DebugService{uc: uc} }

// OpenCicdDebugSession implements proto CicdDebugService/OpenCicdDebugSession.
func (s *DebugService) OpenCicdDebugSession(ctx context.Context, req *v1.OpenCicdDebugSessionRequest) (*v1.OpenCicdDebugSessionResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	actor := biz.DebugIdentity{UserID: userID, Username: systemservice.UsernameFromContext(ctx), ClientIP: systemservice.ClientIP(ctx)}
	id, ticket, err := s.uc.Open(ctx, actor, req.GetRunId(), req.GetJob())
	if err != nil {
		return nil, err
	}
	return &v1.OpenCicdDebugSessionResponse{SessionId: id, Ticket: ticket}, nil
}

// ListCicdDebugSessions implements proto CicdDebugService/ListCicdDebugSessions.
func (s *DebugService) ListCicdDebugSessions(ctx context.Context, req *v1.ListCicdDebugSessionsRequest) (*v1.ListCicdDebugSessionsResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, err := s.uc.List(ctx, userID, req.GetRunId())
	if err != nil {
		return nil, err
	}
	resp := &v1.ListCicdDebugSessionsResponse{Items: make([]*v1.CicdDebugSession, 0, len(items))}
	for _, d := range items {
		resp.Items = append(resp.Items, &v1.CicdDebugSession{
			Id: d.ID, JobId: d.JobID, JobName: d.JobName, UserId: d.UserID, Username: d.Username, ClientIp: d.ClientIP, Status: d.Status,
			CreateTime: timestamppb.New(d.CreateTime), StartTime: protoTime(d.StartTime), EndTime: protoTime(d.EndTime), EndReason: d.EndReason,
			BytesIn: d.BytesIn, BytesOut: d.BytesOut, Recorded: d.Recorded, RecordTruncated: d.RecordTruncated,
		})
	}
	return resp, nil
}

// Connect 核销票据并连到引擎上的会话（server 层 WebSocket 处理器调用）。
func (s *DebugService) Connect(ctx context.Context, ticket, clientIP string) (biz.DebugConn, error) {
	return s.uc.Connect(ctx, ticket, clientIP)
}
