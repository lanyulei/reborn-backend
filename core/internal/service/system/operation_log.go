package service

import (
	"context"
	"time"

	v1 "github.com/lanyulei/reborn/backend/core/api/system/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// OperationLogService 实现 api/system/v1 生成的 OperationLogServiceServer。
type OperationLogService struct {
	uc *biz.OperationLogUsecase
}

// NewOperationLogService new an OperationLogService.
func NewOperationLogService(uc *biz.OperationLogUsecase) *OperationLogService {
	return &OperationLogService{uc: uc}
}

// ListOperationLogs implements proto OperationLogService/ListOperationLogs.
func (s *OperationLogService) ListOperationLogs(ctx context.Context, req *v1.ListOperationLogsRequest) (*v1.ListOperationLogsResponse, error) {
	filter := biz.OperationLogFilter{
		ID: req.GetId(), Username: req.GetUsername(), UserID: req.GetUserId(), Operation: req.GetOperation(), Target: req.GetTarget(), Failed: req.Failed,
	}
	if req.StartTime != nil {
		t := req.StartTime.AsTime()
		filter.StartTime = &t
	}
	if req.EndTime != nil {
		t := req.EndTime.AsTime()
		filter.EndTime = &t
	}
	logs, total, err := s.uc.List(ctx, filter, req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListOperationLogsResponse{Items: make([]*v1.OperationLog, 0, len(logs)), Total: total}
	for _, l := range logs {
		resp.Items = append(resp.Items, &v1.OperationLog{
			Id: l.ID, UserId: l.UserID, Username: l.Username, Operation: l.Operation, Code: l.Code, Title: l.Title,
			Target: l.Target, Ip: l.IP, ConversationId: l.ConversationID, Status: l.Status, Reason: l.Reason,
			LatencyMs: int32(l.Latency / time.Millisecond), //nolint:gosec // 毫秒数远小于 int32 上限
			Request:   l.Request, CreateTime: timestamppb.New(l.CreateTime),
		})
	}
	return resp, nil
}
