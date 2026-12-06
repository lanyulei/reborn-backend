package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/monitor/v1"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// ListMonitorChangeMarks implements proto MonitorAlertViewService/ListMonitorChangeMarks.
func (s *AlertViewService) ListMonitorChangeMarks(ctx context.Context, req *v1.ListMonitorChangeMarksRequest) (*v1.ListMonitorChangeMarksResponse, error) {
	items, err := s.marks.List(ctx, req.GetFrom().AsTime(), req.GetTo().AsTime(), int(req.GetLimit()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListMonitorChangeMarksResponse{Items: make([]*v1.MonitorChangeMark, 0, len(items))}
	for _, m := range items {
		resp.Items = append(resp.Items, &v1.MonitorChangeMark{
			Time: timestamppb.New(m.Time), Kind: m.Kind, Source: m.Source, Summary: m.Summary, Url: m.URL, OperatorId: m.OperatorID, OperatorName: m.OperatorName,
		})
	}
	return resp, nil
}
