package service

import (
	"context"
	"time"

	v1 "github.com/lanyulei/reborn/backend/core/api/telemetry/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"

	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// AuditService 实现 TelemetryAuditServiceHTTPServer（查询审计）。负责范围：查询网关。
// 只做参数编排与 proto ↔ 领域模型转换；时间范围的缺省值与上限在 biz。
type AuditService struct {
	uc *biz.AuditUsecase
}

var _ v1.TelemetryAuditServiceHTTPServer = (*AuditService)(nil)

// NewAuditService new a AuditService.
func NewAuditService(uc *biz.AuditUsecase) *AuditService {
	return &AuditService{uc: uc}
}

// timeOf 可选的 proto 时间戳 → *time.Time。
func timeOf(ts *timestamppb.Timestamp) *time.Time {
	if ts == nil {
		return nil
	}
	t := ts.AsTime()
	return &t
}

// timestampOf *time.Time → proto 时间戳；nil 保持 nil。
func timestampOf(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}

// ListQueryAudits implements proto TelemetryAuditService/ListQueryAudits.
func (s *AuditService) ListQueryAudits(ctx context.Context, req *v1.ListQueryAuditsRequest) (*v1.ListQueryAuditsResponse, error) {
	items, total, err := s.uc.List(ctx, biz.AuditFilter{
		Start: timeOf(req.GetStartTime()), End: timeOf(req.GetEndTime()),
		UserID: req.UserId, DatasourceID: req.DatasourceId, Signal: req.Signal, Op: req.Op, Status: req.Status,
		Export: req.Export, Native: req.Native, Unmask: req.Unmask, Keyword: req.Keyword,
	}, req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	out := &v1.ListQueryAuditsResponse{Items: make([]*v1.QueryAudit, 0, len(items)), Total: total}
	for _, a := range items {
		// 查询内容落库前已规整成 JSON 对象；万一解不出来就留空，不让一行坏数据拖垮整页。
		query := &structpb.Struct{}
		if err := query.UnmarshalJSON(a.Query); err != nil {
			query = nil
		}
		out.Items = append(out.Items, &v1.QueryAudit{
			Id: a.ID, Time: timestamppb.New(a.Time), UserId: a.UserID, Username: a.Username, ClientIp: a.ClientIP,
			DatasourceId: a.DatasourceID, DatasourceName: a.DatasourceName, Signal: a.Signal, Op: a.Op, Query: query,
			FromTime: timestampOf(a.FromTime), ToTime: timestampOf(a.ToTime),
			Rows: a.Rows, Dropped: a.Dropped, DurationMs: a.DurationMs, Status: a.Status, Reason: a.Reason,
			Export: a.Export, Native: a.Native, Unmask: a.Unmask,
		})
	}
	return out, nil
}
