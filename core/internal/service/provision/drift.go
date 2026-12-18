package service

import (
	"context"
	"encoding/json"

	v1 "github.com/lanyulei/reborn/backend/core/api/provision/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// DriftService 实现 ProvisionDriftServiceHTTPServer。
type DriftService struct {
	uc    *biz.DriftUsecase
	audit *biz.AuditUsecase
}

// NewDriftService new a DriftService.
func NewDriftService(uc *biz.DriftUsecase, audit *biz.AuditUsecase) *DriftService {
	return &DriftService{uc: uc, audit: audit}
}

func toProtoDrift(d *biz.Drift) *v1.ProvisionDrift {
	return &v1.ProvisionDrift{
		Id: d.ID, StackId: d.StackID, StackName: d.StackName, Kind: d.Kind, Source: d.Source, Certainty: d.Certainty,
		Status: d.Status, Address: d.Address, ResourceType: d.ResourceType, ExternalId: d.ExternalID, Action: d.Action,
		Attributes: d.Attributes, Detail: string(d.Detail), RunId: d.RunID, SeenCount: d.SeenCount,
		FirstTime: timestamppb.New(d.FirstTime), LastTime: timestamppb.New(d.LastTime), Resolution: d.Resolution,
		ResolutionId: d.ResolutionID, ResolveUser: d.ResolveUser, ResolveNote: d.ResolveNote, ResolveTime: protoTime(d.ResolveTime),
		AdoptValues: jsonObjectText(d.AdoptValues), AdoptBlocker: d.AdoptBlocker,
	}
}

// jsonObjectText 变量名到 JSON 值的映射编成对象文本；空映射为 "{}"。
func jsonObjectText(m map[string]json.RawMessage) string {
	if len(m) == 0 {
		return "{}"
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return "{}"
	}
	return string(raw)
}

func toProtoResolution(r *biz.Resolution) *v1.ProvisionDriftResolution {
	out := &v1.ProvisionDriftResolution{
		Id: r.ID, StackId: r.StackID, StackName: r.StackName, Kind: r.Kind, Status: r.Status, DriftIds: r.DriftIDs,
		Waivers: make([]*v1.ProvisionWaiverGroup, 0, len(r.Waivers)), Reason: r.Reason, FailReason: r.FailReason,
		RequestUser: r.RequestUser, ReviewUser: r.ReviewUser, ReviewNote: r.ReviewNote, ReviewTime: protoTime(r.ReviewTime),
		RunId: r.RunID, PlanId: r.PlanID, CreateTime: timestamppb.New(r.CreateTime), DoneTime: protoTime(r.DoneTime),
		Variables: jsonObjectText(r.Variables), RevisionId: r.RevisionID,
	}
	for _, w := range r.Waivers {
		out.Waivers = append(out.Waivers, &v1.ProvisionWaiverGroup{Address: w.Address, Attributes: w.Attributes})
	}
	return out
}

// ListProvisionDrifts implements proto ProvisionDriftService/ListProvisionDrifts.
func (s *DriftService) ListProvisionDrifts(ctx context.Context, req *v1.ListProvisionDriftsRequest) (*v1.ListProvisionDriftsResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, total, err := s.uc.List(ctx, userID, biz.DriftFilter{
		StackID: req.GetStackId(), Status: req.GetStatus(), Kind: req.GetKind(), Page: req.GetPage(), PageSize: int64(req.GetPageSize()),
	})
	if err != nil {
		return nil, err
	}
	resp := &v1.ListProvisionDriftsResponse{Items: make([]*v1.ProvisionDrift, 0, len(items)), Total: total}
	for _, d := range items {
		resp.Items = append(resp.Items, toProtoDrift(d))
	}
	return resp, nil
}

// ListProvisionDriftResolutions implements proto ProvisionDriftService/ListProvisionDriftResolutions.
func (s *DriftService) ListProvisionDriftResolutions(ctx context.Context, req *v1.ListProvisionDriftResolutionsRequest) (*v1.ListProvisionDriftResolutionsResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, total, err := s.uc.ListResolutions(ctx, userID, biz.ResolutionFilter{
		StackID: req.GetStackId(), Status: req.GetStatus(), Page: req.GetPage(), PageSize: int64(req.GetPageSize()),
	})
	if err != nil {
		return nil, err
	}
	resp := &v1.ListProvisionDriftResolutionsResponse{Items: make([]*v1.ProvisionDriftResolution, 0, len(items)), Total: total}
	for _, r := range items {
		resp.Items = append(resp.Items, toProtoResolution(r))
	}
	return resp, nil
}

// RequestProvisionDriftResolution implements proto ProvisionDriftService/RequestProvisionDriftResolution.
func (s *DriftService) RequestProvisionDriftResolution(ctx context.Context, req *v1.RequestProvisionDriftResolutionRequest) (*v1.RequestProvisionDriftResolutionResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	out, err := s.uc.Request(ctx, userID, biz.ResolveInput{
		StackID: req.GetStackId(), Kind: req.GetKind(), Reason: req.GetReason(), DriftIDs: req.GetDriftIds(),
	})
	if err != nil {
		return nil, err
	}
	return &v1.RequestProvisionDriftResolutionResponse{Resolution: toProtoResolution(out)}, nil
}

// ApproveProvisionDriftResolution implements proto ProvisionDriftService/ApproveProvisionDriftResolution.
func (s *DriftService) ApproveProvisionDriftResolution(ctx context.Context, req *v1.ApproveProvisionDriftResolutionRequest) (*v1.ApproveProvisionDriftResolutionResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	out, err := s.uc.Approve(ctx, userID, req.GetId(), req.GetNote())
	if err != nil {
		return nil, err
	}
	return &v1.ApproveProvisionDriftResolutionResponse{Resolution: toProtoResolution(out)}, nil
}

// RejectProvisionDriftResolution implements proto ProvisionDriftService/RejectProvisionDriftResolution.
func (s *DriftService) RejectProvisionDriftResolution(ctx context.Context, req *v1.RejectProvisionDriftResolutionRequest) (*v1.RejectProvisionDriftResolutionResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	out, err := s.uc.Reject(ctx, userID, req.GetId(), req.GetNote(), false)
	if err != nil {
		return nil, err
	}
	return &v1.RejectProvisionDriftResolutionResponse{Resolution: toProtoResolution(out)}, nil
}

// CancelProvisionDriftResolution implements proto ProvisionDriftService/CancelProvisionDriftResolution（只能取消自己的）.
func (s *DriftService) CancelProvisionDriftResolution(ctx context.Context, req *v1.CancelProvisionDriftResolutionRequest) (*v1.CancelProvisionDriftResolutionResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	out, err := s.uc.Reject(ctx, userID, req.GetId(), "申请人取消", true)
	if err != nil {
		return nil, err
	}
	return &v1.CancelProvisionDriftResolutionResponse{Resolution: toProtoResolution(out)}, nil
}

// ListProvisionWaivers implements proto ProvisionDriftService/ListProvisionWaivers.
func (s *DriftService) ListProvisionWaivers(ctx context.Context, req *v1.ListProvisionWaiversRequest) (*v1.ListProvisionWaiversResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, err := s.uc.ListWaivers(ctx, userID, req.GetStackId())
	if err != nil {
		return nil, err
	}
	resp := &v1.ListProvisionWaiversResponse{Items: make([]*v1.ProvisionWaiver, 0, len(items))}
	for _, w := range items {
		resp.Items = append(resp.Items, &v1.ProvisionWaiver{
			Address: w.Address, Attribute: w.Attribute, ResolutionId: w.ResolutionID, CreateUser: w.CreateUser,
			CreateTime: timestamppb.New(w.CreateTime),
		})
	}
	return resp, nil
}

// RemoveProvisionWaiver implements proto ProvisionDriftService/RemoveProvisionWaiver.
func (s *DriftService) RemoveProvisionWaiver(ctx context.Context, req *v1.RemoveProvisionWaiverRequest) (*v1.RemoveProvisionWaiverResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.RemoveWaiver(ctx, userID, req.GetStackId(), req.GetAddress(), req.GetAttribute()); err != nil {
		return nil, err
	}
	return &v1.RemoveProvisionWaiverResponse{}, nil
}

// ListProvisionAuditCursors implements proto ProvisionDriftService/ListProvisionAuditCursors.
func (s *DriftService) ListProvisionAuditCursors(ctx context.Context, req *v1.ListProvisionAuditCursorsRequest) (*v1.ListProvisionAuditCursorsResponse, error) {
	items, err := s.audit.Cursors(ctx, req.GetAccountId())
	if err != nil {
		return nil, err
	}
	resp := &v1.ListProvisionAuditCursorsResponse{Items: make([]*v1.ProvisionAuditCursor, 0, len(items))}
	for _, c := range items {
		resp.Items = append(resp.Items, &v1.ProvisionAuditCursor{
			Region: c.Region, CursorTime: timestamppb.New(c.CursorTime), LastPullTime: protoTime(c.LastPullTime),
			LastError: c.LastError, FailCount: c.FailCount, Events: c.Events,
		})
	}
	return resp, nil
}
