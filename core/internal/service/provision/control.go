package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/provision/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// ControlService 实现 ProvisionControlServiceHTTPServer。
type ControlService struct {
	uc *biz.ControlUsecase
}

// NewControlService new a ControlService.
func NewControlService(uc *biz.ControlUsecase) *ControlService { return &ControlService{uc: uc} }

func toProtoControl(c *biz.Control) *v1.ProvisionControl {
	return &v1.ProvisionControl{
		Paused: c.Paused, PauseReason: c.PauseReason, PauseUser: c.PauseUser, PauseTime: protoTime(c.PauseTime),
		RecoveryEpoch: c.RecoveryEpoch, RecoveryUser: c.RecoveryUser, RecoveryTime: protoTime(c.RecoveryTime),
	}
}

// GetProvisionControl implements proto ProvisionControlService/GetProvisionControl.
func (s *ControlService) GetProvisionControl(ctx context.Context, _ *v1.GetProvisionControlRequest) (*v1.GetProvisionControlResponse, error) {
	c, runners, err := s.uc.Get(ctx)
	if err != nil {
		return nil, err
	}
	return &v1.GetProvisionControlResponse{
		Control: toProtoControl(c), Runners: &v1.ProvisionRunnerSummary{Registered: runners.Registered, Online: runners.Online},
	}, nil
}

// PauseProvision implements proto ProvisionControlService/PauseProvision.
func (s *ControlService) PauseProvision(ctx context.Context, req *v1.PauseProvisionRequest) (*v1.PauseProvisionResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	out, err := s.uc.Pause(ctx, userID, req.GetReason())
	if err != nil {
		return nil, err
	}
	return &v1.PauseProvisionResponse{Control: toProtoControl(out)}, nil
}

// ResumeProvision implements proto ProvisionControlService/ResumeProvision.
func (s *ControlService) ResumeProvision(ctx context.Context, _ *v1.ResumeProvisionRequest) (*v1.ResumeProvisionResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	out, err := s.uc.Resume(ctx, userID)
	if err != nil {
		return nil, err
	}
	return &v1.ResumeProvisionResponse{Control: toProtoControl(out)}, nil
}

// DeclareProvisionRecovery implements proto ProvisionControlService/DeclareProvisionRecovery（须输入确认文本）.
func (s *ControlService) DeclareProvisionRecovery(ctx context.Context, req *v1.DeclareProvisionRecoveryRequest) (*v1.DeclareProvisionRecoveryResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	out, err := s.uc.DeclareRecovery(ctx, userID, req.GetConfirm(), req.GetExpectEpoch())
	if err != nil {
		return nil, err
	}
	return &v1.DeclareProvisionRecoveryResponse{Control: toProtoControl(out)}, nil
}

// SubmitProvisionRecoveryChecks implements proto ProvisionControlService/SubmitProvisionRecoveryChecks（恢复后的一致性检查）.
func (s *ControlService) SubmitProvisionRecoveryChecks(ctx context.Context, _ *v1.SubmitProvisionRecoveryChecksRequest) (*v1.SubmitProvisionRecoveryChecksResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	submitted, skipped, err := s.uc.RecoveryChecks(ctx, userID)
	if err != nil {
		return nil, err
	}
	return &v1.SubmitProvisionRecoveryChecksResponse{Submitted: submitted, Skipped: skipped}, nil
}

// PendingStateService 实现 ProvisionPendingStateServiceHTTPServer。
type PendingStateService struct {
	uc *biz.PendingStateUsecase
}

// NewPendingStateService new a PendingStateService.
func NewPendingStateService(uc *biz.PendingStateUsecase) *PendingStateService {
	return &PendingStateService{uc: uc}
}

// toProtoPendingState 只有元数据：状态文件内容不出库。
func toProtoPendingState(p *biz.PendingState) *v1.ProvisionPendingState {
	return &v1.ProvisionPendingState{
		Id: p.ID, StackId: p.StackID, RunId: p.RunID, Status: p.Status, Reason: p.Reason, Lineage: p.Lineage,
		ExecutorSerial: p.ExecutorSerial, Sha256: p.SHA256, Size: p.Size, ResourceCount: p.ResourceCount,
		ReviewUser: p.ReviewUser, ReviewNote: p.ReviewNote, ReviewTime: protoTime(p.ReviewTime), CreateTime: timestamppb.New(p.CreateTime),
	}
}

// ListProvisionPendingStates implements proto ProvisionPendingStateService/ListProvisionPendingStates.
func (s *PendingStateService) ListProvisionPendingStates(ctx context.Context, req *v1.ListProvisionPendingStatesRequest) (*v1.ListProvisionPendingStatesResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, total, err := s.uc.List(ctx, userID, biz.PendingStateFilter{
		StackID: req.GetStackId(), Status: req.GetStatus(), Page: req.GetPage(), PageSize: int64(req.GetPageSize()),
	})
	if err != nil {
		return nil, err
	}
	resp := &v1.ListProvisionPendingStatesResponse{Items: make([]*v1.ProvisionPendingState, 0, len(items)), Total: total}
	for _, p := range items {
		resp.Items = append(resp.Items, toProtoPendingState(p))
	}
	return resp, nil
}

// GetProvisionPendingState implements proto ProvisionPendingStateService/GetProvisionPendingState.
func (s *PendingStateService) GetProvisionPendingState(ctx context.Context, req *v1.GetProvisionPendingStateRequest) (*v1.GetProvisionPendingStateResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	p, err := s.uc.Get(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.GetProvisionPendingStateResponse{PendingState: toProtoPendingState(p)}, nil
}

// ApproveProvisionPendingState implements proto ProvisionPendingStateService/ApproveProvisionPendingState.
func (s *PendingStateService) ApproveProvisionPendingState(ctx context.Context, req *v1.ApproveProvisionPendingStateRequest) (*v1.ApproveProvisionPendingStateResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	out, err := s.uc.Approve(ctx, userID, req.GetId(), req.GetNote())
	if err != nil {
		return nil, err
	}
	return &v1.ApproveProvisionPendingStateResponse{PendingState: toProtoPendingState(out)}, nil
}

// DiscardProvisionPendingState implements proto ProvisionPendingStateService/DiscardProvisionPendingState.
func (s *PendingStateService) DiscardProvisionPendingState(ctx context.Context, req *v1.DiscardProvisionPendingStateRequest) (*v1.DiscardProvisionPendingStateResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	out, err := s.uc.Discard(ctx, userID, req.GetId(), req.GetNote())
	if err != nil {
		return nil, err
	}
	return &v1.DiscardProvisionPendingStateResponse{PendingState: toProtoPendingState(out)}, nil
}
