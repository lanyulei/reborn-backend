package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/provision/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// 状态操作清单（存量资源导入、移出而不销毁）：ProvisionStackService 的一部分，规则在 biz.StateOpUsecase。

func toProtoStateOp(op *biz.StateOp) *v1.ProvisionStateOp {
	if op == nil {
		return nil
	}
	return &v1.ProvisionStateOp{
		Id: op.ID, Kind: op.Kind, Address: op.Address, ResourceType: op.ResourceType, ExternalId: op.ExternalID,
		Source: op.Source, Status: op.Status, PlanId: op.PlanID, DriftId: op.DriftID, FailReason: op.FailReason,
		Note: op.Note, CreateUser: op.CreateUser, CreateTime: timestamppb.New(op.CreateTime),
	}
}

// toStateOpInput 导入请求 → 用例入参（纯函数）。
func toStateOpInput(req *v1.ImportProvisionResourceRequest) biz.StateOpInput {
	return biz.StateOpInput{Address: req.GetAddress(), ExternalID: req.GetExternalId(), Note: req.GetNote()}
}

// ListProvisionStateOps implements proto ProvisionStackService/ListProvisionStateOps.
func (s *StackService) ListProvisionStateOps(ctx context.Context, req *v1.ListProvisionStateOpsRequest) (*v1.ListProvisionStateOpsResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, err := s.ops.List(ctx, userID, req.GetStackId(), req.GetOpen())
	if err != nil {
		return nil, err
	}
	resp := &v1.ListProvisionStateOpsResponse{Items: make([]*v1.ProvisionStateOp, 0, len(items))}
	for _, op := range items {
		resp.Items = append(resp.Items, toProtoStateOp(op))
	}
	return resp, nil
}

// ImportProvisionResource implements proto ProvisionStackService/ImportProvisionResource.
func (s *StackService) ImportProvisionResource(ctx context.Context, req *v1.ImportProvisionResourceRequest) (*v1.ImportProvisionResourceResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	op, err := s.ops.AddImport(ctx, userID, req.GetStackId(), toStateOpInput(req), req.GetResourceType())
	if err != nil {
		return nil, err
	}
	return &v1.ImportProvisionResourceResponse{Op: toProtoStateOp(op)}, nil
}

// ForgetProvisionResource implements proto ProvisionStackService/ForgetProvisionResource（须输入栈名确认）。
func (s *StackService) ForgetProvisionResource(ctx context.Context, req *v1.ForgetProvisionResourceRequest) (*v1.ForgetProvisionResourceResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	op, err := s.ops.AddForget(ctx, userID, req.GetStackId(), req.GetAddress(), req.GetConfirmName(), req.GetNote())
	if err != nil {
		return nil, err
	}
	return &v1.ForgetProvisionResourceResponse{Op: toProtoStateOp(op)}, nil
}

// DeleteProvisionStateOp implements proto ProvisionStackService/DeleteProvisionStateOp.
func (s *StackService) DeleteProvisionStateOp(ctx context.Context, req *v1.DeleteProvisionStateOpRequest) (*v1.DeleteProvisionStateOpResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.ops.Delete(ctx, userID, req.GetStackId(), req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteProvisionStateOpResponse{}, nil
}

// ImportProvisionOrphan implements proto ProvisionStackService/ImportProvisionOrphan。
func (s *StackService) ImportProvisionOrphan(ctx context.Context, req *v1.ImportProvisionOrphanRequest) (*v1.ImportProvisionOrphanResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	op, err := s.ops.ImportOrphan(ctx, userID, req.GetStackId(), req.GetDriftId())
	if err != nil {
		return nil, err
	}
	return &v1.ImportProvisionOrphanResponse{Op: toProtoStateOp(op)}, nil
}
