package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/provision/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// 栈的拆分 / 合并：ProvisionStackService 的一部分，规则在 biz.TransferUsecase。

func toProtoTransfer(t *biz.Transfer) *v1.ProvisionTransfer {
	if t == nil {
		return nil
	}
	out := &v1.ProvisionTransfer{
		Id: t.ID, SourceStackId: t.SourceStackID, SourceStackName: t.SourceName, TargetStackId: t.TargetStackID,
		TargetStackName: t.TargetName, Status: t.Status, Step: t.Step, Items: make([]*v1.ProvisionTransferItem, 0, len(t.Items)),
		CurrentPlanId: t.CurrentPlanID, CurrentRunId: t.CurrentRunID, FailReason: t.FailReason, CreateUser: t.CreateUser,
		CreateTime: timestamppb.New(t.CreateTime), DoneTime: protoTime(t.DoneTime),
	}
	for _, it := range t.Items {
		out.Items = append(out.Items, &v1.ProvisionTransferItem{
			Source: it.Source, Target: it.Target, ExternalId: it.ExternalID, ResourceType: it.ResourceType,
		})
	}
	return out
}

// toTransferInput 发起迁移的请求 → 用例入参（纯函数）。
func toTransferInput(req *v1.CreateProvisionTransferRequest) biz.TransferInput {
	in := biz.TransferInput{
		SourceStackID: req.GetSourceStackId(), TargetStackID: req.GetTargetStackId(),
		Items: make([]biz.TransferInputItem, 0, len(req.GetItems())),
	}
	for _, it := range req.GetItems() {
		in.Items = append(in.Items, biz.TransferInputItem{Source: it.GetSource(), Target: it.GetTarget()})
	}
	return in
}

// ListProvisionTransfers implements proto ProvisionStackService/ListProvisionTransfers（只列当前用户可见的）。
func (s *StackService) ListProvisionTransfers(ctx context.Context, req *v1.ListProvisionTransfersRequest) (*v1.ListProvisionTransfersResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, err := s.transfers.List(ctx, userID, req.GetStackId(), int(req.GetLimit()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListProvisionTransfersResponse{Items: make([]*v1.ProvisionTransfer, 0, len(items))}
	for _, t := range items {
		resp.Items = append(resp.Items, toProtoTransfer(t))
	}
	return resp, nil
}

// GetProvisionTransfer implements proto ProvisionStackService/GetProvisionTransfer.
func (s *StackService) GetProvisionTransfer(ctx context.Context, req *v1.GetProvisionTransferRequest) (*v1.GetProvisionTransferResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	t, err := s.transfers.Get(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.GetProvisionTransferResponse{Transfer: toProtoTransfer(t)}, nil
}

// CreateProvisionTransfer implements proto ProvisionStackService/CreateProvisionTransfer.
func (s *StackService) CreateProvisionTransfer(ctx context.Context, req *v1.CreateProvisionTransferRequest) (*v1.CreateProvisionTransferResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	t, err := s.transfers.Create(ctx, userID, toTransferInput(req))
	if err != nil {
		return nil, err
	}
	return &v1.CreateProvisionTransferResponse{Transfer: toProtoTransfer(t)}, nil
}

// AbortProvisionTransfer implements proto ProvisionStackService/AbortProvisionTransfer：返回终止之后的迁移。
func (s *StackService) AbortProvisionTransfer(ctx context.Context, req *v1.AbortProvisionTransferRequest) (*v1.AbortProvisionTransferResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	t, err := s.transfers.Abort(ctx, userID, req.GetId(), req.GetReason())
	if err != nil {
		return nil, err
	}
	return &v1.AbortProvisionTransferResponse{Transfer: toProtoTransfer(t)}, nil
}
