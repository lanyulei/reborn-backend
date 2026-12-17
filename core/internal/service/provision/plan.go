package service

import (
	"context"
	"time"

	v1 "github.com/lanyulei/reborn/backend/core/api/provision/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// PlanService 实现 ProvisionPlanServiceHTTPServer。普通批准与更高一级的批准是两个接口、两个权限码，
// 进的是同一个用例方法（elevated 不同）；撤回自己的与撤回任何人的同理。
type PlanService struct {
	uc *biz.PlanUsecase
}

// NewPlanService new a PlanService.
func NewPlanService(uc *biz.PlanUsecase) *PlanService { return &PlanService{uc: uc} }

func toProtoApprovals(in []biz.Approval) []*v1.ProvisionApproval {
	out := make([]*v1.ProvisionApproval, 0, len(in))
	for _, a := range in {
		out = append(out, &v1.ProvisionApproval{
			UserId: a.UserID, Elevated: a.Elevated, Approved: a.Approved, Comment: a.Comment, CreateTime: timestamppb.New(a.CreateTime),
		})
	}
	return out
}

func toProtoPlan(p *biz.Plan) *v1.ProvisionPlan {
	out := &v1.ProvisionPlan{
		Id: p.ID, StackId: p.StackID, StackName: p.StackName, RevisionId: p.RevisionID, RunId: p.RunID, Status: p.Status,
		Destroy: p.Destroy, BaseSerial: p.BaseSerial, Changeset: toProtoChangeSet(p.ChangeSet), ChangesetDigest: p.ChangeSetDigest,
		Counts: toProtoCounts(p.Counts), Guard: make([]*v1.ProvisionGuardFinding, 0, len(p.Guard)), Elevated: p.Elevated,
		PermitId: p.PermitID, ExpireTime: timestamppb.New(p.ExpireTime), ExecuteAfter: protoTime(p.ExecuteAfter),
		ApplyRunId: p.ApplyRunID, VoidReason: p.VoidReason, Creator: p.Creator, Version: p.Version,
		CreateTime: timestamppb.New(p.CreateTime), UpdateTime: timestamppb.New(p.UpdateTime), Approvals: toProtoApprovals(p.Approvals),
		Revert: p.Revert, Drift: toProtoChangeSet(p.Drift),
	}
	for _, g := range p.Guard {
		out.Guard = append(out.Guard, &v1.ProvisionGuardFinding{
			Level: g.Level, Rule: g.Rule, Address: g.Address, Detail: g.Detail, Count: g.Count, Cascade: g.Cascade,
		})
	}
	return out
}

// toProtoDependents 本计划的输出变更影响到的上层栈（与栈详情的「引用了本栈的上层栈」同一种结构）。
func toProtoDependents(in []biz.ReferenceTo) []*v1.ProvisionDependent {
	out := make([]*v1.ProvisionDependent, 0, len(in))
	for _, r := range in {
		out = append(out, &v1.ProvisionDependent{StackId: r.StackID, StackName: r.StackName, Variable: r.Variable, Output: r.Output})
	}
	return out
}

// ListProvisionPlans implements proto ProvisionPlanService/ListProvisionPlans（不含变更集与审批意见）。
func (s *PlanService) ListProvisionPlans(ctx context.Context, req *v1.ListProvisionPlansRequest) (*v1.ListProvisionPlansResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, total, err := s.uc.List(ctx, userID, biz.PlanFilter{
		StackID: req.GetStackId(), Status: req.GetStatus(), Page: req.GetPage(), PageSize: int64(req.GetPageSize()),
	})
	if err != nil {
		return nil, err
	}
	resp := &v1.ListProvisionPlansResponse{Items: make([]*v1.ProvisionPlan, 0, len(items)), Total: total}
	for _, p := range items {
		resp.Items = append(resp.Items, toProtoPlan(p))
	}
	return resp, nil
}

// GetProvisionPlan implements proto ProvisionPlanService/GetProvisionPlan.
func (s *PlanService) GetProvisionPlan(ctx context.Context, req *v1.GetProvisionPlanRequest) (*v1.GetProvisionPlanResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	p, err := s.uc.Get(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.GetProvisionPlanResponse{Plan: toProtoPlan(p), Dependents: toProtoDependents(p.Dependents)}, nil
}

// ApproveProvisionPlan implements proto ProvisionPlanService/ApproveProvisionPlan.
func (s *PlanService) ApproveProvisionPlan(ctx context.Context, req *v1.ApproveProvisionPlanRequest) (*v1.ApproveProvisionPlanResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	out, err := s.uc.Approve(ctx, userID, req.GetId(), false, req.GetComment(), req.GetConfirmName())
	if err != nil {
		return nil, err
	}
	return &v1.ApproveProvisionPlanResponse{Plan: toProtoPlan(out)}, nil
}

// ApproveProvisionPlanElevated implements proto ProvisionPlanService/ApproveProvisionPlanElevated（更高一级的批准）.
func (s *PlanService) ApproveProvisionPlanElevated(ctx context.Context, req *v1.ApproveProvisionPlanElevatedRequest) (*v1.ApproveProvisionPlanElevatedResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	out, err := s.uc.Approve(ctx, userID, req.GetId(), true, req.GetComment(), req.GetConfirmName())
	if err != nil {
		return nil, err
	}
	return &v1.ApproveProvisionPlanElevatedResponse{Plan: toProtoPlan(out)}, nil
}

// RejectProvisionPlan implements proto ProvisionPlanService/RejectProvisionPlan.
func (s *PlanService) RejectProvisionPlan(ctx context.Context, req *v1.RejectProvisionPlanRequest) (*v1.RejectProvisionPlanResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	out, err := s.uc.Reject(ctx, userID, req.GetId(), req.GetComment())
	if err != nil {
		return nil, err
	}
	return &v1.RejectProvisionPlanResponse{Plan: toProtoPlan(out)}, nil
}

// WithdrawProvisionPlan implements proto ProvisionPlanService/WithdrawProvisionPlan（只能撤回自己发起的）.
func (s *PlanService) WithdrawProvisionPlan(ctx context.Context, req *v1.WithdrawProvisionPlanRequest) (*v1.WithdrawProvisionPlanResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	out, err := s.uc.Withdraw(ctx, userID, req.GetId(), false)
	if err != nil {
		return nil, err
	}
	return &v1.WithdrawProvisionPlanResponse{Plan: toProtoPlan(out)}, nil
}

// WithdrawAnyProvisionPlan implements proto ProvisionPlanService/WithdrawAnyProvisionPlan（撤回任何人发起的）.
func (s *PlanService) WithdrawAnyProvisionPlan(ctx context.Context, req *v1.WithdrawAnyProvisionPlanRequest) (*v1.WithdrawAnyProvisionPlanResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	out, err := s.uc.Withdraw(ctx, userID, req.GetId(), true)
	if err != nil {
		return nil, err
	}
	return &v1.WithdrawAnyProvisionPlanResponse{Plan: toProtoPlan(out)}, nil
}

// PermitService 实现 ProvisionPermitServiceHTTPServer。
type PermitService struct {
	uc *biz.PermitUsecase
}

// NewPermitService new a PermitService.
func NewPermitService(uc *biz.PermitUsecase) *PermitService { return &PermitService{uc: uc} }

func toProtoPermit(p *biz.Permit) *v1.ProvisionPermit {
	out := &v1.ProvisionPermit{
		Id: p.ID, StackId: p.StackID, StackName: p.StackName, Status: p.Status, WholeStack: p.WholeStack,
		Targets: make([]*v1.ProvisionPermitTarget, 0, len(p.Targets)), Reason: p.Reason, BackupNote: p.BackupNote,
		ExpireTime: timestamppb.New(p.ExpireTime), UsedPlanId: p.UsedPlanID, Creator: p.Creator, Version: p.Version,
		CreateTime: timestamppb.New(p.CreateTime), UpdateTime: timestamppb.New(p.UpdateTime), Approvals: toProtoApprovals(p.Approvals),
	}
	for _, t := range p.Targets {
		out.Targets = append(out.Targets, &v1.ProvisionPermitTarget{Address: t.Address, ExternalId: t.ExternalID})
	}
	return out
}

// ListProvisionPermits implements proto ProvisionPermitService/ListProvisionPermits.
func (s *PermitService) ListProvisionPermits(ctx context.Context, req *v1.ListProvisionPermitsRequest) (*v1.ListProvisionPermitsResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, total, err := s.uc.List(ctx, userID, biz.PermitFilter{
		StackID: req.GetStackId(), Status: req.GetStatus(), Page: req.GetPage(), PageSize: int64(req.GetPageSize()),
	})
	if err != nil {
		return nil, err
	}
	resp := &v1.ListProvisionPermitsResponse{Items: make([]*v1.ProvisionPermit, 0, len(items)), Total: total}
	for _, p := range items {
		resp.Items = append(resp.Items, toProtoPermit(p))
	}
	return resp, nil
}

// GetProvisionPermit implements proto ProvisionPermitService/GetProvisionPermit.
func (s *PermitService) GetProvisionPermit(ctx context.Context, req *v1.GetProvisionPermitRequest) (*v1.GetProvisionPermitResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	p, err := s.uc.Get(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.GetProvisionPermitResponse{Permit: toProtoPermit(p)}, nil
}

// CreateProvisionPermit implements proto ProvisionPermitService/CreateProvisionPermit.
func (s *PermitService) CreateProvisionPermit(ctx context.Context, req *v1.CreateProvisionPermitRequest) (*v1.CreateProvisionPermitResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	out, err := s.uc.Create(ctx, userID, biz.PermitInput{
		StackID: req.GetStackId(), WholeStack: req.GetWholeStack(), Addresses: req.GetAddresses(), Reason: req.GetReason(),
		BackupNote: req.GetBackupNote(), TTL: time.Duration(req.GetTtlSeconds()) * time.Second,
	})
	if err != nil {
		return nil, err
	}
	return &v1.CreateProvisionPermitResponse{Permit: toProtoPermit(out)}, nil
}

// ApproveProvisionPermit implements proto ProvisionPermitService/ApproveProvisionPermit.
func (s *PermitService) ApproveProvisionPermit(ctx context.Context, req *v1.ApproveProvisionPermitRequest) (*v1.ApproveProvisionPermitResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	out, err := s.uc.Approve(ctx, userID, req.GetId(), false, req.GetComment(), req.GetConfirmName())
	if err != nil {
		return nil, err
	}
	return &v1.ApproveProvisionPermitResponse{Permit: toProtoPermit(out)}, nil
}

// ApproveProvisionPermitElevated implements proto ProvisionPermitService/ApproveProvisionPermitElevated（更高一级的批准）.
func (s *PermitService) ApproveProvisionPermitElevated(ctx context.Context, req *v1.ApproveProvisionPermitElevatedRequest) (*v1.ApproveProvisionPermitElevatedResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	out, err := s.uc.Approve(ctx, userID, req.GetId(), true, req.GetComment(), req.GetConfirmName())
	if err != nil {
		return nil, err
	}
	return &v1.ApproveProvisionPermitElevatedResponse{Permit: toProtoPermit(out)}, nil
}

// RejectProvisionPermit implements proto ProvisionPermitService/RejectProvisionPermit.
func (s *PermitService) RejectProvisionPermit(ctx context.Context, req *v1.RejectProvisionPermitRequest) (*v1.RejectProvisionPermitResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	out, err := s.uc.Reject(ctx, userID, req.GetId(), req.GetComment())
	if err != nil {
		return nil, err
	}
	return &v1.RejectProvisionPermitResponse{Permit: toProtoPermit(out)}, nil
}

// RevokeProvisionPermit implements proto ProvisionPermitService/RevokeProvisionPermit.
func (s *PermitService) RevokeProvisionPermit(ctx context.Context, req *v1.RevokeProvisionPermitRequest) (*v1.RevokeProvisionPermitResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	out, err := s.uc.Revoke(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.RevokeProvisionPermitResponse{Permit: toProtoPermit(out)}, nil
}
