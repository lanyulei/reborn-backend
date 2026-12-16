package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/provision/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// StackService 实现 ProvisionStackServiceHTTPServer。
type StackService struct {
	uc *biz.StackUsecase
}

// NewStackService new a StackService.
func NewStackService(uc *biz.StackUsecase) *StackService { return &StackService{uc: uc} }

func toProtoStack(s *biz.Stack) *v1.ProvisionStack {
	return &v1.ProvisionStack{
		Id: s.ID, Name: s.Name, Description: s.Description, TemplateId: s.TemplateID, AccountId: s.AccountID,
		Region: s.Region, Env: s.Env, Production: s.Production, Tier: s.Tier, OwnerUser: s.OwnerUser,
		DestroyProtect: s.DestroyProtect, ProtectOffUser: s.ProtectOffUser, Status: s.Status,
		CurrentRevisionId: s.CurrentRevisionID, ActiveRunId: s.ActiveRunID, ActivePlanId: s.ActivePlanID,
		StateSerial: s.StateSerial, ResourceCount: s.ResourceCount, FenceUntil: protoTime(s.FenceUntil),
		UnknownRunId: s.UnknownRunID, LastCheckTime: protoTime(s.LastCheckTime), RecoveryPending: s.RecoveryPending,
		Version: s.Version, CreateTime: timestamppb.New(s.CreateTime), UpdateTime: timestamppb.New(s.UpdateTime),
		TemplateName: s.TemplateName, AccountName: s.AccountName,
	}
}

// toProtoRevision 敏感变量只回显名字（sensitive_names），取值不出库。
func toProtoRevision(r *biz.Revision) *v1.ProvisionRevision {
	if r == nil {
		return nil
	}
	out := &v1.ProvisionRevision{
		Id: r.ID, StackId: r.StackID, Seq: r.Seq, TemplateVersionId: r.TemplateVersionID, Variables: textValues(r.Variables),
		SensitiveNames: r.SecretNames, Upgrade: r.Upgrade, Note: r.Note, CreateTime: timestamppb.New(r.CreateTime),
		CreateUser: r.CreateUser, Refs: make([]*v1.ProvisionReferenceSnapshot, 0, len(r.Refs)),
	}
	for _, ref := range r.Refs {
		out.Refs = append(out.Refs, &v1.ProvisionReferenceSnapshot{
			Variable: ref.Variable, SourceStackId: ref.SourceStackID, Output: ref.Output, StateSerial: ref.StateSerial, Digest: ref.Digest,
		})
	}
	return out
}

func toReferences(in []*v1.ProvisionReference) []biz.Reference {
	out := make([]biz.Reference, 0, len(in))
	for _, r := range in {
		out = append(out, biz.Reference{Variable: r.GetVariable(), SourceStackID: r.GetSourceStackId(), Output: r.GetOutput()})
	}
	return out
}

func toProtoReferences(in []biz.Reference) []*v1.ProvisionReference {
	out := make([]*v1.ProvisionReference, 0, len(in))
	for _, r := range in {
		out = append(out, &v1.ProvisionReference{Variable: r.Variable, SourceStackId: r.SourceStackID, Output: r.Output})
	}
	return out
}

// ListProvisionStacks implements proto ProvisionStackService/ListProvisionStacks.
func (s *StackService) ListProvisionStacks(ctx context.Context, req *v1.ListProvisionStacksRequest) (*v1.ListProvisionStacksResponse, error) {
	items, total, err := s.uc.List(ctx, biz.StackFilter{
		Keyword: req.GetKeyword(), AccountID: req.GetAccountId(), TemplateID: req.GetTemplateId(), Status: req.GetStatus(),
		Page: req.GetPage(), PageSize: int64(req.GetPageSize()),
	})
	if err != nil {
		return nil, err
	}
	resp := &v1.ListProvisionStacksResponse{Items: make([]*v1.ProvisionStack, 0, len(items)), Total: total}
	for _, item := range items {
		resp.Items = append(resp.Items, toProtoStack(item))
	}
	return resp, nil
}

// GetProvisionStack implements proto ProvisionStackService/GetProvisionStack.
func (s *StackService) GetProvisionStack(ctx context.Context, req *v1.GetProvisionStackRequest) (*v1.GetProvisionStackResponse, error) {
	d, err := s.uc.Get(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.GetProvisionStackResponse{
		Stack: toProtoStack(d.Stack), LatestRevision: toProtoRevision(d.Latest), References: toProtoReferences(d.References),
	}, nil
}

// CreateProvisionStack implements proto ProvisionStackService/CreateProvisionStack.
func (s *StackService) CreateProvisionStack(ctx context.Context, req *v1.CreateProvisionStackRequest) (*v1.CreateProvisionStackResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	stack, rev, err := s.uc.Create(ctx, userID, biz.StackCreate{
		Name: req.GetName(), Description: req.GetDescription(), TemplateID: req.GetTemplateId(),
		TemplateVersionID: req.GetTemplateVersionId(), AccountID: req.GetAccountId(), Region: req.GetRegion(), Env: req.GetEnv(),
		Production: req.GetProduction(), Tier: req.GetTier(), OwnerUser: req.GetOwnerUser(), DestroyProtect: req.GetDestroyProtect(),
		Variables: rawValues(req.GetVariables()), Secrets: rawValues(req.GetVariablesSecret()),
		References: toReferences(req.GetReferences()), Note: req.GetNote(),
	})
	if err != nil {
		return nil, err
	}
	return &v1.CreateProvisionStackResponse{Stack: toProtoStack(stack), Revision: toProtoRevision(rev)}, nil
}

// UpdateProvisionStack implements proto ProvisionStackService/UpdateProvisionStack.
func (s *StackService) UpdateProvisionStack(ctx context.Context, req *v1.UpdateProvisionStackRequest) (*v1.UpdateProvisionStackResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	stack, err := s.uc.Update(ctx, userID, req.GetId(), biz.StackUpdate{
		Description: req.GetDescription(), OwnerUser: req.GetOwnerUser(), Env: req.GetEnv(), Tier: req.GetTier(),
		DestroyProtect: req.GetDestroyProtect(),
	}, req.GetVersion())
	if err != nil {
		return nil, err
	}
	return &v1.UpdateProvisionStackResponse{Stack: toProtoStack(stack)}, nil
}

// DeleteProvisionStack implements proto ProvisionStackService/DeleteProvisionStack.
func (s *StackService) DeleteProvisionStack(ctx context.Context, req *v1.DeleteProvisionStackRequest) (*v1.DeleteProvisionStackResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.Delete(ctx, userID, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteProvisionStackResponse{}, nil
}

// SaveProvisionRevision implements proto ProvisionStackService/SaveProvisionRevision.
func (s *StackService) SaveProvisionRevision(ctx context.Context, req *v1.SaveProvisionRevisionRequest) (*v1.SaveProvisionRevisionResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	rev, err := s.uc.SaveRevision(ctx, userID, req.GetStackId(), biz.RevisionInput{
		TemplateVersionID: req.GetTemplateVersionId(), Variables: rawValues(req.GetVariables()),
		Secrets: rawValues(req.GetVariablesSecret()), Note: req.GetNote(),
	})
	if err != nil {
		return nil, err
	}
	return &v1.SaveProvisionRevisionResponse{Revision: toProtoRevision(rev)}, nil
}

// ListProvisionRevisions implements proto ProvisionStackService/ListProvisionRevisions.
func (s *StackService) ListProvisionRevisions(ctx context.Context, req *v1.ListProvisionRevisionsRequest) (*v1.ListProvisionRevisionsResponse, error) {
	items, total, err := s.uc.ListRevisions(ctx, req.GetStackId(), req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListProvisionRevisionsResponse{Items: make([]*v1.ProvisionRevision, 0, len(items)), Total: total}
	for _, r := range items {
		resp.Items = append(resp.Items, toProtoRevision(r))
	}
	return resp, nil
}

// SetProvisionReferences implements proto ProvisionStackService/SetProvisionReferences.
func (s *StackService) SetProvisionReferences(ctx context.Context, req *v1.SetProvisionReferencesRequest) (*v1.SetProvisionReferencesResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	refs, err := s.uc.SetReferences(ctx, userID, req.GetStackId(), toReferences(req.GetReferences()))
	if err != nil {
		return nil, err
	}
	return &v1.SetProvisionReferencesResponse{References: toProtoReferences(refs)}, nil
}

// ListProvisionStackResources implements proto ProvisionStackService/ListProvisionStackResources.
func (s *StackService) ListProvisionStackResources(ctx context.Context, req *v1.ListProvisionStackResourcesRequest) (*v1.ListProvisionStackResourcesResponse, error) {
	items, total, err := s.uc.ListResources(ctx, req.GetStackId(), req.GetKeyword(), req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListProvisionStackResourcesResponse{Items: make([]*v1.ProvisionStackResource, 0, len(items)), Total: total}
	for _, r := range items {
		resp.Items = append(resp.Items, &v1.ProvisionStackResource{
			Address: r.Address, Type: r.Type, Provider: r.Provider, ExternalId: r.ExternalID, UpdateTime: timestamppb.New(r.UpdateTime),
		})
	}
	return resp, nil
}

// ListProvisionStateVersions implements proto ProvisionStackService/ListProvisionStateVersions（只有元数据）。
func (s *StackService) ListProvisionStateVersions(ctx context.Context, req *v1.ListProvisionStateVersionsRequest) (*v1.ListProvisionStateVersionsResponse, error) {
	items, total, err := s.uc.ListStateVersions(ctx, req.GetStackId(), req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListProvisionStateVersionsResponse{Items: make([]*v1.ProvisionStateVersion, 0, len(items)), Total: total}
	for _, v := range items {
		resp.Items = append(resp.Items, &v1.ProvisionStateVersion{
			Id: v.ID, Serial: v.Serial, ExecutorSerial: v.ExecutorSerial, Lineage: v.Lineage, Sha256: v.SHA256, Size: v.Size,
			ResourceCount: v.ResourceCount, RunId: v.RunID, Final: v.Final, CreateTime: timestamppb.New(v.CreateTime),
		})
	}
	return resp, nil
}

// GetProvisionStackOutputs implements proto ProvisionStackService/GetProvisionStackOutputs。敏感输出没有值。
func (s *StackService) GetProvisionStackOutputs(ctx context.Context, req *v1.GetProvisionStackOutputsRequest) (*v1.GetProvisionStackOutputsResponse, error) {
	serial, outputs, err := s.uc.Outputs(ctx, req.GetStackId())
	if err != nil {
		return nil, err
	}
	resp := &v1.GetProvisionStackOutputsResponse{StateSerial: serial, Outputs: make([]*v1.ProvisionOutput, 0, len(outputs))}
	for _, o := range outputs {
		resp.Outputs = append(resp.Outputs, &v1.ProvisionOutput{Name: o.Name, Sensitive: o.Sensitive, Value: string(o.Value)})
	}
	return resp, nil
}
