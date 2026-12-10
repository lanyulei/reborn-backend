package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// ProjectService 实现 CicdProjectServiceHTTPServer（项目 / 环境 / 数据范围）。
type ProjectService struct {
	uc     *biz.ProjectUsecase
	scopes *biz.ScopeUsecase
}

// NewProjectService new a ProjectService.
func NewProjectService(uc *biz.ProjectUsecase, scopes *biz.ScopeUsecase) *ProjectService {
	return &ProjectService{uc: uc, scopes: scopes}
}

func toProtoProject(p *biz.Project) *v1.CicdProject {
	return &v1.CicdProject{
		Id: p.ID,
		Spec: &v1.CicdProjectSpec{
			Name: p.Name, Code: p.Code, Description: p.Description, MaxConcurrent: p.MaxConcurrent, RetentionDays: p.RetentionDays, RetentionDaysMr: p.RetentionDaysMR, CacheQuotaMib: p.CacheQuotaMiB,
		},
		Level: p.Level, AppCount: p.AppCount, PipelineCount: p.PipelineCount, Version: p.Version,
		CreateTime: timestamppb.New(p.CreateTime), UpdateTime: timestamppb.New(p.UpdateTime),
		UpdateUserId: p.UpdateUser, UpdateUserName: p.UpdateUserName,
	}
}

func toProtoTargets(targets []biz.DeployTarget) []*v1.DeployTarget {
	out := make([]*v1.DeployTarget, 0, len(targets))
	for _, t := range targets {
		out = append(out, &v1.DeployTarget{Kind: t.Kind, ClusterId: t.ClusterID, Namespace: t.Namespace, ClusterName: t.ClusterName, JobTemplateId: t.JobTemplateID, Params: t.Params})
	}
	return out
}

func toProtoEnvironment(e *biz.Environment) *v1.CicdEnvironment {
	spec := &v1.CicdEnvironmentSpec{
		Name: e.Name, Class: e.Class, Position: e.Position, ApprovalRequired: &e.ApprovalRequired, ApprovalTemplateId: e.ApprovalTemplateID,
		Targets: toProtoTargets(e.Targets), Variables: e.Variables, BatchSize: e.BatchSize, BatchPause: e.BatchPause,
		AutoRollback: e.AutoRollback, AutoRollbackWindowS: e.AutoRollbackWindowS,
	}
	return &v1.CicdEnvironment{
		Id: e.ID, ProjectId: e.ProjectID, Spec: spec, ApprovalTemplateName: e.ApprovalTemplateName,
		Locked: e.Locked(), LockUserId: e.LockUser, LockUserName: e.LockUserName, LockReason: e.LockReason, LockTime: protoTime(e.LockTime),
		Version: e.Version, CreateTime: timestamppb.New(e.CreateTime), UpdateTime: timestamppb.New(e.UpdateTime),
	}
}

func toProtoEnvironments(items []*biz.Environment) []*v1.CicdEnvironment {
	out := make([]*v1.CicdEnvironment, 0, len(items))
	for _, e := range items {
		out = append(out, toProtoEnvironment(e))
	}
	return out
}

func toEnvironmentInput(spec *v1.CicdEnvironmentSpec) biz.EnvironmentInput {
	in := biz.EnvironmentInput{
		Name: spec.GetName(), Class: spec.GetClass(), Position: spec.GetPosition(), ApprovalTemplateID: spec.GetApprovalTemplateId(), Variables: spec.GetVariables(),
		BatchSize: spec.GetBatchSize(), BatchPause: spec.GetBatchPause(),
		AutoRollback: spec.GetAutoRollback(), AutoRollbackWindowS: spec.GetAutoRollbackWindowS(),
	}
	if spec.ApprovalRequired != nil {
		v := spec.GetApprovalRequired()
		in.ApprovalRequired = &v
	}
	for _, t := range spec.GetTargets() {
		in.Targets = append(in.Targets, biz.DeployTarget{Kind: t.GetKind(), ClusterID: t.GetClusterId(), Namespace: t.GetNamespace(), JobTemplateID: t.GetJobTemplateId(), Params: t.GetParams()})
	}
	return in
}

func toProjectInput(spec *v1.CicdProjectSpec) biz.ProjectInput {
	return biz.ProjectInput{
		Name: spec.GetName(), Code: spec.GetCode(), Description: spec.GetDescription(), MaxConcurrent: spec.GetMaxConcurrent(), RetentionDays: spec.GetRetentionDays(),
		RetentionDaysMR: spec.GetRetentionDaysMr(), CacheQuotaMiB: spec.GetCacheQuotaMib(),
	}
}

// ListCicdProjects implements proto CicdProjectService/ListCicdProjects.
func (s *ProjectService) ListCicdProjects(ctx context.Context, req *v1.ListCicdProjectsRequest) (*v1.ListCicdProjectsResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, total, err := s.uc.List(ctx, userID, req.GetKeyword(), req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListCicdProjectsResponse{Items: make([]*v1.CicdProject, 0, len(items)), Total: total}
	for _, p := range items {
		resp.Items = append(resp.Items, toProtoProject(p))
	}
	return resp, nil
}

// ListCicdProjectOptions implements proto CicdProjectService/ListCicdProjectOptions.
func (s *ProjectService) ListCicdProjectOptions(ctx context.Context, _ *v1.ListCicdProjectOptionsRequest) (*v1.ListCicdProjectOptionsResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, err := s.uc.Options(ctx, userID)
	if err != nil {
		return nil, err
	}
	resp := &v1.ListCicdProjectOptionsResponse{Items: make([]*v1.CicdProjectOption, 0, len(items))}
	for _, p := range items {
		resp.Items = append(resp.Items, &v1.CicdProjectOption{Id: p.ID, Name: p.Name, Code: p.Code, Level: p.Level})
	}
	return resp, nil
}

// GetCicdProject implements proto CicdProjectService/GetCicdProject.
func (s *ProjectService) GetCicdProject(ctx context.Context, req *v1.GetCicdProjectRequest) (*v1.GetCicdProjectResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	p, envs, err := s.uc.Get(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.GetCicdProjectResponse{Project: toProtoProject(p), Environments: toProtoEnvironments(envs)}, nil
}

// CreateCicdProject implements proto CicdProjectService/CreateCicdProject.
func (s *ProjectService) CreateCicdProject(ctx context.Context, req *v1.CreateCicdProjectRequest) (*v1.CreateCicdProjectResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	p, err := s.uc.Create(ctx, userID, toProjectInput(req.GetSpec()))
	if err != nil {
		return nil, err
	}
	return &v1.CreateCicdProjectResponse{Project: toProtoProject(p)}, nil
}

// UpdateCicdProject implements proto CicdProjectService/UpdateCicdProject.
func (s *ProjectService) UpdateCicdProject(ctx context.Context, req *v1.UpdateCicdProjectRequest) (*v1.UpdateCicdProjectResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	p, err := s.uc.Update(ctx, userID, req.GetId(), toProjectInput(req.GetSpec()), req.GetVersion())
	if err != nil {
		return nil, err
	}
	return &v1.UpdateCicdProjectResponse{Project: toProtoProject(p)}, nil
}

// DeleteCicdProject implements proto CicdProjectService/DeleteCicdProject.
func (s *ProjectService) DeleteCicdProject(ctx context.Context, req *v1.DeleteCicdProjectRequest) (*v1.DeleteCicdProjectResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.Delete(ctx, userID, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteCicdProjectResponse{}, nil
}

// ListCicdEnvironments implements proto CicdProjectService/ListCicdEnvironments.
func (s *ProjectService) ListCicdEnvironments(ctx context.Context, req *v1.ListCicdEnvironmentsRequest) (*v1.ListCicdEnvironmentsResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	_, envs, err := s.uc.Get(ctx, userID, req.GetProjectId())
	if err != nil {
		return nil, err
	}
	return &v1.ListCicdEnvironmentsResponse{Items: toProtoEnvironments(envs)}, nil
}

// CreateCicdEnvironment implements proto CicdProjectService/CreateCicdEnvironment.
func (s *ProjectService) CreateCicdEnvironment(ctx context.Context, req *v1.CreateCicdEnvironmentRequest) (*v1.CreateCicdEnvironmentResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	e, err := s.uc.CreateEnvironment(ctx, userID, req.GetProjectId(), toEnvironmentInput(req.GetSpec()))
	if err != nil {
		return nil, err
	}
	return &v1.CreateCicdEnvironmentResponse{Environment: toProtoEnvironment(e)}, nil
}

// UpdateCicdEnvironment implements proto CicdProjectService/UpdateCicdEnvironment.
func (s *ProjectService) UpdateCicdEnvironment(ctx context.Context, req *v1.UpdateCicdEnvironmentRequest) (*v1.UpdateCicdEnvironmentResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	e, err := s.uc.UpdateEnvironment(ctx, userID, req.GetId(), toEnvironmentInput(req.GetSpec()), req.GetVersion())
	if err != nil {
		return nil, err
	}
	return &v1.UpdateCicdEnvironmentResponse{Environment: toProtoEnvironment(e)}, nil
}

// DeleteCicdEnvironment implements proto CicdProjectService/DeleteCicdEnvironment.
func (s *ProjectService) DeleteCicdEnvironment(ctx context.Context, req *v1.DeleteCicdEnvironmentRequest) (*v1.DeleteCicdEnvironmentResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.DeleteEnvironment(ctx, userID, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteCicdEnvironmentResponse{}, nil
}

// LockCicdEnvironment implements proto CicdProjectService/LockCicdEnvironment.
func (s *ProjectService) LockCicdEnvironment(ctx context.Context, req *v1.LockCicdEnvironmentRequest) (*v1.LockCicdEnvironmentResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	e, err := s.uc.Lock(ctx, userID, req.GetId(), req.GetLocked(), req.GetReason())
	if err != nil {
		return nil, err
	}
	return &v1.LockCicdEnvironmentResponse{Environment: toProtoEnvironment(e)}, nil
}

func toProtoScopes(items []*biz.RoleScope) []*v1.CicdRoleScopeItem {
	out := make([]*v1.CicdRoleScopeItem, 0, len(items))
	for _, it := range items {
		out = append(out, &v1.CicdRoleScopeItem{ProjectId: it.ProjectID, ProjectName: it.ProjectName, Level: it.Level})
	}
	return out
}

// GetCicdRoleScope implements proto CicdProjectService/GetCicdRoleScope.
func (s *ProjectService) GetCicdRoleScope(ctx context.Context, req *v1.GetCicdRoleScopeRequest) (*v1.GetCicdRoleScopeResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, err := s.scopes.Get(ctx, userID, req.GetRoleId())
	if err != nil {
		return nil, err
	}
	return &v1.GetCicdRoleScopeResponse{Items: toProtoScopes(items)}, nil
}

// ReplaceCicdRoleScope implements proto CicdProjectService/ReplaceCicdRoleScope.
func (s *ProjectService) ReplaceCicdRoleScope(ctx context.Context, req *v1.ReplaceCicdRoleScopeRequest) (*v1.ReplaceCicdRoleScopeResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	in := make([]*biz.RoleScope, 0, len(req.GetItems()))
	for _, it := range req.GetItems() {
		in = append(in, &biz.RoleScope{ProjectID: it.GetProjectId(), Level: it.GetLevel()})
	}
	items, err := s.scopes.Replace(ctx, userID, req.GetRoleId(), in)
	if err != nil {
		return nil, err
	}
	return &v1.ReplaceCicdRoleScopeResponse{Items: toProtoScopes(items)}, nil
}

// SetCicdProjectRoleScope implements proto CicdProjectService/SetCicdProjectRoleScope.
func (s *ProjectService) SetCicdProjectRoleScope(ctx context.Context, req *v1.SetCicdProjectRoleScopeRequest) (*v1.SetCicdProjectRoleScopeResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	item, err := s.scopes.SetProject(ctx, userID, req.GetRoleId(), req.GetProjectId(), req.GetLevel())
	if err != nil {
		return nil, err
	}
	return &v1.SetCicdProjectRoleScopeResponse{Item: &v1.CicdRoleScopeItem{ProjectId: item.ProjectID, ProjectName: item.ProjectName, Level: item.Level}}, nil
}

// DeleteCicdProjectRoleScope implements proto CicdProjectService/DeleteCicdProjectRoleScope.
func (s *ProjectService) DeleteCicdProjectRoleScope(ctx context.Context, req *v1.DeleteCicdProjectRoleScopeRequest) (*v1.DeleteCicdProjectRoleScopeResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.scopes.RemoveProject(ctx, userID, req.GetRoleId(), req.GetProjectId()); err != nil {
		return nil, err
	}
	return &v1.DeleteCicdProjectRoleScopeResponse{}, nil
}
