package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// PipelineService 实现 CicdPipelineServiceHTTPServer。
type PipelineService struct {
	uc *biz.PipelineUsecase
}

// NewPipelineService new a PipelineService.
func NewPipelineService(uc *biz.PipelineUsecase) *PipelineService { return &PipelineService{uc: uc} }

func toPipelineInput(spec *v1.CicdPipelineSpec) biz.PipelineInput {
	return biz.PipelineInput{
		ProjectID: spec.GetProjectId(), AppID: spec.GetAppId(), Name: spec.GetName(), Source: spec.GetSource(), YAML: spec.GetYaml(), RepoPath: spec.GetRepoPath(),
		Variables: spec.GetVariables(), GroupName: spec.GetGroupName(), Tags: spec.GetTags(), Owner: spec.GetOwnerId(), Enabled: spec.GetEnabled(),
		IsMain: spec.GetIsMain(), Description: spec.GetDescription(), Badge: spec.GetBadge(), TemplateRef: spec.GetTemplateRef(), TemplateParams: spec.GetTemplateParams(),
	}
}

func toProtoPipeline(p *biz.Pipeline) *v1.CicdPipeline {
	out := &v1.CicdPipeline{
		Id: p.ID,
		Spec: &v1.CicdPipelineSpec{
			ProjectId: p.ProjectID, AppId: p.AppID, Name: p.Name, Source: p.Source, Yaml: p.YAML, RepoPath: p.RepoPath, Variables: p.Variables,
			GroupName: p.GroupName, Tags: p.Tags, OwnerId: p.Owner, Enabled: p.Enabled, IsMain: p.IsMain, Description: p.Description, Badge: p.BadgeToken != "",
			TemplateRef: p.TemplateRef, TemplateParams: p.TemplateParams,
		},
		ProjectName: p.ProjectName, AppName: p.AppName, OwnerName: p.OwnerName, LintError: p.LintError, Favorite: p.Favorite, HasToken: p.HasToken,
		IsRelease: p.IsRelease, NextTime: protoTime(p.NextTime), Version: p.Version, CreateTime: timestamppb.New(p.CreateTime), UpdateTime: timestamppb.New(p.UpdateTime),
		BadgeUrl: p.BadgeURL, TemplateUpgradeAvailable: p.TemplateUpgradeAvailable,
	}
	if p.Spec != nil {
		out.SpecJson = jsonStruct(p.Spec)
	}
	for _, r := range p.Recent {
		out.Recent = append(out.Recent, toProtoRunBrief(r))
	}
	return out
}

// ListCicdPipelines implements proto CicdPipelineService/ListCicdPipelines.
func (s *PipelineService) ListCicdPipelines(ctx context.Context, req *v1.ListCicdPipelinesRequest) (*v1.ListCicdPipelinesResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	filter := biz.PipelineFilter{
		ProjectID: req.GetProjectId(), AppID: req.GetAppId(), Keyword: req.GetKeyword(), GroupName: req.GetGroupName(), Tag: req.GetTag(), IncludeRelease: req.GetIncludeRelease(),
	}
	items, total, groups, err := s.uc.List(ctx, userID, filter, req.GetFavorite(), req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListCicdPipelinesResponse{Items: make([]*v1.CicdPipeline, 0, len(items)), Total: total, Groups: groups}
	for _, p := range items {
		resp.Items = append(resp.Items, toProtoPipeline(p))
	}
	return resp, nil
}

// GetCicdPipeline implements proto CicdPipelineService/GetCicdPipeline.
func (s *PipelineService) GetCicdPipeline(ctx context.Context, req *v1.GetCicdPipelineRequest) (*v1.GetCicdPipelineResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	p, stats, err := s.uc.Get(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	resp := &v1.GetCicdPipelineResponse{Pipeline: toProtoPipeline(p)}
	if stats != nil {
		resp.Stats = &v1.CicdPipelineStats{
			Total: stats.Total, Succeeded: stats.Succeeded, Failed: stats.Failed, P50Seconds: stats.P50Seconds, P95Seconds: stats.P95Seconds, AvgQueueSeconds: stats.AvgQueueSeconds,
		}
	}
	return resp, nil
}

// CreateCicdPipeline implements proto CicdPipelineService/CreateCicdPipeline.
func (s *PipelineService) CreateCicdPipeline(ctx context.Context, req *v1.CreateCicdPipelineRequest) (*v1.CreateCicdPipelineResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	p, err := s.uc.Create(ctx, userID, toPipelineInput(req.GetSpec()))
	if err != nil {
		return nil, err
	}
	return &v1.CreateCicdPipelineResponse{Pipeline: toProtoPipeline(p)}, nil
}

// UpdateCicdPipeline implements proto CicdPipelineService/UpdateCicdPipeline.
func (s *PipelineService) UpdateCicdPipeline(ctx context.Context, req *v1.UpdateCicdPipelineRequest) (*v1.UpdateCicdPipelineResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	p, err := s.uc.Update(ctx, userID, req.GetId(), toPipelineInput(req.GetSpec()), req.GetVersion())
	if err != nil {
		return nil, err
	}
	return &v1.UpdateCicdPipelineResponse{Pipeline: toProtoPipeline(p)}, nil
}

// DeleteCicdPipeline implements proto CicdPipelineService/DeleteCicdPipeline.
func (s *PipelineService) DeleteCicdPipeline(ctx context.Context, req *v1.DeleteCicdPipelineRequest) (*v1.DeleteCicdPipelineResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.Delete(ctx, userID, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteCicdPipelineResponse{}, nil
}

// LintCicdPipeline implements proto CicdPipelineService/LintCicdPipeline.
func (s *PipelineService) LintCicdPipeline(ctx context.Context, req *v1.LintCicdPipelineRequest) (*v1.LintCicdPipelineResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	spec, issues := s.uc.Lint(ctx, userID, req.GetYaml())
	resp := &v1.LintCicdPipelineResponse{Ok: len(issues) == 0}
	for _, it := range issues {
		resp.Issues = append(resp.Issues, &v1.LintIssue{Line: int32(it.Line), Message: it.Message}) //nolint:gosec // 行号 ≤ MaxYAMLBytes
	}
	if spec != nil {
		resp.SpecJson = jsonStruct(spec)
	}
	return resp, nil
}

// RunCicdPipeline implements proto CicdPipelineService/RunCicdPipeline.
func (s *PipelineService) RunCicdPipeline(ctx context.Context, req *v1.RunCicdPipelineRequest) (*v1.RunCicdPipelineResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	run, err := s.uc.Run(ctx, userID, req.GetId(), req.GetRef(), structMap(req.GetInputs()))
	if err != nil {
		return nil, err
	}
	return &v1.RunCicdPipelineResponse{RunId: run.ID, Number: run.Number}, nil
}

// FavoriteCicdPipeline implements proto CicdPipelineService/FavoriteCicdPipeline.
func (s *PipelineService) FavoriteCicdPipeline(ctx context.Context, req *v1.FavoriteCicdPipelineRequest) (*v1.FavoriteCicdPipelineResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.Favorite(ctx, userID, req.GetId(), req.GetFavorite()); err != nil {
		return nil, err
	}
	return &v1.FavoriteCicdPipelineResponse{}, nil
}

// ResetCicdPipelineToken implements proto CicdPipelineService/ResetCicdPipelineToken.
func (s *PipelineService) ResetCicdPipelineToken(ctx context.Context, req *v1.ResetCicdPipelineTokenRequest) (*v1.ResetCicdPipelineTokenResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	token, url, err := s.uc.ResetToken(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.ResetCicdPipelineTokenResponse{Token: token, Url: url}, nil
}

// ListCicdTemplates implements proto CicdPipelineService/ListCicdTemplates.
func (s *PipelineService) ListCicdTemplates(ctx context.Context, req *v1.ListCicdTemplatesRequest) (*v1.ListCicdTemplatesResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, err := s.uc.Templates(ctx, userID, req.GetProjectId())
	if err != nil {
		return nil, err
	}
	resp := &v1.ListCicdTemplatesResponse{Items: make([]*v1.CicdTemplate, 0, len(items))}
	for _, t := range items {
		pt := &v1.CicdTemplate{Key: t.Key, Name: t.Name, Description: t.Description, Languages: t.Languages, Release: t.Release, Version: t.Version, Ref: t.Ref, Status: t.Status}
		for _, p := range t.Params {
			pt.Params = append(pt.Params, &v1.CicdTemplateParam{
				Code: p.Code, Name: p.Name, Type: p.Type, Required: p.Required, Default: p.Default, Options: p.Options, Description: p.Description,
			})
		}
		resp.Items = append(resp.Items, pt)
	}
	return resp, nil
}

// ListCicdPipelineRevisions implements proto CicdPipelineService/ListCicdPipelineRevisions.
func (s *PipelineService) ListCicdPipelineRevisions(ctx context.Context, req *v1.ListCicdPipelineRevisionsRequest) (*v1.ListCicdPipelineRevisionsResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, total, err := s.uc.Revisions(ctx, userID, req.GetId(), req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListCicdPipelineRevisionsResponse{Items: make([]*v1.CicdPipelineRevision, 0, len(items)), Total: total}
	for _, v := range items {
		resp.Items = append(resp.Items, &v1.CicdPipelineRevision{Id: v.ID, Version: v.Version, ActorId: v.Actor, ActorName: v.ActorName, CreateTime: timestamppb.New(v.CreateTime)})
	}
	return resp, nil
}

// GetCicdPipelineRevision implements proto CicdPipelineService/GetCicdPipelineRevision.
func (s *PipelineService) GetCicdPipelineRevision(ctx context.Context, req *v1.GetCicdPipelineRevisionRequest) (*v1.GetCicdPipelineRevisionResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	v, err := s.uc.Revision(ctx, userID, req.GetId(), req.GetRevisionId())
	if err != nil {
		return nil, err
	}
	return &v1.GetCicdPipelineRevisionResponse{Revision: &v1.CicdPipelineRevision{
		Id: v.ID, Version: v.Version, ActorId: v.Actor, ActorName: v.ActorName, CreateTime: timestamppb.New(v.CreateTime), Yaml: v.YAML,
	}}, nil
}

// RenderCicdTemplate implements proto CicdPipelineService/RenderCicdTemplate.
func (s *PipelineService) RenderCicdTemplate(ctx context.Context, req *v1.RenderCicdTemplateRequest) (*v1.RenderCicdTemplateResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	yaml, spec, ref, err := s.uc.RenderTemplate(ctx, userID, req.GetProjectId(), req.GetTemplate(), req.GetParams())
	if err != nil {
		return nil, err
	}
	return &v1.RenderCicdTemplateResponse{Yaml: yaml, SpecJson: jsonStruct(spec), Ref: ref}, nil
}

// UpgradeCicdPipelineTemplate implements proto CicdPipelineService/UpgradeCicdPipelineTemplate.
func (s *PipelineService) UpgradeCicdPipelineTemplate(ctx context.Context, req *v1.UpgradeCicdPipelineTemplateRequest) (*v1.UpgradeCicdPipelineTemplateResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	p, err := s.uc.UpgradeTemplate(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.UpgradeCicdPipelineTemplateResponse{Pipeline: toProtoPipeline(p)}, nil
}
