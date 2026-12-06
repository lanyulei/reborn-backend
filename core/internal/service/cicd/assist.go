package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"
)

// AssistService 实现 CicdAssistServiceHTTPServer（AI 生成流水线 / 解释失败）。
type AssistService struct {
	uc *biz.AssistUsecase
}

// NewAssistService new an AssistService.
func NewAssistService(uc *biz.AssistUsecase) *AssistService { return &AssistService{uc: uc} }

// GenerateCicdPipeline implements proto CicdAssistService/GenerateCicdPipeline.
func (s *AssistService) GenerateCicdPipeline(ctx context.Context, req *v1.GenerateCicdPipelineRequest) (*v1.GenerateCicdPipelineResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	out, err := s.uc.Generate(ctx, userID, biz.GenerateInput{
		ProjectID: req.GetProjectId(), AppID: req.GetAppId(), Description: req.GetDescription(), Language: req.GetLanguage(), DeployEnv: req.GetDeployEnv(),
	})
	if err != nil {
		return nil, err
	}
	resp := &v1.GenerateCicdPipelineResponse{Yaml: out.YAML, Notes: out.Notes, LintOk: out.LintOK}
	for _, it := range out.Issues {
		resp.Issues = append(resp.Issues, &v1.LintIssue{Line: int32(it.Line), Message: it.Message}) //nolint:gosec // 行号 ≤ MaxYAMLBytes
	}
	return resp, nil
}

// ExplainCicdRunFailure implements proto CicdAssistService/ExplainCicdRunFailure.
func (s *AssistService) ExplainCicdRunFailure(ctx context.Context, req *v1.ExplainCicdRunFailureRequest) (*v1.ExplainCicdRunFailureResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	out, err := s.uc.Explain(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	resp := &v1.ExplainCicdRunFailureResponse{Conclusion: out.Conclusion, Category: out.Category, Causes: out.Causes, Fixes: out.Fixes}
	for _, l := range out.Links {
		resp.Links = append(resp.Links, &v1.CicdAssistLink{Title: l.Title, Url: l.URL})
	}
	return resp, nil
}
