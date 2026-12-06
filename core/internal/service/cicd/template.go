package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// TemplateService 实现 CicdTemplateServiceHTTPServer（模板版本管理）。
type TemplateService struct {
	uc *biz.TemplateVersionUsecase
}

// NewTemplateService new a TemplateService.
func NewTemplateService(uc *biz.TemplateVersionUsecase) *TemplateService {
	return &TemplateService{uc: uc}
}

func toProtoTemplateParams(params []biz.TemplateParam) []*v1.CicdTemplateParam {
	out := make([]*v1.CicdTemplateParam, 0, len(params))
	for _, p := range params {
		out = append(out, &v1.CicdTemplateParam{Code: p.Code, Name: p.Name, Type: p.Type, Required: p.Required, Default: p.Default, Options: p.Options, Description: p.Description})
	}
	return out
}

func toTemplateParams(params []*v1.CicdTemplateParam) []biz.TemplateParam {
	out := make([]biz.TemplateParam, 0, len(params))
	for _, p := range params {
		out = append(out, biz.TemplateParam{Code: p.GetCode(), Name: p.GetName(), Type: p.GetType(), Required: p.GetRequired(), Default: p.GetDefault(), Options: p.GetOptions(), Description: p.GetDescription()})
	}
	return out
}

func toProtoTemplateVersion(v *biz.TemplateVersion, withYAML bool) *v1.CicdTemplateVersion {
	out := &v1.CicdTemplateVersion{
		Id: v.ID, Key: v.Key, Version: v.Version, Name: v.Name, Description: v.Description, Languages: v.Languages, Params: toProtoTemplateParams(v.Params),
		Status: v.Status, CanaryProjectIds: v.CanaryProjects, SelfTestRunId: v.SelfTestRunID, SelfTestStatus: v.SelfTestStatus, Note: v.Note,
		Release: v.Key == biz.TemplateRelease, UsageCount: v.UsageCount, CreateUserId: v.CreateUser, CreateUserName: v.CreateUserName,
		UpdateUserId: v.UpdateUser, UpdateUserName: v.UpdateUserName, CreateTime: timestamppb.New(v.CreateTime), UpdateTime: timestamppb.New(v.UpdateTime),
	}
	if withYAML {
		out.Yaml = v.YAML
	}
	return out
}

// ListCicdTemplateVersions implements proto CicdTemplateService/ListCicdTemplateVersions.
func (s *TemplateService) ListCicdTemplateVersions(ctx context.Context, req *v1.ListCicdTemplateVersionsRequest) (*v1.ListCicdTemplateVersionsResponse, error) {
	items, err := s.uc.List(ctx, req.GetKey())
	if err != nil {
		return nil, err
	}
	resp := &v1.ListCicdTemplateVersionsResponse{Items: make([]*v1.CicdTemplateVersion, 0, len(items))}
	for _, v := range items {
		resp.Items = append(resp.Items, toProtoTemplateVersion(v, false))
	}
	return resp, nil
}

// GetCicdTemplateVersion implements proto CicdTemplateService/GetCicdTemplateVersion.
func (s *TemplateService) GetCicdTemplateVersion(ctx context.Context, req *v1.GetCicdTemplateVersionRequest) (*v1.GetCicdTemplateVersionResponse, error) {
	v, err := s.uc.Get(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.GetCicdTemplateVersionResponse{Version: toProtoTemplateVersion(v, true)}, nil
}

// CreateCicdTemplateVersion implements proto CicdTemplateService/CreateCicdTemplateVersion.
func (s *TemplateService) CreateCicdTemplateVersion(ctx context.Context, req *v1.CreateCicdTemplateVersionRequest) (*v1.CreateCicdTemplateVersionResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	v, err := s.uc.Create(ctx, userID, biz.CreateTemplateInput{
		Key: req.GetKey(), FromVersionID: req.GetFromVersionId(), FromPipelineID: req.GetFromPipelineId(), Name: req.GetName(), Description: req.GetDescription(), Note: req.GetNote(),
	})
	if err != nil {
		return nil, err
	}
	return &v1.CreateCicdTemplateVersionResponse{Version: toProtoTemplateVersion(v, true)}, nil
}

// UpdateCicdTemplateVersion implements proto CicdTemplateService/UpdateCicdTemplateVersion.
func (s *TemplateService) UpdateCicdTemplateVersion(ctx context.Context, req *v1.UpdateCicdTemplateVersionRequest) (*v1.UpdateCicdTemplateVersionResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	v, err := s.uc.Update(ctx, userID, req.GetId(), biz.UpdateTemplateInput{
		Name: req.GetName(), Description: req.GetDescription(), Languages: req.GetLanguages(), Params: toTemplateParams(req.GetParams()), YAML: req.GetYaml(), Note: req.GetNote(),
	})
	if err != nil {
		return nil, err
	}
	return &v1.UpdateCicdTemplateVersionResponse{Version: toProtoTemplateVersion(v, true)}, nil
}

// SelfTestCicdTemplateVersion implements proto CicdTemplateService/SelfTestCicdTemplateVersion.
func (s *TemplateService) SelfTestCicdTemplateVersion(ctx context.Context, req *v1.SelfTestCicdTemplateVersionRequest) (*v1.SelfTestCicdTemplateVersionResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	v, run, err := s.uc.SelfTest(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.SelfTestCicdTemplateVersionResponse{Version: toProtoTemplateVersion(v, false), RunId: run.ID}, nil
}

// PublishCicdTemplateVersion implements proto CicdTemplateService/PublishCicdTemplateVersion.
func (s *TemplateService) PublishCicdTemplateVersion(ctx context.Context, req *v1.PublishCicdTemplateVersionRequest) (*v1.PublishCicdTemplateVersionResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	v, err := s.uc.Publish(ctx, userID, req.GetId(), req.GetCanaryProjectIds(), req.GetNote())
	if err != nil {
		return nil, err
	}
	return &v1.PublishCicdTemplateVersionResponse{Version: toProtoTemplateVersion(v, false)}, nil
}

// WithdrawCicdTemplateVersion implements proto CicdTemplateService/WithdrawCicdTemplateVersion.
func (s *TemplateService) WithdrawCicdTemplateVersion(ctx context.Context, req *v1.WithdrawCicdTemplateVersionRequest) (*v1.WithdrawCicdTemplateVersionResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	v, err := s.uc.Withdraw(ctx, userID, req.GetId(), req.GetNote())
	if err != nil {
		return nil, err
	}
	return &v1.WithdrawCicdTemplateVersionResponse{Version: toProtoTemplateVersion(v, false)}, nil
}

// DiffCicdTemplateVersion implements proto CicdTemplateService/DiffCicdTemplateVersion.
func (s *TemplateService) DiffCicdTemplateVersion(ctx context.Context, req *v1.DiffCicdTemplateVersionRequest) (*v1.DiffCicdTemplateVersionResponse, error) {
	d, err := s.uc.Diff(ctx, req.GetId(), req.GetAgainst())
	if err != nil {
		return nil, err
	}
	//nolint:gosec // 行数 ≤ MaxYAMLBytes
	resp := &v1.DiffCicdTemplateVersionResponse{AgainstLabel: d.AgainstLabel, Added: int32(d.Added), Removed: int32(d.Removed), Lines: make([]*v1.CicdDiffLine, 0, len(d.Lines))}
	for _, l := range d.Lines {
		resp.Lines = append(resp.Lines, &v1.CicdDiffLine{Op: l.Op, Text: l.Text})
	}
	return resp, nil
}
