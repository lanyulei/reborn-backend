package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// ---------------------------------------------------------------------------
// 凭据
// ---------------------------------------------------------------------------

// CredentialService 实现 CicdCredentialServiceHTTPServer。
type CredentialService struct {
	uc *biz.CredentialUsecase
}

// NewCredentialService new a CredentialService.
func NewCredentialService(uc *biz.CredentialUsecase) *CredentialService {
	return &CredentialService{uc: uc}
}

func toCredentialInput(spec *v1.CicdCredentialSpec) biz.CredentialInput {
	return biz.CredentialInput{
		ProjectID: spec.GetProjectId(), Name: spec.GetName(), Kind: spec.GetKind(), Username: spec.GetUsername(), Secret: spec.Secret,
		Protected: spec.GetProtected(), Description: spec.GetDescription(),
	}
}

// toProtoCredential 密文只写不读：响应里不含 secret。
func toProtoCredential(c *biz.Credential) *v1.CicdCredential {
	return &v1.CicdCredential{
		Id: c.ID,
		Spec: &v1.CicdCredentialSpec{
			ProjectId: c.ProjectID, Name: c.Name, Kind: c.Kind, Username: c.Username, Protected: c.Protected, Description: c.Description,
		},
		ProjectName: c.ProjectName, Version: c.Version,
		CreateTime: timestamppb.New(c.CreateTime), UpdateTime: timestamppb.New(c.UpdateTime), UpdateUserId: c.UpdateUser, UpdateUserName: c.UpdateUserName,
	}
}

// ListCicdCredentials implements proto CicdCredentialService/ListCicdCredentials.
func (s *CredentialService) ListCicdCredentials(ctx context.Context, req *v1.ListCicdCredentialsRequest) (*v1.ListCicdCredentialsResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, err := s.uc.List(ctx, userID, req.GetProjectId(), req.GetKeyword())
	if err != nil {
		return nil, err
	}
	resp := &v1.ListCicdCredentialsResponse{Items: make([]*v1.CicdCredential, 0, len(items))}
	for _, c := range items {
		resp.Items = append(resp.Items, toProtoCredential(c))
	}
	return resp, nil
}

// CreateCicdCredential implements proto CicdCredentialService/CreateCicdCredential.
func (s *CredentialService) CreateCicdCredential(ctx context.Context, req *v1.CreateCicdCredentialRequest) (*v1.CreateCicdCredentialResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	c, err := s.uc.Create(ctx, userID, toCredentialInput(req.GetSpec()))
	if err != nil {
		return nil, err
	}
	return &v1.CreateCicdCredentialResponse{Credential: toProtoCredential(c)}, nil
}

// UpdateCicdCredential implements proto CicdCredentialService/UpdateCicdCredential.
func (s *CredentialService) UpdateCicdCredential(ctx context.Context, req *v1.UpdateCicdCredentialRequest) (*v1.UpdateCicdCredentialResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	c, err := s.uc.Update(ctx, userID, req.GetId(), toCredentialInput(req.GetSpec()), req.GetVersion())
	if err != nil {
		return nil, err
	}
	return &v1.UpdateCicdCredentialResponse{Credential: toProtoCredential(c)}, nil
}

// DeleteCicdCredential implements proto CicdCredentialService/DeleteCicdCredential.
func (s *CredentialService) DeleteCicdCredential(ctx context.Context, req *v1.DeleteCicdCredentialRequest) (*v1.DeleteCicdCredentialResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.Delete(ctx, userID, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteCicdCredentialResponse{}, nil
}

// ---------------------------------------------------------------------------
// 代码源
// ---------------------------------------------------------------------------

// ScmSourceService 实现 CicdScmSourceServiceHTTPServer。
type ScmSourceService struct {
	uc *biz.IntegrationUsecase
}

// NewScmSourceService new a ScmSourceService.
func NewScmSourceService(uc *biz.IntegrationUsecase) *ScmSourceService {
	return &ScmSourceService{uc: uc}
}

func toScmInput(spec *v1.CicdScmSourceSpec) biz.ScmSourceInput {
	return biz.ScmSourceInput{
		Name: spec.GetName(), Kind: spec.GetKind(), BaseURL: spec.GetBaseUrl(), Token: spec.Token, WebhookSecret: spec.WebhookSecret,
		CACert: spec.GetCaCert(), Enabled: spec.GetEnabled(), Description: spec.GetDescription(),
		OAuthClientID: spec.GetOauthClientId(), OAuthClientSecret: spec.OauthClientSecret,
	}
}

// toProto 令牌、webhook 密钥与 OAuth 应用密钥只写不读：响应里不含。
func (s *ScmSourceService) toProto(src *biz.ScmSource) *v1.CicdScmSource {
	return &v1.CicdScmSource{
		Id: src.ID,
		Spec: &v1.CicdScmSourceSpec{
			Name: src.Name, Kind: src.Kind, BaseUrl: src.BaseURL, CaCert: src.CACert, Enabled: src.Enabled, Description: src.Description,
			OauthClientId: src.OAuthClientID,
		},
		HasOauthSecret: src.HasOAuthSecret, IdentityCallbackUrl: s.uc.IdentityCallbackURL(),
		HasToken: src.HasToken, WebhookUrl: s.uc.WebhookURL(src.ID), AppCount: src.AppCount, Version: src.Version,
		CreateTime: timestamppb.New(src.CreateTime), UpdateTime: timestamppb.New(src.UpdateTime), UpdateUserId: src.UpdateUser, UpdateUserName: src.UpdateUserName,
	}
}

// ListCicdScmSources implements proto CicdScmSourceService/ListCicdScmSources.
func (s *ScmSourceService) ListCicdScmSources(ctx context.Context, req *v1.ListCicdScmSourcesRequest) (*v1.ListCicdScmSourcesResponse, error) {
	items, err := s.uc.ListSCM(ctx, req.GetKeyword())
	if err != nil {
		return nil, err
	}
	resp := &v1.ListCicdScmSourcesResponse{Items: make([]*v1.CicdScmSource, 0, len(items))}
	for _, it := range items {
		resp.Items = append(resp.Items, s.toProto(it))
	}
	return resp, nil
}

// CreateCicdScmSource implements proto CicdScmSourceService/CreateCicdScmSource.
func (s *ScmSourceService) CreateCicdScmSource(ctx context.Context, req *v1.CreateCicdScmSourceRequest) (*v1.CreateCicdScmSourceResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	src, err := s.uc.CreateSCM(ctx, userID, toScmInput(req.GetSpec()))
	if err != nil {
		return nil, err
	}
	return &v1.CreateCicdScmSourceResponse{Source: s.toProto(src)}, nil
}

// UpdateCicdScmSource implements proto CicdScmSourceService/UpdateCicdScmSource.
func (s *ScmSourceService) UpdateCicdScmSource(ctx context.Context, req *v1.UpdateCicdScmSourceRequest) (*v1.UpdateCicdScmSourceResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	src, err := s.uc.UpdateSCM(ctx, userID, req.GetId(), toScmInput(req.GetSpec()), req.GetVersion())
	if err != nil {
		return nil, err
	}
	return &v1.UpdateCicdScmSourceResponse{Source: s.toProto(src)}, nil
}

// DeleteCicdScmSource implements proto CicdScmSourceService/DeleteCicdScmSource.
func (s *ScmSourceService) DeleteCicdScmSource(ctx context.Context, req *v1.DeleteCicdScmSourceRequest) (*v1.DeleteCicdScmSourceResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.DeleteSCM(ctx, userID, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteCicdScmSourceResponse{}, nil
}

// TestCicdScmSource implements proto CicdScmSourceService/TestCicdScmSource.
func (s *ScmSourceService) TestCicdScmSource(ctx context.Context, req *v1.TestCicdScmSourceRequest) (*v1.TestCicdScmSourceResponse, error) {
	ok, login, msg, err := s.uc.TestSCM(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.TestCicdScmSourceResponse{Ok: ok, Message: msg, Login: login}, nil
}

// SearchCicdRepos implements proto CicdScmSourceService/SearchCicdRepos.
func (s *ScmSourceService) SearchCicdRepos(ctx context.Context, req *v1.SearchCicdReposRequest) (*v1.SearchCicdReposResponse, error) {
	items, err := s.uc.SearchRepos(ctx, req.GetId(), req.GetKeyword())
	if err != nil {
		return nil, err
	}
	resp := &v1.SearchCicdReposResponse{Items: make([]*v1.CicdRepo, 0, len(items))}
	for _, r := range items {
		resp.Items = append(resp.Items, &v1.CicdRepo{Path: r.Path, Name: r.Name, Url: r.URL, DefaultBranch: r.DefaultBranch, Description: r.Description})
	}
	return resp, nil
}

// ListCicdRepoBranches implements proto CicdScmSourceService/ListCicdRepoBranches.
func (s *ScmSourceService) ListCicdRepoBranches(ctx context.Context, req *v1.ListCicdRepoBranchesRequest) (*v1.ListCicdRepoBranchesResponse, error) {
	branches, def, err := s.uc.ListBranches(ctx, req.GetId(), req.GetRepo(), req.GetKeyword())
	if err != nil {
		return nil, err
	}
	return &v1.ListCicdRepoBranchesResponse{Branches: branches, DefaultBranch: def}, nil
}

// ---------------------------------------------------------------------------
// 镜像仓库
// ---------------------------------------------------------------------------

// RegistryService 实现 CicdRegistryServiceHTTPServer。
type RegistryService struct {
	uc *biz.IntegrationUsecase
}

// NewRegistryService new a RegistryService.
func NewRegistryService(uc *biz.IntegrationUsecase) *RegistryService { return &RegistryService{uc: uc} }

func toRegistryInput(spec *v1.CicdRegistrySpec) biz.RegistryInput {
	return biz.RegistryInput{
		Name: spec.GetName(), Kind: spec.GetKind(), Server: spec.GetServer(), Prefix: spec.GetPrefix(), Username: spec.GetUsername(), Secret: spec.Secret,
		Insecure: spec.GetInsecure(), Enabled: spec.GetEnabled(), Description: spec.GetDescription(),
	}
}

func toProtoRegistry(r *biz.Registry) *v1.CicdRegistry {
	return &v1.CicdRegistry{
		Id: r.ID,
		Spec: &v1.CicdRegistrySpec{
			Name: r.Name, Kind: r.Kind, Server: r.Server, Prefix: r.Prefix, Username: r.Username, Insecure: r.Insecure, Enabled: r.Enabled, Description: r.Description,
		},
		HasSecret: r.HasSecret, AppCount: r.AppCount, Version: r.Version,
		CreateTime: timestamppb.New(r.CreateTime), UpdateTime: timestamppb.New(r.UpdateTime), UpdateUserId: r.UpdateUser, UpdateUserName: r.UpdateUserName,
	}
}

// ListCicdRegistries implements proto CicdRegistryService/ListCicdRegistries.
func (s *RegistryService) ListCicdRegistries(ctx context.Context, req *v1.ListCicdRegistriesRequest) (*v1.ListCicdRegistriesResponse, error) {
	items, err := s.uc.ListRegistries(ctx, req.GetKeyword())
	if err != nil {
		return nil, err
	}
	resp := &v1.ListCicdRegistriesResponse{Items: make([]*v1.CicdRegistry, 0, len(items))}
	for _, it := range items {
		resp.Items = append(resp.Items, toProtoRegistry(it))
	}
	return resp, nil
}

// CreateCicdRegistry implements proto CicdRegistryService/CreateCicdRegistry.
func (s *RegistryService) CreateCicdRegistry(ctx context.Context, req *v1.CreateCicdRegistryRequest) (*v1.CreateCicdRegistryResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	r, err := s.uc.CreateRegistry(ctx, userID, toRegistryInput(req.GetSpec()))
	if err != nil {
		return nil, err
	}
	return &v1.CreateCicdRegistryResponse{Registry: toProtoRegistry(r)}, nil
}

// UpdateCicdRegistry implements proto CicdRegistryService/UpdateCicdRegistry.
func (s *RegistryService) UpdateCicdRegistry(ctx context.Context, req *v1.UpdateCicdRegistryRequest) (*v1.UpdateCicdRegistryResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	r, err := s.uc.UpdateRegistry(ctx, userID, req.GetId(), toRegistryInput(req.GetSpec()), req.GetVersion())
	if err != nil {
		return nil, err
	}
	return &v1.UpdateCicdRegistryResponse{Registry: toProtoRegistry(r)}, nil
}

// DeleteCicdRegistry implements proto CicdRegistryService/DeleteCicdRegistry.
func (s *RegistryService) DeleteCicdRegistry(ctx context.Context, req *v1.DeleteCicdRegistryRequest) (*v1.DeleteCicdRegistryResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.DeleteRegistry(ctx, userID, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteCicdRegistryResponse{}, nil
}
