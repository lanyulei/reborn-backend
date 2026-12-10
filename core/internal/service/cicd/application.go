package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// ApplicationService 实现 CicdApplicationServiceHTTPServer。
type ApplicationService struct {
	uc *biz.ApplicationUsecase
}

// NewApplicationService new an ApplicationService.
func NewApplicationService(uc *biz.ApplicationUsecase) *ApplicationService {
	return &ApplicationService{uc: uc}
}

func toApplicationInput(spec *v1.CicdApplicationSpec) biz.ApplicationInput {
	in := biz.ApplicationInput{
		ProjectID: spec.GetProjectId(), Name: spec.GetName(), Kind: spec.GetKind(), ScmSourceID: spec.GetScmSourceId(), Repo: spec.GetRepo(),
		DefaultBranch: spec.GetDefaultBranch(), Subdir: spec.GetSubdir(), Owner: spec.GetOwnerId(), CmdbCIID: spec.GetCmdbCiId(),
		RegistryID: spec.GetRegistryId(), ImageRepo: spec.GetImageRepo(), Variables: spec.GetVariables(), Enabled: spec.GetEnabled(), Description: spec.GetDescription(),
		ClearProtectedTags: spec.GetClearProtectedTags(),
	}
	if pt := spec.GetProtectedTags(); pt != nil {
		// 传了包装消息才算「要设置」：patterns 为空也是一个明确的取值（所有标签都不受保护）。
		patterns := append([]string{}, pt.GetPatterns()...)
		in.ProtectedTags = &patterns
	}
	return in
}

// toProtoProtectedTags 未配置（nil）时不返回字段。
func toProtoProtectedTags(tags *[]string) *v1.CicdProtectedTags {
	if tags == nil {
		return nil
	}
	return &v1.CicdProtectedTags{Patterns: *tags}
}

func toProtoRunBrief(b *biz.RunBrief) *v1.CicdRunBrief {
	if b == nil {
		return nil
	}
	return &v1.CicdRunBrief{Id: b.ID, Number: b.Number, Status: b.Status, Branch: b.Branch, Sha: b.SHA, CreateTime: timestamppb.New(b.CreateTime), FinishTime: protoTime(b.FinishTime)}
}

func toProtoApplication(a *biz.Application) *v1.CicdApplication {
	return &v1.CicdApplication{
		Id: a.ID,
		Spec: &v1.CicdApplicationSpec{
			ProjectId: a.ProjectID, Name: a.Name, Kind: a.Kind, ScmSourceId: a.ScmSourceID, Repo: a.Repo, DefaultBranch: a.DefaultBranch, Subdir: a.Subdir,
			OwnerId: a.Owner, RegistryId: a.RegistryID, ImageRepo: a.ImageRepo, CmdbCiId: a.CmdbCIID, Variables: a.Variables, Enabled: a.Enabled, Description: a.Description,
			ProtectedTags: toProtoProtectedTags(a.ProtectedTags),
		},
		ProjectName: a.ProjectName, ProjectCode: a.ProjectCode, ScmSourceName: a.ScmSourceName, RepoUrl: a.RepoURL, OwnerName: a.OwnerName,
		RegistryName: a.RegistryName, WebhookState: a.WebhookState, MainPipelineId: a.MainPipelineID, LastRun: toProtoRunBrief(a.LastRun),
		Version: a.Version, CreateTime: timestamppb.New(a.CreateTime), UpdateTime: timestamppb.New(a.UpdateTime),
	}
}

func toDeployConfig(c *v1.DeployConfig) biz.DeployConfig {
	var out biz.DeployConfig
	if c == nil {
		return out
	}
	out.ManifestPath = c.GetManifestPath()
	out.GitOps = toGitOpsDeploy(c.GetGitops())
	if w := c.GetWorkload(); w != nil {
		out.Workload = &biz.WorkloadRef{Kind: w.GetKind(), Name: w.GetName(), Container: w.GetContainer()}
	}
	if h := c.GetHelm(); h != nil {
		out.Helm = &biz.HelmDeploy{
			ChartPath: h.GetChartPath(), RepoID: h.GetRepoId(), Chart: h.GetChart(), ChartVersion: h.GetChartVersion(),
			ReleaseName: h.GetReleaseName(), Values: h.GetValues(), ImageKey: h.GetImageKey(),
		}
	}
	if f := c.GetForm(); f != nil {
		out.Form = &biz.FormDeploy{
			Replicas: f.GetReplicas(), Port: f.GetPort(), TargetPort: f.GetTargetPort(), Env: f.GetEnv(), CPU: f.GetCpu(), Memory: f.GetMemory(),
			HealthPath: f.GetHealthPath(), ServiceType: f.GetServiceType(), Strategy: toDeployStrategy(f.GetStrategy()),
		}
	}
	return out
}

func toProtoDeployConfig(c biz.DeployConfig) *v1.DeployConfig {
	out := &v1.DeployConfig{ManifestPath: c.ManifestPath, Gitops: toProtoGitOpsDeploy(c.GitOps)}
	if c.Form != nil {
		out.Form = &v1.FormDeploy{
			Replicas: c.Form.Replicas, Port: c.Form.Port, TargetPort: c.Form.TargetPort, Env: c.Form.Env, Cpu: c.Form.CPU, Memory: c.Form.Memory,
			HealthPath: c.Form.HealthPath, ServiceType: c.Form.ServiceType, Strategy: toProtoDeployStrategy(c.Form.Strategy),
		}
	}
	if c.Workload != nil {
		out.Workload = &v1.WorkloadRef{Kind: c.Workload.Kind, Name: c.Workload.Name, Container: c.Workload.Container}
	}
	if c.Helm != nil {
		out.Helm = &v1.HelmDeploy{
			ChartPath: c.Helm.ChartPath, RepoId: c.Helm.RepoID, Chart: c.Helm.Chart, ChartVersion: c.Helm.ChartVersion,
			ReleaseName: c.Helm.ReleaseName, Values: c.Helm.Values, ImageKey: c.Helm.ImageKey,
		}
	}
	return out
}

func toAppEnvInput(spec *v1.CicdAppEnvSpec) biz.AppEnvInput {
	return biz.AppEnvInput{Method: spec.GetMethod(), Config: toDeployConfig(spec.GetConfig()), Variables: spec.GetVariables()}
}

func toProtoReleaseBrief(b *biz.ReleaseBrief) *v1.CicdReleaseBrief {
	if b == nil {
		return nil
	}
	return &v1.CicdReleaseBrief{
		Id: b.ID, Status: b.Status, Kind: b.Kind, VersionId: b.VersionID, VersionName: b.VersionName, Image: b.Image, ActorId: b.Actor, ActorName: b.ActorName,
		CreateTime: timestamppb.New(b.CreateTime), FinishTime: protoTime(b.FinishTime),
	}
}

func toProtoAppEnv(view *biz.AppEnvView) *v1.CicdAppEnv {
	e := view.Env
	out := &v1.CicdAppEnv{
		EnvId: e.ID, EnvName: e.Name, EnvClass: e.Class, Position: e.Position, Bound: view.Binding != nil,
		Current: toProtoReleaseBrief(view.Current), Active: toProtoReleaseBrief(view.Active),
		Locked: e.Locked(), LockUserName: e.LockUserName, LockReason: e.LockReason, ApprovalRequired: e.ApprovalRequired,
	}
	if b := view.Binding; b != nil {
		out.Spec = &v1.CicdAppEnvSpec{Method: b.Method, Config: toProtoDeployConfig(b.Config), Variables: b.Variables}
		out.PendingConfig = b.PendingConfig
	}
	for _, t := range view.Targets {
		out.Targets = append(out.Targets, &v1.DeployTargetBrief{ClusterId: t.ClusterID, ClusterName: t.ClusterName, Namespace: t.Namespace})
	}
	out.Drift = toProtoDrift(view.Drift)
	return out
}

func toProtoVersion(v *biz.Version) *v1.CicdVersion {
	out := &v1.CicdVersion{
		Id: v.ID, AppId: v.AppID, Name: v.Name, Kind: v.Kind, Image: v.Image, Digest: v.Digest, CommitSha: v.CommitSHA, Ref: v.Ref,
		RunId: v.RunID, RunNumber: v.RunNumber, Envs: v.Envs, CreateTime: timestamppb.New(v.CreateTime),
	}
	if v.Signed() {
		out.Signed, out.SignKeyFingerprint = true, v.Attestation.Signature.KeyFingerprint
	}
	if sbom := v.Attestation.SBOM; sbom != nil {
		out.HasSbom, out.SbomComponents = true, sbom.Components
	}
	if r := v.Reports; r != nil {
		if r.Tests != nil {
			out.TestsTotal, out.TestsFailed = r.Tests.Total, r.Tests.Failed
		}
		if r.Coverage != nil {
			out.CoveragePercent = r.Coverage.Percent
		}
		if r.Vulns != nil {
			out.VulnsCritical, out.VulnsHigh = r.Vulns.Critical, r.Vulns.High
		}
	}
	return out
}

// ListCicdApplications implements proto CicdApplicationService/ListCicdApplications.
func (s *ApplicationService) ListCicdApplications(ctx context.Context, req *v1.ListCicdApplicationsRequest) (*v1.ListCicdApplicationsResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, total, err := s.uc.List(ctx, userID, biz.ApplicationFilter{ProjectID: req.GetProjectId(), Keyword: req.GetKeyword()}, req.GetMine(), req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListCicdApplicationsResponse{Items: make([]*v1.CicdApplication, 0, len(items)), Total: total}
	for _, a := range items {
		resp.Items = append(resp.Items, toProtoApplication(a))
	}
	return resp, nil
}

// GetCicdApplication implements proto CicdApplicationService/GetCicdApplication.
func (s *ApplicationService) GetCicdApplication(ctx context.Context, req *v1.GetCicdApplicationRequest) (*v1.GetCicdApplicationResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	a, envs, err := s.uc.Get(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	resp := &v1.GetCicdApplicationResponse{App: toProtoApplication(a), Envs: make([]*v1.CicdAppEnv, 0, len(envs))}
	for _, e := range envs {
		resp.Envs = append(resp.Envs, toProtoAppEnv(e))
	}
	return resp, nil
}

// CreateCicdApplication implements proto CicdApplicationService/CreateCicdApplication.
func (s *ApplicationService) CreateCicdApplication(ctx context.Context, req *v1.CreateCicdApplicationRequest) (*v1.CreateCicdApplicationResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	in := biz.CreateApplicationInput{
		App: toApplicationInput(req.GetSpec()), Template: req.GetTemplate(), TemplateParams: req.GetTemplateParams(),
		PipelineYAML: req.GetPipelineYaml(), RepoPipelinePath: req.GetRepoPipelinePath(), RunNow: req.GetRunNow(),
	}
	for _, b := range req.GetEnvs() {
		in.Envs = append(in.Envs, biz.AppEnvBinding{EnvID: b.GetEnvId(), Spec: toAppEnvInput(b.GetSpec())})
	}
	res, err := s.uc.Create(ctx, userID, in)
	if err != nil {
		return nil, err
	}
	return &v1.CreateCicdApplicationResponse{App: toProtoApplication(res.App), RunId: res.RunID, WebhookHint: res.WebhookHint}, nil
}

// UpdateCicdApplication implements proto CicdApplicationService/UpdateCicdApplication.
func (s *ApplicationService) UpdateCicdApplication(ctx context.Context, req *v1.UpdateCicdApplicationRequest) (*v1.UpdateCicdApplicationResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	a, err := s.uc.Update(ctx, userID, req.GetId(), toApplicationInput(req.GetSpec()), req.GetVersion())
	if err != nil {
		return nil, err
	}
	return &v1.UpdateCicdApplicationResponse{App: toProtoApplication(a)}, nil
}

// DeleteCicdApplication implements proto CicdApplicationService/DeleteCicdApplication.
func (s *ApplicationService) DeleteCicdApplication(ctx context.Context, req *v1.DeleteCicdApplicationRequest) (*v1.DeleteCicdApplicationResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.Delete(ctx, userID, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteCicdApplicationResponse{}, nil
}

// DetectCicdRepo implements proto CicdApplicationService/DetectCicdRepo.
func (s *ApplicationService) DetectCicdRepo(ctx context.Context, req *v1.DetectCicdRepoRequest) (*v1.DetectCicdRepoResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	d, err := s.uc.Detect(ctx, userID, req.GetScmSourceId(), req.GetRepo(), req.GetRef(), req.GetSubdir())
	if err != nil {
		return nil, err
	}
	return &v1.DetectCicdRepoResponse{
		Language: d.Language, HasDockerfile: d.HasDockerfile, Template: d.Template, PipelinePath: d.PipelinePath, DefaultBranch: d.DefaultBranch, Files: d.Files,
	}, nil
}

// CheckCicdExternalGitopsRepo implements proto CicdApplicationService/CheckCicdExternalGitopsRepo.
func (s *ApplicationService) CheckCicdExternalGitopsRepo(ctx context.Context, req *v1.CheckCicdExternalGitopsRepoRequest) (*v1.CheckCicdExternalGitopsRepoResponse, error) {
	sha, err := s.uc.CheckGitOpsRepo(ctx, req.GetScmSourceId(), req.GetRepo(), req.GetBranch())
	if err != nil {
		return nil, err
	}
	return &v1.CheckCicdExternalGitopsRepoResponse{Sha: sha}, nil
}

// PutCicdAppEnv implements proto CicdApplicationService/PutCicdAppEnv.
func (s *ApplicationService) PutCicdAppEnv(ctx context.Context, req *v1.PutCicdAppEnvRequest) (*v1.PutCicdAppEnvResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	view, err := s.uc.PutEnv(ctx, userID, req.GetAppId(), req.GetEnvId(), toAppEnvInput(req.GetSpec()))
	if err != nil {
		return nil, err
	}
	return &v1.PutCicdAppEnvResponse{Env: toProtoAppEnv(view)}, nil
}

// DeleteCicdAppEnv implements proto CicdApplicationService/DeleteCicdAppEnv.
func (s *ApplicationService) DeleteCicdAppEnv(ctx context.Context, req *v1.DeleteCicdAppEnvRequest) (*v1.DeleteCicdAppEnvResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.DeleteEnv(ctx, userID, req.GetAppId(), req.GetEnvId()); err != nil {
		return nil, err
	}
	return &v1.DeleteCicdAppEnvResponse{}, nil
}

// ListCicdVersions implements proto CicdApplicationService/ListCicdVersions.
func (s *ApplicationService) ListCicdVersions(ctx context.Context, req *v1.ListCicdVersionsRequest) (*v1.ListCicdVersionsResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, total, err := s.uc.Versions(ctx, userID, req.GetAppId(), req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListCicdVersionsResponse{Items: make([]*v1.CicdVersion, 0, len(items)), Total: total}
	for _, v := range items {
		resp.Items = append(resp.Items, toProtoVersion(v))
	}
	return resp, nil
}
