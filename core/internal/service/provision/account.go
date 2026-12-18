package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/provision/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// AccountService 实现 ProvisionAccountServiceHTTPServer。
type AccountService struct {
	uc    *biz.AccountUsecase
	plane *biz.PlaneUsecase
}

// NewAccountService new an AccountService.
func NewAccountService(uc *biz.AccountUsecase, plane *biz.PlaneUsecase) *AccountService {
	return &AccountService{uc: uc, plane: plane}
}

// toAccountInput 新建 / 编辑云账号的入参。write_fenceable 不读：迁移 0186 起「写凭据可围栏」由签发配置
// （write_sts）是否为空推导，请求里的取值只是旧版本的遗留。
func toAccountInput(spec *v1.ProvisionAccountSpec) biz.AccountInput {
	return biz.AccountInput{
		Name: spec.GetName(), Provider: spec.GetProvider(), Description: spec.GetDescription(),
		ReadEnv: spec.GetReadEnvSecret(), WriteEnv: spec.GetWriteEnvSecret(),
		WriteSTS: toBizWriteSTS(spec.GetWriteSts()), AllowProduction: spec.GetAllowProduction(),
		MaxConcurrency: spec.GetMaxConcurrency(), Paused: spec.GetPaused(), PauseReason: spec.GetPauseReason(),
		AuditEnabled: spec.GetAuditEnabled(), AuditIdentities: toBizAuditIdentities(spec.GetAuditIdentities()),
		CmdbSourceID: spec.GetCmdbSourceId(),
	}
}

func toBizAuditIdentities(in []*v1.ProvisionAuditIdentity) []pc.AuditIdentity {
	out := make([]pc.AuditIdentity, 0, len(in))
	for _, id := range in {
		out = append(out, pc.AuditIdentity{Match: id.GetMatch(), Value: id.GetValue(), Note: id.GetNote()})
	}
	return out
}

func toProtoAuditIdentities(in []pc.AuditIdentity) []*v1.ProvisionAuditIdentity {
	out := make([]*v1.ProvisionAuditIdentity, 0, len(in))
	for _, id := range in {
		out = append(out, &v1.ProvisionAuditIdentity{Match: id.Match, Value: id.Value, Note: id.Note})
	}
	return out
}

// toBizWriteSTS 请求里的临时凭据签发配置 → 业务层；nil 透传（不签发）。
func toBizWriteSTS(s *v1.ProvisionWriteSTS) *pc.WriteSTS {
	if s == nil {
		return nil
	}
	return &pc.WriteSTS{
		Kind: s.GetKind(), RoleARN: s.GetRoleArn(), MaxDurationSeconds: s.GetMaxDurationSeconds(), Region: s.GetRegion(),
	}
}

// toProtoWriteSTS 业务层的签发配置 → 响应。签发配置不含密钥，可以回显；nil 透传。
func toProtoWriteSTS(c *pc.WriteSTS) *v1.ProvisionWriteSTS {
	if c == nil {
		return nil
	}
	return &v1.ProvisionWriteSTS{
		Kind: c.Kind, RoleArn: c.RoleARN, MaxDurationSeconds: c.MaxDurationSeconds, Region: c.Region,
	}
}

// toProtoAccount 凭据不回显：read_env_secret / write_env_secret 恒为空。write_fenceable 是派生值（配置了签发 = 真），
// 保留给旧版本的前端；新版本一律看 write_sts。
func toProtoAccount(a *biz.Account) *v1.ProvisionAccount {
	return &v1.ProvisionAccount{
		Id: a.ID,
		Spec: &v1.ProvisionAccountSpec{
			Name: a.Name, Provider: a.Provider, Description: a.Description,
			WriteFenceable: a.WriteFenceable, WriteSts: toProtoWriteSTS(a.WriteSTS),
			AllowProduction: a.AllowProduction, MaxConcurrency: a.MaxConcurrency, Paused: a.Paused, PauseReason: a.PauseReason,
			AuditEnabled: a.AuditEnabled, AuditIdentities: toProtoAuditIdentities(a.AuditIdentities), CmdbSourceId: a.CmdbSourceID,
		},
		Version: a.Version, CreateTime: timestamppb.New(a.CreateTime), UpdateTime: timestamppb.New(a.UpdateTime),
	}
}

// ListProvisionAccounts implements proto ProvisionAccountService/ListProvisionAccounts.
func (s *AccountService) ListProvisionAccounts(ctx context.Context, req *v1.ListProvisionAccountsRequest) (*v1.ListProvisionAccountsResponse, error) {
	items, total, err := s.uc.List(ctx, req.GetKeyword(), req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListProvisionAccountsResponse{Items: make([]*v1.ProvisionAccount, 0, len(items)), Total: total}
	for _, a := range items {
		resp.Items = append(resp.Items, toProtoAccount(a))
	}
	return resp, nil
}

// GetProvisionAccount implements proto ProvisionAccountService/GetProvisionAccount.
func (s *AccountService) GetProvisionAccount(ctx context.Context, req *v1.GetProvisionAccountRequest) (*v1.GetProvisionAccountResponse, error) {
	a, err := s.uc.Get(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.GetProvisionAccountResponse{Account: toProtoAccount(a)}, nil
}

// CreateProvisionAccount implements proto ProvisionAccountService/CreateProvisionAccount.
func (s *AccountService) CreateProvisionAccount(ctx context.Context, req *v1.CreateProvisionAccountRequest) (*v1.CreateProvisionAccountResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	a, err := s.uc.Create(ctx, userID, toAccountInput(req.GetSpec()))
	if err != nil {
		return nil, err
	}
	return &v1.CreateProvisionAccountResponse{Account: toProtoAccount(a)}, nil
}

// UpdateProvisionAccount implements proto ProvisionAccountService/UpdateProvisionAccount.
func (s *AccountService) UpdateProvisionAccount(ctx context.Context, req *v1.UpdateProvisionAccountRequest) (*v1.UpdateProvisionAccountResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	a, err := s.uc.Update(ctx, userID, req.GetId(), toAccountInput(req.GetSpec()), req.GetVersion())
	if err != nil {
		return nil, err
	}
	return &v1.UpdateProvisionAccountResponse{Account: toProtoAccount(a)}, nil
}

// DeleteProvisionAccount implements proto ProvisionAccountService/DeleteProvisionAccount.
func (s *AccountService) DeleteProvisionAccount(ctx context.Context, req *v1.DeleteProvisionAccountRequest) (*v1.DeleteProvisionAccountResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.Delete(ctx, userID, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteProvisionAccountResponse{}, nil
}

// RunnerService 实现 ProvisionRunnerServiceHTTPServer。
type RunnerService struct {
	uc *biz.RunnerUsecase
}

// NewRunnerService new a RunnerService.
func NewRunnerService(uc *biz.RunnerUsecase) *RunnerService { return &RunnerService{uc: uc} }

func toRunnerInput(spec *v1.ProvisionRunnerSpec) biz.RunnerInput {
	return biz.RunnerInput{Name: spec.GetName(), Enabled: spec.GetEnabled(), Description: spec.GetDescription()}
}

func toProtoRunner(r *biz.Runner) *v1.ProvisionRunner {
	return &v1.ProvisionRunner{
		Id:     r.ID,
		Spec:   &v1.ProvisionRunnerSpec{Name: r.Name, Enabled: r.Enabled, Description: r.Description},
		Online: r.Online, LastSeen: protoTime(r.LastSeen), AgentVersion: r.AgentVersion, Hostname: r.Hostname,
		Capacity: r.Capacity, Running: r.Running, Draining: r.Draining, Contract: r.Contract, Version: r.Version,
		CreateTime: timestamppb.New(r.CreateTime), UpdateTime: timestamppb.New(r.UpdateTime),
	}
}

// ListProvisionRunners implements proto ProvisionRunnerService/ListProvisionRunners.
func (s *RunnerService) ListProvisionRunners(ctx context.Context, req *v1.ListProvisionRunnersRequest) (*v1.ListProvisionRunnersResponse, error) {
	items, total, err := s.uc.List(ctx, req.GetKeyword(), req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListProvisionRunnersResponse{Items: make([]*v1.ProvisionRunner, 0, len(items)), Total: total}
	for _, r := range items {
		resp.Items = append(resp.Items, toProtoRunner(r))
	}
	return resp, nil
}

// GetProvisionRunner implements proto ProvisionRunnerService/GetProvisionRunner.
func (s *RunnerService) GetProvisionRunner(ctx context.Context, req *v1.GetProvisionRunnerRequest) (*v1.GetProvisionRunnerResponse, error) {
	r, err := s.uc.Get(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.GetProvisionRunnerResponse{Runner: toProtoRunner(r)}, nil
}

// CreateProvisionRunner implements proto ProvisionRunnerService/CreateProvisionRunner。令牌明文只在这里返回一次。
func (s *RunnerService) CreateProvisionRunner(ctx context.Context, req *v1.CreateProvisionRunnerRequest) (*v1.CreateProvisionRunnerResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	r, token, err := s.uc.Create(ctx, userID, toRunnerInput(req.GetSpec()))
	if err != nil {
		return nil, err
	}
	return &v1.CreateProvisionRunnerResponse{Runner: toProtoRunner(r), Token: token}, nil
}

// UpdateProvisionRunner implements proto ProvisionRunnerService/UpdateProvisionRunner.
func (s *RunnerService) UpdateProvisionRunner(ctx context.Context, req *v1.UpdateProvisionRunnerRequest) (*v1.UpdateProvisionRunnerResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	r, err := s.uc.Update(ctx, userID, req.GetId(), toRunnerInput(req.GetSpec()), req.GetVersion())
	if err != nil {
		return nil, err
	}
	return &v1.UpdateProvisionRunnerResponse{Runner: toProtoRunner(r)}, nil
}

// ResetProvisionRunnerToken implements proto ProvisionRunnerService/ResetProvisionRunnerToken。旧令牌即刻失效。
func (s *RunnerService) ResetProvisionRunnerToken(ctx context.Context, req *v1.ResetProvisionRunnerTokenRequest) (*v1.ResetProvisionRunnerTokenResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	token, err := s.uc.ResetToken(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.ResetProvisionRunnerTokenResponse{Token: token}, nil
}

// DeleteProvisionRunner implements proto ProvisionRunnerService/DeleteProvisionRunner.
func (s *RunnerService) DeleteProvisionRunner(ctx context.Context, req *v1.DeleteProvisionRunnerRequest) (*v1.DeleteProvisionRunnerResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.Delete(ctx, userID, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteProvisionRunnerResponse{}, nil
}

// toProtoCredentialCheck 一组凭据的检查结果 → 响应。
func toProtoCredentialCheck(c pc.CredentialCheck) *v1.ProvisionCredentialCheck {
	return &v1.ProvisionCredentialCheck{Status: c.Status, AccountId: c.AccountID, Principal: c.Principal, Message: c.Message}
}

// VerifyProvisionAccount implements proto ProvisionAccountService/VerifyProvisionAccount.
func (s *AccountService) VerifyProvisionAccount(ctx context.Context, req *v1.VerifyProvisionAccountRequest) (*v1.VerifyProvisionAccountResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	res, err := s.plane.VerifyAccount(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.VerifyProvisionAccountResponse{Read: toProtoCredentialCheck(res.Read), Write: toProtoCredentialCheck(res.Write)}, nil
}
