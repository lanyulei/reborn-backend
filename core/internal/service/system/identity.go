package service

import (
	"context"
	"errors"

	"github.com/lanyulei/reborn/backend/kit/throttle"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/lanyulei/reborn/backend/core/api/system/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

// IdentityProviderService 实现 api/system/v1 生成的 IdentityProviderServiceHTTPServer。密钥只写不读：响应里只有 has_secret。
type IdentityProviderService struct {
	uc *biz.IdentityProviderUsecase
}

// NewIdentityProviderService new an IdentityProviderService.
func NewIdentityProviderService(uc *biz.IdentityProviderUsecase) *IdentityProviderService {
	return &IdentityProviderService{uc: uc}
}

func toProtoIdentityConfig(c biz.IdentityProviderConfig) *v1.IdentityProviderConfig {
	return &v1.IdentityProviderConfig{
		ClientId: c.ClientID, Issuer: c.Issuer, Scopes: c.Scopes, UsernameClaim: c.UsernameClaim, CorpId: c.CorpID, AgentId: c.AgentID,
		LdapUrl: c.LDAPURL, LdapStartTls: c.LDAPStartTLS, LdapSkipVerify: c.LDAPSkipVerify, LdapBindDn: c.LDAPBindDN, LdapBaseDn: c.LDAPBaseDN,
		LdapUserFilter: c.LDAPUserFilter, LdapUsernameAttr: c.LDAPUsernameAttr, LdapNameAttr: c.LDAPNameAttr, LdapEmailAttr: c.LDAPEmailAttr,
	}
}

func fromProtoIdentityConfig(c *v1.IdentityProviderConfig) biz.IdentityProviderConfig {
	return biz.IdentityProviderConfig{
		ClientID: c.GetClientId(), Issuer: c.GetIssuer(), Scopes: c.GetScopes(), UsernameClaim: c.GetUsernameClaim(),
		CorpID: c.GetCorpId(), AgentID: c.GetAgentId(),
		LDAPURL: c.GetLdapUrl(), LDAPStartTLS: c.GetLdapStartTls(), LDAPSkipVerify: c.GetLdapSkipVerify(),
		LDAPBindDN: c.GetLdapBindDn(), LDAPBaseDN: c.GetLdapBaseDn(), LDAPUserFilter: c.GetLdapUserFilter(),
		LDAPUsernameAttr: c.GetLdapUsernameAttr(), LDAPNameAttr: c.GetLdapNameAttr(), LDAPEmailAttr: c.GetLdapEmailAttr(),
	}
}

// toProtoIdentityProvider 领域模型转 proto 实体（密钥密文不出 service 层）。
func toProtoIdentityProvider(p *biz.IdentityProvider) *v1.IdentityProvider {
	return &v1.IdentityProvider{
		Id: p.ID, Code: p.Code, Name: p.Name, Type: p.Type, Enabled: p.Enabled, Sort: p.Sort,
		AutoCreate: p.AutoCreate, MatchEmail: p.MatchEmail, Config: toProtoIdentityConfig(p.Config),
		HasSecret: p.HasSecret(), IdentityCount: p.IdentityCount,
		CreateTime: timestamppb.New(p.CreateTime), UpdateTime: timestamppb.New(p.UpdateTime),
	}
}

// ListIdentityProviders implements proto IdentityProviderService/ListIdentityProviders.
func (s *IdentityProviderService) ListIdentityProviders(ctx context.Context, _ *v1.ListIdentityProvidersRequest) (*v1.ListIdentityProvidersResponse, error) {
	items, err := s.uc.List(ctx)
	if err != nil {
		return nil, err
	}
	resp := &v1.ListIdentityProvidersResponse{Items: make([]*v1.IdentityProvider, 0, len(items))}
	for _, it := range items {
		resp.Items = append(resp.Items, toProtoIdentityProvider(it))
	}
	return resp, nil
}

// CreateIdentityProvider implements proto IdentityProviderService/CreateIdentityProvider.
func (s *IdentityProviderService) CreateIdentityProvider(ctx context.Context, req *v1.CreateIdentityProviderRequest) (*v1.CreateIdentityProviderResponse, error) {
	p, err := s.uc.Create(ctx, biz.IdentityProviderInput{
		Code: req.GetCode(), Name: req.GetName(), Type: req.GetType(), Sort: req.GetSort(),
		AutoCreate: req.GetAutoCreate(), MatchEmail: req.GetMatchEmail(), Config: fromProtoIdentityConfig(req.GetConfig()), Secret: req.GetSecret(),
		Enabled: req.GetEnabled(),
	})
	if err != nil {
		return nil, err
	}
	return &v1.CreateIdentityProviderResponse{Provider: toProtoIdentityProvider(p)}, nil
}

// UpdateIdentityProvider implements proto IdentityProviderService/UpdateIdentityProvider.
func (s *IdentityProviderService) UpdateIdentityProvider(ctx context.Context, req *v1.UpdateIdentityProviderRequest) (*v1.UpdateIdentityProviderResponse, error) {
	p, err := s.uc.Update(ctx, req.GetId(), biz.IdentityProviderInput{
		Name: req.GetName(), Sort: req.GetSort(), AutoCreate: req.GetAutoCreate(), MatchEmail: req.GetMatchEmail(),
		Config: fromProtoIdentityConfig(req.GetConfig()), Secret: req.GetSecret(),
	})
	if err != nil {
		return nil, err
	}
	return &v1.UpdateIdentityProviderResponse{Provider: toProtoIdentityProvider(p)}, nil
}

// SetIdentityProviderEnabled implements proto IdentityProviderService/SetIdentityProviderEnabled.
func (s *IdentityProviderService) SetIdentityProviderEnabled(ctx context.Context, req *v1.SetIdentityProviderEnabledRequest) (*v1.SetIdentityProviderEnabledResponse, error) {
	if err := s.uc.SetEnabled(ctx, req.GetId(), req.GetEnabled()); err != nil {
		return nil, err
	}
	return &v1.SetIdentityProviderEnabledResponse{}, nil
}

// DeleteIdentityProvider implements proto IdentityProviderService/DeleteIdentityProvider.
func (s *IdentityProviderService) DeleteIdentityProvider(ctx context.Context, req *v1.DeleteIdentityProviderRequest) (*v1.DeleteIdentityProviderResponse, error) {
	if err := s.uc.Delete(ctx, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteIdentityProviderResponse{}, nil
}

// 匿名入口按来源 IP 的限量（纯内存、单实例口径，与刷新令牌的限量同一量级）。
const (
	// externalStartsPerMinute 一个来源一分钟内可发起的跳转授权次数（每次发起落一行中间状态）。
	externalStartsPerMinute = 30
	// externalFailuresPerMinute 一个来源一分钟内允许的回调失败次数（state 无效 / 换取失败）。
	externalFailuresPerMinute = 20
)

// ExternalAuthService 实现 api/system/v1 生成的 ExternalAuthServiceHTTPServer。
type ExternalAuthService struct {
	uc *biz.ExternalAuthUsecase
	// starts 发起授权的来源窗口；failures 回调失败的来源窗口。LDAP 口令登录的失败锁定在 biz 层（与本地登录共用）。
	starts   *throttle.Window
	failures *throttle.Window
}

// NewExternalAuthService new an ExternalAuthService.
func NewExternalAuthService(uc *biz.ExternalAuthUsecase) *ExternalAuthService {
	return &ExternalAuthService{
		uc:       uc,
		starts:   throttle.NewWindow(throttle.WindowOptions{MaxFailures: externalStartsPerMinute}),
		failures: throttle.NewWindow(throttle.WindowOptions{MaxFailures: externalFailuresPerMinute}),
	}
}

// ListLoginProviders implements proto ExternalAuthService/ListLoginProviders：只给登录页编码 / 名称 / 类型。
func (s *ExternalAuthService) ListLoginProviders(ctx context.Context, _ *v1.ListLoginProvidersRequest) (*v1.ListLoginProvidersResponse, error) {
	items, err := s.uc.LoginProviders(ctx)
	if err != nil {
		return nil, err
	}
	resp := &v1.ListLoginProvidersResponse{Items: make([]*v1.LoginProvider, 0, len(items))}
	for _, it := range items {
		resp.Items = append(resp.Items, &v1.LoginProvider{Code: it.Code, Name: it.Name, Type: it.Type})
	}
	return resp, nil
}

// start 发起授权的入口限量：每次发起都计入来源窗口。
func (s *ExternalAuthService) start(ctx context.Context, provider, redirectURI, bindUserID string) (authURL, state string, err error) {
	ip := clientIP(ctx)
	if !s.starts.Allow(ip) {
		return "", "", biz.ErrLoginThrottled
	}
	s.starts.Fail(ip)
	return s.uc.Start(ctx, provider, redirectURI, bindUserID, userAgent(ctx))
}

// guard 回调的入口限量：先过来源窗口，再把「没有完成」记为该来源的一次失败。
func (s *ExternalAuthService) guard(ctx context.Context, call func(ip string) error) error {
	ip := clientIP(ctx)
	if !s.failures.Allow(ip) {
		return biz.ErrLoginThrottled
	}
	err := call(ip)
	if errors.Is(err, biz.ErrExternalAuthFailed) {
		s.failures.Fail(ip)
	}
	return err
}

// bindError 绑定类自助接口的错误口径：外部校验没通过（state 无效、换取失败、LDAP 账号口令不对）在登录接口上是 401，
// 但这里的调用方已经登录——401 会被客户端当作令牌失效去刷新甚至登出，所以改成 400，reason 不变。
func bindError(err error) error {
	for _, sentinel := range []*kerrors.Error{biz.ErrExternalAuthFailed, biz.ErrInvalidCredentials} {
		if errors.Is(err, sentinel) {
			return kerrors.BadRequest(sentinel.Reason, sentinel.Message)
		}
	}
	return err
}

// StartExternalLogin implements proto ExternalAuthService/StartExternalLogin.
func (s *ExternalAuthService) StartExternalLogin(ctx context.Context, req *v1.StartExternalLoginRequest) (*v1.StartExternalLoginResponse, error) {
	authURL, state, err := s.start(ctx, req.GetProvider(), req.GetRedirectUri(), "")
	if err != nil {
		return nil, err
	}
	return &v1.StartExternalLoginResponse{Url: authURL, State: state}, nil
}

// CompleteExternalLogin implements proto ExternalAuthService/CompleteExternalLogin.
func (s *ExternalAuthService) CompleteExternalLogin(ctx context.Context, req *v1.CompleteExternalLoginRequest) (*v1.CompleteExternalLoginResponse, error) {
	var (
		user *biz.User
		pair *biz.TokenPair
	)
	if err := s.guard(ctx, func(ip string) (err error) {
		user, pair, err = s.uc.Complete(ctx, req.GetState(), req.GetCode(), ip, userAgent(ctx))
		return err
	}); err != nil {
		if pending, ok := biz.AsMfaRequired(err); ok {
			return &v1.CompleteExternalLoginResponse{MfaRequired: true, MfaToken: pending.Token, MfaMethods: pending.Methods}, nil
		}
		return nil, err
	}
	return &v1.CompleteExternalLoginResponse{
		AccessToken: pair.AccessToken, ExpiresIn: pair.ExpiresIn, RefreshToken: pair.RefreshToken, User: toProtoUser(user),
		MfaEnrollmentRequired: user.MfaEnrollmentRequired,
	}, nil
}

// LdapLogin implements proto ExternalAuthService/LdapLogin.
func (s *ExternalAuthService) LdapLogin(ctx context.Context, req *v1.LdapLoginRequest) (*v1.LdapLoginResponse, error) {
	user, pair, err := s.uc.LdapLogin(ctx, req.GetProvider(), req.GetUsername(), req.GetPassword(), clientIP(ctx), userAgent(ctx))
	if err != nil {
		if pending, ok := biz.AsMfaRequired(err); ok {
			return &v1.LdapLoginResponse{MfaRequired: true, MfaToken: pending.Token, MfaMethods: pending.Methods}, nil
		}
		return nil, err
	}
	return &v1.LdapLoginResponse{
		AccessToken: pair.AccessToken, ExpiresIn: pair.ExpiresIn, RefreshToken: pair.RefreshToken, User: toProtoUser(user),
		MfaEnrollmentRequired: user.MfaEnrollmentRequired,
	}, nil
}

// ListMyIdentities implements proto ExternalAuthService/ListMyIdentities.
func (s *ExternalAuthService) ListMyIdentities(ctx context.Context, _ *v1.ListMyIdentitiesRequest) (*v1.ListMyIdentitiesResponse, error) {
	userID, err := UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, err := s.uc.ListMine(ctx, userID)
	if err != nil {
		return nil, err
	}
	resp := &v1.ListMyIdentitiesResponse{Items: make([]*v1.MyIdentity, 0, len(items))}
	for _, it := range items {
		out := &v1.MyIdentity{Provider: it.Provider.Code, Name: it.Provider.Name, Type: it.Provider.Type}
		if it.Identity != nil {
			out.Bound, out.DisplayName, out.BindTime = true, it.Identity.DisplayName, timestamppb.New(it.Identity.CreateTime)
			if it.Identity.LastLoginTime != nil {
				out.LastLoginTime = timestamppb.New(*it.Identity.LastLoginTime)
			}
		}
		resp.Items = append(resp.Items, out)
	}
	return resp, nil
}

// StartIdentityBind implements proto ExternalAuthService/StartIdentityBind.
func (s *ExternalAuthService) StartIdentityBind(ctx context.Context, req *v1.StartIdentityBindRequest) (*v1.StartIdentityBindResponse, error) {
	userID, err := UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	authURL, state, err := s.start(ctx, req.GetProvider(), req.GetRedirectUri(), userID)
	if err != nil {
		return nil, err
	}
	return &v1.StartIdentityBindResponse{Url: authURL, State: state}, nil
}

// CompleteIdentityBind implements proto ExternalAuthService/CompleteIdentityBind.
func (s *ExternalAuthService) CompleteIdentityBind(ctx context.Context, req *v1.CompleteIdentityBindRequest) (*v1.CompleteIdentityBindResponse, error) {
	userID, err := UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.guard(ctx, func(string) error { return s.uc.CompleteBind(ctx, userID, req.GetState(), req.GetCode()) }); err != nil {
		return nil, bindError(err)
	}
	return &v1.CompleteIdentityBindResponse{}, nil
}

// BindLdapIdentity implements proto ExternalAuthService/BindLdapIdentity.
func (s *ExternalAuthService) BindLdapIdentity(ctx context.Context, req *v1.BindLdapIdentityRequest) (*v1.BindLdapIdentityResponse, error) {
	userID, err := UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.BindLdap(ctx, userID, req.GetProvider(), req.GetUsername(), req.GetPassword(), clientIP(ctx), userAgent(ctx)); err != nil {
		return nil, bindError(err)
	}
	return &v1.BindLdapIdentityResponse{}, nil
}

// UnbindMyIdentity implements proto ExternalAuthService/UnbindMyIdentity.
func (s *ExternalAuthService) UnbindMyIdentity(ctx context.Context, req *v1.UnbindMyIdentityRequest) (*v1.UnbindMyIdentityResponse, error) {
	userID, err := UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.Unbind(ctx, userID, req.GetProvider()); err != nil {
		return nil, err
	}
	return &v1.UnbindMyIdentityResponse{}, nil
}
