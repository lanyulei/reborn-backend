package biz

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	stderrors "errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lanyulei/reborn/backend/kit/deps"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/secretbox"

	v1 "github.com/lanyulei/reborn/backend/core/api/system/v1"

	"github.com/go-kratos/kratos/v3/errors"
)

// 三方登录哨兵错误，reason 与 api/system/v1 的 ErrorReason 枚举对齐。
var (
	// ErrExternalAuthFailed 三方登录没有完成：授权状态无效 / 过期 / 已用过，或向身份源换取身份失败。对外不区分
	// 具体原因（细节只记服务端日志），避免把身份源侧的报错原样透给匿名调用方。
	ErrExternalAuthFailed = errors.Unauthorized(v1.ErrorReason_EXTERNAL_AUTH_FAILED.String(), "external sign-in did not complete")
	// ErrExternalAccountUnbound 外部账号验证通过，但没有绑定本地用户，且身份源不允许自动建号。
	ErrExternalAccountUnbound = errors.Forbidden(v1.ErrorReason_EXTERNAL_ACCOUNT_UNBOUND.String(), "external account is not bound to a local user")
	// ErrExternalIdentityBound 绑定冲突：外部账号已绑定其它用户，或当前用户在该身份源下已有绑定。
	ErrExternalIdentityBound = errors.Conflict(v1.ErrorReason_EXTERNAL_IDENTITY_BOUND.String(), "external account or user is already bound")
	// ErrUserIdentityNotFound 没有这条绑定（仓储内部哨兵，不对外）。
	ErrUserIdentityNotFound = stderrors.New("user identity not found")
	// ErrAuthStateNotFound 授权中间状态不存在 / 已过期 / 已用过（仓储内部哨兵，对外统一 ErrExternalAuthFailed）。
	ErrAuthStateNotFound = stderrors.New("auth state not found")
)

const (
	// authStateTTL 授权中间状态的有效期：覆盖「跳到身份源、扫码 / 确认、跳回」的全过程。
	authStateTTL = 10 * time.Minute
	// externalCallbackPath 前端回调页路径：回调地址只允许落在这一页（不接受任意路径，防开放跳转被拿来接授权码）。
	externalCallbackPath = "/user/login/callback"
	// maxExternalPasswordLen LDAP 口令明文的字节上限。
	maxExternalPasswordLen = 256
	// maxIdentityDisplayLen 外部账号显示名落库的字符上限（与库表一致）。
	maxIdentityDisplayLen = 128
	// autoCreateAttempts 自动建号时登录名冲突的重试次数。
	autoCreateAttempts = 12
)

// ExternalProfile 身份源确认过的外部身份。
type ExternalProfile struct {
	// Subject 外部唯一标识（身份源内稳定且唯一）。
	Subject string
	// Username 外部登录名（自动建号时作本地登录名的候选）；可空。
	Username string
	// Name 显示名；可空。
	Name string
	// Email 邮箱；可空。
	Email string
	// EmailVerified 邮箱是否经身份源验证（企业目录类的身份源视为已验证）。
	EmailVerified bool
}

// UserIdentity 本地用户与外部账号的一条绑定。
type UserIdentity struct {
	ID            string
	UserID        string
	ProviderID    string
	Subject       string
	DisplayName   string
	CreateTime    time.Time
	LastLoginTime *time.Time
}

// AuthState 跳转授权的中间状态（一次性）。Hash 为 state 原文的 SHA-256。
type AuthState struct {
	Hash         []byte
	ProviderID   string
	RedirectURI  string
	Nonce        string
	CodeVerifier string
	// BindUserID 绑定模式下的发起人；空 = 登录模式。
	BindUserID string
	ExpireTime time.Time
}

// UserIdentityRepo 绑定仓储，由 data 层实现。
type UserIdentityRepo interface {
	// FindIdentity 按（身份源, 外部标识）取绑定；没有返回 ErrUserIdentityNotFound。
	FindIdentity(ctx context.Context, providerID, subject string) (*UserIdentity, error)
	// ListUserIdentities 某用户的全部绑定。
	ListUserIdentities(ctx context.Context, userID string) ([]*UserIdentity, error)
	// CreateIdentity 插入绑定；外部账号已被绑定或该用户在该身份源下已有绑定返回 ErrExternalIdentityBound。
	CreateIdentity(ctx context.Context, identity *UserIdentity) error
	// TouchIdentity 刷新显示名；login 为真时同时记最近登录时间。行不存在不报错。
	TouchIdentity(ctx context.Context, id, displayName string, login bool) error
	// DeleteIdentity 按 ID 删除绑定；幂等。
	DeleteIdentity(ctx context.Context, id string) error
	// DeleteUserIdentity 删除某用户在某身份源下的绑定；幂等。
	DeleteUserIdentity(ctx context.Context, userID, providerID string) error
}

// AuthStateRepo 授权中间状态仓储，由 data 层实现。
type AuthStateRepo interface {
	// SaveState 插入一条状态，并顺手清理已过期的行。
	SaveState(ctx context.Context, state *AuthState) error
	// ConsumeState 原子地删除并取回未过期的状态（一次性）；不存在 / 已过期 / 已用过返回 ErrAuthStateNotFound。
	ConsumeState(ctx context.Context, hash []byte) (*AuthState, error)
}

// AuthURLInput 生成授权地址的入参。
type AuthURLInput struct {
	State        string
	Nonce        string
	CodeVerifier string
	RedirectURI  string
	// UserAgent 发起方浏览器标识：在身份源自家客户端内打开时走客户端内免登地址（企业微信）。
	UserAgent string
}

// ExchangeInput 用授权码换取外部身份的入参。
type ExchangeInput struct {
	Code         string
	Nonce        string
	CodeVerifier string
	RedirectURI  string
}

// IdentityGateway 与身份源交互的出站网关，由 data 层实现（HTTP / LDAP 客户端都过出站地址策略）。
// secret 为解密后的密钥明文：实现不得写进日志、错误或返回值。
type IdentityGateway interface {
	// AuthURL 生成身份源的授权地址（仅跳转类型）。
	AuthURL(ctx context.Context, p *IdentityProvider, secret string, in AuthURLInput) (string, error)
	// Exchange 用授权码换取外部身份（仅跳转类型）。
	Exchange(ctx context.Context, p *IdentityProvider, secret string, in ExchangeInput) (*ExternalProfile, error)
	// PasswordAuth 向目录服务器校验账号口令（仅 LDAP）；账号不存在或口令错误返回 ErrInvalidCredentials。
	PasswordAuth(ctx context.Context, p *IdentityProvider, secret, username, password string) (*ExternalProfile, error)
}

// ExternalAuthDeps ExternalAuthUsecase 的依赖（wire.Struct 装配）。
type ExternalAuthDeps struct {
	Providers  IdentityProviderRepo
	Identities UserIdentityRepo
	States     AuthStateRepo
	Gateway    IdentityGateway
	Opener     secretbox.Opener
	Auth       *AuthUsecase
	Users      UserReader
	UserWriter UserWriter
	Roles      RoleReader
	Hasher     *PasswordHasher
	Logger     *slog.Logger
}

// ExternalAuthUsecase 三方登录用例：跳转授权的发起与回调、LDAP 口令登录、账号绑定与解绑。
// 令牌签发、登录审计与失败限量都复用 AuthUsecase（同一套口径）。
type ExternalAuthUsecase struct {
	d *ExternalAuthDeps
}

// NewExternalAuthUsecase new an ExternalAuthUsecase。
func NewExternalAuthUsecase(d *ExternalAuthDeps) (*ExternalAuthUsecase, error) {
	if err := deps.Require("external auth usecase", map[string]any{
		"Providers": d.Providers, "Identities": d.Identities, "States": d.States, "Gateway": d.Gateway,
		"Auth": d.Auth, "Users": d.Users, "UserWriter": d.UserWriter, "Roles": d.Roles, "Hasher": d.Hasher, "Logger": d.Logger,
	}); err != nil {
		return nil, err
	}
	return &ExternalAuthUsecase{d: d}, nil
}

// LoginProviders 登录页可用的身份源（启用的）。
func (uc *ExternalAuthUsecase) LoginProviders(ctx context.Context) ([]*IdentityProvider, error) {
	return uc.d.Providers.ListProviders(ctx, true)
}

// enabledProvider 按编码取启用的身份源；不存在与未启用同一口径（不泄露停用的身份源是否存在）。
func (uc *ExternalAuthUsecase) enabledProvider(ctx context.Context, code string) (*IdentityProvider, error) {
	p, err := uc.d.Providers.GetProviderByCode(ctx, code)
	if err != nil {
		return nil, err
	}
	if !p.Enabled {
		return nil, ErrIdentityProviderNotFound
	}
	return p, nil
}

// openSecret 解密身份源密钥；没有密钥或主密钥不可用都按配置错误返回。
func (uc *ExternalAuthUsecase) openSecret(p *IdentityProvider) (string, error) {
	if !p.HasSecret() || uc.d.Opener == nil {
		return "", ErrIdentitySecretUnavailable
	}
	secret, err := uc.d.Opener.Open(p.Secret)
	if err != nil {
		if stderrors.Is(err, secretbox.ErrUnavailable) {
			return "", ErrIdentitySecretUnavailable
		}
		return "", fmt.Errorf("open identity provider secret: %w", err)
	}
	return secret, nil
}

// Start 发起跳转授权：生成一次性 state（原文只返回给浏览器，库里存哈希）、PKCE 校验串与 nonce（只存服务端），
// 返回身份源的授权地址。bindUserID 非空为绑定模式（state 记下发起人，回调时核对）。
func (uc *ExternalAuthUsecase) Start(ctx context.Context, code, redirectURI, bindUserID, userAgent string) (authURL, state string, err error) {
	p, err := uc.enabledProvider(ctx, code)
	if err != nil {
		return "", "", err
	}
	if !p.Redirect() {
		return "", "", identityInvalidf("identity provider %q does not use redirect sign-in", p.Code)
	}
	if err := validateCallbackURI(redirectURI); err != nil {
		return "", "", err
	}
	secret, err := uc.openSecret(p)
	if err != nil {
		return "", "", err
	}
	state, err = randomToken()
	if err != nil {
		return "", "", err
	}
	nonce, err := randomToken()
	if err != nil {
		return "", "", err
	}
	verifier, err := randomToken()
	if err != nil {
		return "", "", err
	}
	authURL, err = uc.d.Gateway.AuthURL(ctx, p, secret, AuthURLInput{
		State: state, Nonce: nonce, CodeVerifier: verifier, RedirectURI: redirectURI, UserAgent: userAgent,
	})
	if err != nil {
		uc.d.Logger.WarnContext(ctx, "build external authorize url failed", "provider", p.Code, "error", err)
		return "", "", ErrExternalAuthFailed
	}
	if err := uc.d.States.SaveState(ctx, &AuthState{
		Hash: hashAuthState(state), ProviderID: p.ID, RedirectURI: redirectURI, Nonce: nonce, CodeVerifier: verifier,
		BindUserID: bindUserID, ExpireTime: time.Now().Add(authStateTTL),
	}); err != nil {
		return "", "", fmt.Errorf("save auth state: %w", err)
	}
	return authURL, state, nil
}

// exchange 核销 state 并向身份源换取外部身份。wantBindUser 为空表示登录模式：登录回调不接受绑定用的 state，
// 绑定回调只接受发起人本人的 state（两种 state 不能互相顶替）。
func (uc *ExternalAuthUsecase) exchange(ctx context.Context, state, code, wantBindUser string) (*IdentityProvider, *ExternalProfile, error) {
	st, err := uc.d.States.ConsumeState(ctx, hashAuthState(state))
	if err != nil {
		if stderrors.Is(err, ErrAuthStateNotFound) {
			return nil, nil, ErrExternalAuthFailed
		}
		return nil, nil, fmt.Errorf("consume auth state: %w", err)
	}
	if st.BindUserID != wantBindUser {
		uc.d.Logger.WarnContext(ctx, "external auth state used in the wrong mode", "provider_id", st.ProviderID)
		return nil, nil, ErrExternalAuthFailed
	}
	p, err := uc.d.Providers.GetProvider(ctx, st.ProviderID)
	if err != nil {
		if stderrors.Is(err, ErrIdentityProviderNotFound) {
			return nil, nil, ErrExternalAuthFailed
		}
		return nil, nil, err
	}
	if !p.Enabled || !p.Redirect() {
		return nil, nil, ErrExternalAuthFailed
	}
	secret, err := uc.openSecret(p)
	if err != nil {
		return nil, nil, err
	}
	profile, err := uc.d.Gateway.Exchange(ctx, p, secret, ExchangeInput{
		Code: code, Nonce: st.Nonce, CodeVerifier: st.CodeVerifier, RedirectURI: st.RedirectURI,
	})
	if err != nil {
		uc.d.Logger.WarnContext(ctx, "external identity exchange failed", "provider", p.Code, "error", err)
		return nil, nil, ErrExternalAuthFailed
	}
	if err := checkProfile(profile); err != nil {
		uc.d.Logger.WarnContext(ctx, "external identity is unusable", "provider", p.Code, "error", err)
		return nil, nil, ErrExternalAuthFailed
	}
	return p, profile, nil
}

// Complete 登录回调：换取外部身份 → 找到（或按配置关联 / 新建）本地用户 → 签发双令牌。
// 没有完成（state 无效 / 过期 / 已用过、身份源拒绝或出错）落一条 LoginResultExternalFailed 的登录日志：只有来源
// 与结果，不落 state、授权码与身份源的应答。本接口免登录——这类失败由 service 层按来源 IP 限量
// （ExternalAuthService.guard，超出后在进到这里之前就被拒），刷不了表。
func (uc *ExternalAuthUsecase) Complete(ctx context.Context, state, code, ip, userAgent string) (*User, *TokenPair, error) {
	p, profile, err := uc.exchange(ctx, state, code, "")
	if err != nil {
		if stderrors.Is(err, ErrExternalAuthFailed) {
			uc.d.Auth.recordLogin(ctx, &LoginLog{Result: LoginResultExternalFailed, IP: ip, UserAgent: userAgent})
		}
		return nil, nil, err
	}
	return uc.signIn(ctx, p, profile, ip, userAgent)
}

// CompleteBind 绑定回调：state 必须是 userID 本人发起的绑定。
func (uc *ExternalAuthUsecase) CompleteBind(ctx context.Context, userID, state, code string) error {
	if userID == "" {
		return ErrTokenInvalid
	}
	p, profile, err := uc.exchange(ctx, state, code, userID)
	if err != nil {
		return err
	}
	return uc.bind(ctx, userID, p, profile)
}

// LdapLogin LDAP 口令登录。失败限量与本地登录共用同一个限量器（键带身份源前缀，不与同名本地账号互相锁定）；
// 账号不存在与口令错误统一 ErrInvalidCredentials。
func (uc *ExternalAuthUsecase) LdapLogin(ctx context.Context, code, username, password, ip, userAgent string) (*User, *TokenPair, error) {
	p, profile, err := uc.ldapAuth(ctx, code, username, password, ip, userAgent)
	if err != nil {
		return nil, nil, err
	}
	return uc.signIn(ctx, p, profile, ip, userAgent)
}

// BindLdap 当前用户绑定 LDAP 账号：口令校验通过即绑定。
func (uc *ExternalAuthUsecase) BindLdap(ctx context.Context, userID, code, username, password, ip, userAgent string) error {
	if userID == "" {
		return ErrTokenInvalid
	}
	p, profile, err := uc.ldapAuth(ctx, code, username, password, ip, userAgent)
	if err != nil {
		return err
	}
	return uc.bind(ctx, userID, p, profile)
}

// ldapAuth 向目录服务器校验账号口令（带失败限量与并发闸）。
func (uc *ExternalAuthUsecase) ldapAuth(ctx context.Context, code, username, password, ip, userAgent string) (*IdentityProvider, *ExternalProfile, error) {
	p, err := uc.enabledProvider(ctx, code)
	if err != nil {
		return nil, nil, err
	}
	if p.Type != IdentityTypeLDAP {
		return nil, nil, identityInvalidf("identity provider %q is not an LDAP directory", p.Code)
	}
	username = strings.TrimSpace(username)
	password, err = DecodeField(password)
	if err != nil {
		return nil, nil, err
	}
	// 空口令必须在这里挡住：多数目录服务器把「DN + 空口令」的绑定当作匿名绑定并返回成功。
	if username == "" || password == "" || len(password) > maxExternalPasswordLen {
		return nil, nil, ErrInvalidCredentials
	}
	limiter, key := uc.d.Auth.limiter, p.Code+"/"+username
	if blocked, record := limiter.check(ctx, key, ip); blocked {
		uc.d.Logger.WarnContext(ctx, "ldap login throttled after repeated failures", "provider", p.Code, "ip", ip)
		if record {
			uc.d.Auth.recordLogin(ctx, &LoginLog{Username: truncateRunes(username, 64), Result: LoginResultThrottled, IP: ip, UserAgent: userAgent})
		}
		return nil, nil, ErrLoginThrottled
	}
	leave, err := limiter.enter(ctx, ip)
	if err != nil {
		return nil, nil, err
	}
	defer leave()
	secret, err := uc.openSecret(p)
	if err != nil {
		return nil, nil, err
	}
	profile, err := uc.d.Gateway.PasswordAuth(ctx, p, secret, username, password)
	if err != nil {
		if stderrors.Is(err, ErrInvalidCredentials) {
			limiter.failed(ctx, key, ip)
			uc.d.Auth.recordLogin(ctx, &LoginLog{Username: truncateRunes(username, 64), Result: LoginResultWrongPassword, IP: ip, UserAgent: userAgent})
			return nil, nil, ErrInvalidCredentials
		}
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		uc.d.Logger.WarnContext(ctx, "ldap authentication failed", "provider", p.Code, "error", err)
		return nil, nil, ErrExternalAuthFailed
	}
	if err := checkProfile(profile); err != nil {
		uc.d.Logger.WarnContext(ctx, "ldap identity is unusable", "provider", p.Code, "error", err)
		return nil, nil, ErrExternalAuthFailed
	}
	limiter.passed(ctx, key, ip)
	return p, profile, nil
}

// signIn 外部身份已确认：定位本地用户并签发令牌。外部账号没有对应的本地用户（未绑定且不自动建号，或绑定的
// 用户刚被删除）落一条 LoginResultUserNotFound 的登录日志，登录名记外部账号的登录名（见 externalLoginName）。
func (uc *ExternalAuthUsecase) signIn(ctx context.Context, p *IdentityProvider, profile *ExternalProfile, ip, userAgent string) (*User, *TokenPair, error) {
	userID, err := uc.resolveUser(ctx, p, profile)
	if err != nil {
		if stderrors.Is(err, ErrExternalAccountUnbound) {
			uc.d.Logger.InfoContext(ctx, "external account is not bound", "provider", p.Code)
			uc.recordUnbound(ctx, profile, ip, userAgent)
		}
		return nil, nil, err
	}
	user, pair, err := uc.d.Auth.loginResolved(ctx, userID, ip, userAgent)
	if stderrors.Is(err, ErrExternalAccountUnbound) {
		uc.recordUnbound(ctx, profile, ip, userAgent)
	}
	return user, pair, err
}

// recordUnbound 落「外部账号没有对应的本地用户」的登录日志。
func (uc *ExternalAuthUsecase) recordUnbound(ctx context.Context, profile *ExternalProfile, ip, userAgent string) {
	uc.d.Auth.recordLogin(ctx, &LoginLog{Username: externalLoginName(profile), Result: LoginResultUserNotFound, IP: ip, UserAgent: userAgent})
}

// externalLoginName 登录日志里记的外部账号登录名：外部登录名 → 邮箱 → 显示名，截到登录名列的长度。
// 外部唯一标识（subject）不落登录日志。
func externalLoginName(p *ExternalProfile) string {
	for _, s := range []string{p.Username, p.Email, p.Name} {
		if s = strings.TrimSpace(s); s != "" {
			return truncateRunes(s, 64)
		}
	}
	return ""
}

// resolveUser 外部身份 → 本地用户 ID。顺序：已有绑定 → 按已验证邮箱关联（身份源开启时）→ 自动建号（身份源开启时）
// → ErrExternalAccountUnbound。
func (uc *ExternalAuthUsecase) resolveUser(ctx context.Context, p *IdentityProvider, profile *ExternalProfile) (string, error) {
	if userID, ok, err := uc.boundUser(ctx, p, profile, true); err != nil || ok {
		return userID, err
	}
	if p.MatchEmail && profile.EmailVerified && profile.Email != "" {
		u, err := uc.userByEmail(ctx, profile.Email)
		if err != nil {
			return "", err
		}
		if u != nil {
			return uc.attach(ctx, u.ID, p, profile)
		}
	}
	if p.AutoCreate {
		u, err := uc.createUser(ctx, p, profile)
		if err != nil {
			return "", err
		}
		return uc.attach(ctx, u.ID, p, profile)
	}
	return "", ErrExternalAccountUnbound
}

// boundUser 取外部账号已绑定的本地用户。绑定指向的用户已被删除时清掉这条陈旧绑定并按未绑定处理
// （用户是软删，绑定行不会被外键带走）。
func (uc *ExternalAuthUsecase) boundUser(ctx context.Context, p *IdentityProvider, profile *ExternalProfile, login bool) (userID string, ok bool, err error) {
	identity, err := uc.d.Identities.FindIdentity(ctx, p.ID, profile.Subject)
	if err != nil {
		if stderrors.Is(err, ErrUserIdentityNotFound) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("find user identity: %w", err)
	}
	if _, err := uc.d.Users.GetUser(ctx, identity.UserID); err != nil {
		if !stderrors.Is(err, ErrUserNotFound) {
			return "", false, fmt.Errorf("get bound user: %w", err)
		}
		if derr := uc.d.Identities.DeleteIdentity(ctx, identity.ID); derr != nil {
			return "", false, fmt.Errorf("delete stale user identity: %w", derr)
		}
		return "", false, nil
	}
	if terr := uc.d.Identities.TouchIdentity(ctx, identity.ID, identityDisplay(profile), login); terr != nil {
		uc.d.Logger.WarnContext(ctx, "touch user identity failed", "error", terr)
	}
	return identity.UserID, true, nil
}

// attach 给本地用户挂上外部账号。并发的另一个回调先落了同一条绑定时按它的结果走。
func (uc *ExternalAuthUsecase) attach(ctx context.Context, userID string, p *IdentityProvider, profile *ExternalProfile) (string, error) {
	id, err := idgen.NewID()
	if err != nil {
		return "", err
	}
	now := time.Now().UTC()
	err = uc.d.Identities.CreateIdentity(ctx, &UserIdentity{
		ID: id, UserID: userID, ProviderID: p.ID, Subject: profile.Subject, DisplayName: identityDisplay(profile),
		CreateTime: now, LastLoginTime: &now,
	})
	if err == nil {
		return userID, nil
	}
	if !stderrors.Is(err, ErrExternalIdentityBound) {
		return "", fmt.Errorf("create user identity: %w", err)
	}
	if owner, ok, ferr := uc.boundUser(ctx, p, profile, true); ferr != nil {
		return "", ferr
	} else if ok {
		return owner, nil
	}
	// 外部账号没有被绑定，那冲突的就是「这个本地用户在该身份源下已绑了别的外部账号」：不替换，按未绑定拒绝。
	return "", ErrExternalAccountUnbound
}

// userByEmail 按邮箱找唯一的本地用户（不区分大小写）；没有或不唯一返回 nil。超级管理员永不按邮箱关联：
// 身份源侧能改邮箱的人不应由此拿到平台最高权限，要用就由本人登录后手动绑定。
func (uc *ExternalAuthUsecase) userByEmail(ctx context.Context, email string) (*User, error) {
	users, _, err := uc.d.Users.ListUsers(ctx, UserFilter{Keyword: email, Exact: true}, 1, 10)
	if err != nil {
		return nil, fmt.Errorf("find user by email: %w", err)
	}
	var match *User
	for _, u := range users {
		if !strings.EqualFold(u.Email, email) {
			continue
		}
		if match != nil {
			return nil, nil
		}
		match = u
	}
	if match == nil || match.IsAdmin {
		return nil, nil
	}
	return match, nil
}

// createUser 自动建号：登录名取外部登录名 / 邮箱前缀（清洗成本地登录名规则），冲突时加后缀重试；口令是一段不外传的
// 随机串（等于不可用口令，只能经身份源登录或由管理员重置）；角色与手工建号一致（全部内置角色）。
func (uc *ExternalAuthUsecase) createUser(ctx context.Context, p *IdentityProvider, profile *ExternalProfile) (*User, error) {
	random, err := randomToken()
	if err != nil {
		return nil, err
	}
	hash, err := uc.d.Hasher.Hash(random)
	if err != nil {
		return nil, fmt.Errorf("hash password: %w", err)
	}
	roles, err := uc.d.Roles.ListBuiltinRoleIDs(ctx)
	if err != nil {
		return nil, err
	}
	base := localUsername(profile, p.Code)
	email := profile.Email
	if !profile.EmailVerified {
		email = ""
	}
	nickname := truncateRunes(orDefault(strings.TrimSpace(profile.Name), base), 64)
	for attempt := range autoCreateAttempts {
		username := base
		if attempt > 0 {
			suffix, err := randomToken()
			if err != nil {
				return nil, err
			}
			tail := "-" + strings.ToLower(strings.NewReplacer("-", "", "_", "").Replace(suffix))[:4]
			username = truncateRunes(base, 64-len(tail)) + tail
		}
		id, err := idgen.NewID()
		if err != nil {
			return nil, err
		}
		now := time.Now().UTC()
		u := &User{
			ID: id, Username: username, Password: hash, Nickname: nickname, Email: email, Gender: GenderUnknown,
			Status: StatusEnabled, CreateTime: now, UpdateTime: now,
		}
		err = uc.d.UserWriter.CreateUserWithRoles(ctx, u, roles)
		switch {
		case err == nil:
			uc.d.Logger.InfoContext(ctx, "user created from external identity", "provider", p.Code, "user_id", u.ID, "username", u.Username)
			return u, nil
		case stderrors.Is(err, ErrUserEmailExists):
			// 邮箱已被别的本地用户占用（没开按邮箱关联，或对方是超管）：建号但不带邮箱。
			email = ""
		case stderrors.Is(err, ErrUserExists):
		default:
			return nil, fmt.Errorf("create user from external identity: %w", err)
		}
	}
	return nil, fmt.Errorf("create user from external identity: no free username derived from %q", base)
}

// bind 把外部账号绑到 userID：已绑定给本人按成功处理；绑定给别人（且那人还在）或本人在该身份源下已有别的绑定
// 返回 ErrExternalIdentityBound。
func (uc *ExternalAuthUsecase) bind(ctx context.Context, userID string, p *IdentityProvider, profile *ExternalProfile) error {
	owner, ok, err := uc.boundUser(ctx, p, profile, false)
	if err != nil {
		return err
	}
	if ok {
		if owner == userID {
			return nil
		}
		return ErrExternalIdentityBound
	}
	id, err := idgen.NewID()
	if err != nil {
		return err
	}
	return uc.d.Identities.CreateIdentity(ctx, &UserIdentity{
		ID: id, UserID: userID, ProviderID: p.ID, Subject: profile.Subject, DisplayName: identityDisplay(profile), CreateTime: time.Now().UTC(),
	})
}

// MyIdentity 当前用户在一个身份源下的绑定情况。
type MyIdentity struct {
	Provider *IdentityProvider
	// Identity 已绑定时非空。
	Identity *UserIdentity
}

// ListMine 当前用户的绑定情况：启用的身份源都列出；已绑定但身份源已停用的也列出（便于解绑）。
func (uc *ExternalAuthUsecase) ListMine(ctx context.Context, userID string) ([]MyIdentity, error) {
	providers, err := uc.d.Providers.ListProviders(ctx, false)
	if err != nil {
		return nil, err
	}
	identities, err := uc.d.Identities.ListUserIdentities(ctx, userID)
	if err != nil {
		return nil, fmt.Errorf("list user identities: %w", err)
	}
	byProvider := make(map[string]*UserIdentity, len(identities))
	for _, it := range identities {
		byProvider[it.ProviderID] = it
	}
	out := make([]MyIdentity, 0, len(providers))
	for _, p := range providers {
		identity := byProvider[p.ID]
		if p.Enabled || identity != nil {
			out = append(out, MyIdentity{Provider: p, Identity: identity})
		}
	}
	return out, nil
}

// Unbind 解除当前用户在某身份源下的绑定（身份源停用也可解）；没有绑定同样成功。
func (uc *ExternalAuthUsecase) Unbind(ctx context.Context, userID, code string) error {
	p, err := uc.d.Providers.GetProviderByCode(ctx, code)
	if err != nil {
		return err
	}
	if err := uc.d.Identities.DeleteUserIdentity(ctx, userID, p.ID); err != nil {
		return fmt.Errorf("delete user identity: %w", err)
	}
	return nil
}

// loginResolved 身份已由外部身份源确认：按用户 ID 签发双令牌并落登录日志。账号状态与令牌落库的并发保护
// 与口令登录同口径（issueTokens 以当前口令哈希为条件插入）。账号开启了二次验证时不签发令牌，返回 *MfaRequired
// （与 Login 同口径）。
func (uc *AuthUsecase) loginResolved(ctx context.Context, userID, ip, userAgent string) (*User, *TokenPair, error) {
	u, err := uc.userReader.GetUser(ctx, userID)
	if err != nil {
		if errors.Is(err, ErrUserNotFound) {
			return nil, nil, ErrExternalAccountUnbound
		}
		return nil, nil, fmt.Errorf("get user: %w", err)
	}
	// 口令哈希只在按用户名的认证读路径上带出；用户名在删除后可被新账号复用，两次读之间换了人就不签发。
	cred, err := uc.userReader.GetUserByUsername(ctx, u.Username)
	if err != nil || cred.ID != u.ID {
		if err != nil && !errors.Is(err, ErrUserNotFound) {
			return nil, nil, fmt.Errorf("get user by username: %w", err)
		}
		return nil, nil, ErrExternalAccountUnbound
	}
	if cred.Status != StatusEnabled {
		uc.recordLogin(ctx, &LoginLog{UserID: cred.ID, Username: cred.Username, Result: LoginResultAccountDisabled, IP: ip, UserAgent: userAgent})
		return nil, nil, ErrAccountDisabled
	}
	// 外部身份源确认的只是第一步：账号开启了二次验证时同样转入第二步（不按身份源豁免）。
	if pending, err := uc.mfa.begin(ctx, cred); err != nil {
		return nil, nil, err
	} else if pending != nil {
		return nil, nil, pending
	}
	pair, err := uc.issueTokens(ctx, cred, time.Now())
	if err != nil {
		uc.recordLogin(ctx, &LoginLog{UserID: cred.ID, Username: cred.Username, Result: LoginResultTokenIssueFailed, IP: ip, UserAgent: userAgent})
		if errors.Is(err, ErrInvalidCredentials) {
			// 签发的瞬间口令被改写或账号被停用：外部登录没有「口令错误」的语义，按没有完成处理，重试即可。
			return nil, nil, ErrExternalAuthFailed
		}
		return nil, nil, err
	}
	uc.recordLogin(ctx, &LoginLog{UserID: cred.ID, Username: cred.Username, Result: LoginResultSuccess, IP: ip, UserAgent: userAgent})
	cred.MfaEnrollmentRequired = uc.mfa.Enforced() && !cred.Machine && uc.mfa.settings.appliesTo(cred.IsAdmin)
	cred.Password = ""
	return cred, pair, nil
}

// validateCallbackURI 回调地址：http / https、有主机、路径恰为前端回调页、不带账号 / 查询串 / 片段。
// 是否登记过由身份源侧校验；这里收紧形态，避免把授权码引到站内别的页面或带参数的地址上。
func validateCallbackURI(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" || u.User != nil ||
		u.Path != externalCallbackPath || u.RawQuery != "" || u.Fragment != "" || u.Opaque != "" {
		return identityInvalidf("redirect_uri must be <site>%s without query or fragment", externalCallbackPath)
	}
	return nil
}

// checkProfile 外部身份的最低要求：有唯一标识，且长度落得进库。
func checkProfile(p *ExternalProfile) error {
	if p == nil || p.Subject == "" {
		return stderrors.New("external profile has no subject")
	}
	if len(p.Subject) > 255 {
		return stderrors.New("external subject is too long")
	}
	return nil
}

// identityDisplay 绑定页展示用的外部账号显示名：显示名 → 登录名 → 邮箱。
func identityDisplay(p *ExternalProfile) string {
	for _, s := range []string{p.Name, p.Username, p.Email} {
		if s = strings.TrimSpace(s); s != "" {
			return truncateRunes(s, maxIdentityDisplayLen)
		}
	}
	return ""
}

// localUsername 由外部身份派生本地登录名候选（3-64 位字母 / 数字 / 下划线 / 中划线）：外部登录名 → 邮箱前缀 →
// 身份源编码加随机尾巴的兜底（由调用方的冲突重试补尾巴）。
func localUsername(p *ExternalProfile, providerCode string) string {
	local, _, _ := strings.Cut(p.Email, "@")
	for _, candidate := range []string{p.Username, local} {
		if name := sanitizeUsername(candidate); len(name) >= 3 {
			return name
		}
	}
	return sanitizeUsername(providerCode + "-user")
}

// sanitizeUsername 只保留本地登录名允许的字符（其余丢弃），截到 64 位。
func sanitizeUsername(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			b.WriteRune(r)
		} else if r == '.' || r == '@' || r == ' ' {
			b.WriteByte('-')
		}
		if b.Len() >= 64 {
			break
		}
	}
	return strings.Trim(b.String(), "-")
}

// truncateRunes 按字符截断。
func truncateRunes(s string, n int) string {
	if n <= 0 {
		return ""
	}
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	return string([]rune(s)[:n])
}

// randomToken 32 字节随机数的 base64url（43 个字符）：用作 state、nonce 与 PKCE 校验串（符合 RFC 7636 的字符集与长度）。
func randomToken() (string, error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("generate random token: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(buf), nil
}

// hashAuthState state 原文的 SHA-256（库里只存它）。
func hashAuthState(state string) []byte {
	sum := sha256.Sum256([]byte(state))
	return sum[:]
}
