package biz

import (
	"context"
	stderrors "errors"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lanyulei/reborn/backend/kit/deps"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/netguard"
	"github.com/lanyulei/reborn/backend/kit/secretbox"

	v1 "github.com/lanyulei/reborn/backend/core/api/system/v1"

	"github.com/go-kratos/kratos/v3/errors"
)

// 身份源类型，与库表 system_identity_provider.type 的 CHECK、proto 校验白名单一致。
const (
	// IdentityTypeOIDC 标准 OpenID Connect（授权码 + PKCE）。
	IdentityTypeOIDC = "oidc"
	// IdentityTypeLDAP 目录服务器口令校验（没有跳转授权）。
	IdentityTypeLDAP = "ldap"
	// IdentityTypeFeishu 飞书。
	IdentityTypeFeishu = "feishu"
	// IdentityTypeDingtalk 钉钉。
	IdentityTypeDingtalk = "dingtalk"
	// IdentityTypeWecom 企业微信。
	IdentityTypeWecom = "wecom"
)

// 身份源配置的缺省值（留空时生效）。
const (
	defaultOIDCScopes        = "openid profile email"
	defaultOIDCUsernameClaim = "preferred_username"
	defaultLDAPUsernameAttr  = "uid"
	defaultLDAPNameAttr      = "cn"
	defaultLDAPEmailAttr     = "mail"
	// ldapUsernamePlaceholder 过滤条件里的登录名占位符（代入时按 LDAP 规则转义）。
	ldapUsernamePlaceholder = "{username}"
	// maxIdentitySecretLen 密钥明文的字符上限（与 proto 一致）。
	maxIdentitySecretLen = 1024
)

// 身份源域哨兵错误，reason 与 api/system/v1 的 ErrorReason 枚举对齐。
var (
	// ErrIdentityProviderNotFound 身份源不存在或未启用。
	ErrIdentityProviderNotFound = errors.NotFound(v1.ErrorReason_IDENTITY_PROVIDER_NOT_FOUND.String(), "identity provider not found")
	// ErrIdentityProviderCodeExists 身份源编码已被占用。
	ErrIdentityProviderCodeExists = errors.Conflict(v1.ErrorReason_IDENTITY_PROVIDER_CODE_EXISTS.String(), "identity provider code already exists")
	// ErrIdentitySecretUnavailable 主密钥未配置：密钥无法加密保存 / 解密使用。
	ErrIdentitySecretUnavailable = identityInvalidf("secret storage is unavailable: master key is not configured")
)

// identityInvalidf 身份源配置不合法（400）。
func identityInvalidf(format string, args ...any) *errors.Error {
	return errors.BadRequest(v1.ErrorReason_IDENTITY_PROVIDER_INVALID.String(), fmt.Sprintf(format, args...))
}

// IdentityProviderConfig 身份源的非密钥配置；各类型只用到其中一部分字段。整体以 jsonb 落库。
type IdentityProviderConfig struct {
	// ClientID OIDC 的 client_id、飞书的 App ID、钉钉的 Client ID。
	ClientID string `json:"client_id,omitempty"`
	// Issuer OIDC 签发方地址。
	Issuer string `json:"issuer,omitempty"`
	// Scopes OIDC 申请的范围，空格分隔。
	Scopes string `json:"scopes,omitempty"`
	// UsernameClaim OIDC 自动建号时取登录名的声明。
	UsernameClaim string `json:"username_claim,omitempty"`
	// CorpID 企业微信 CorpID；钉钉 CorpId（只允许该组织成员登录）。
	CorpID string `json:"corp_id,omitempty"`
	// AgentID 企业微信自建应用 AgentId。
	AgentID string `json:"agent_id,omitempty"`
	// LDAPURL 目录服务器地址（ldap:// 或 ldaps://）。
	LDAPURL string `json:"ldap_url,omitempty"`
	// LDAPStartTLS ldap:// 连接后升级 TLS。
	LDAPStartTLS bool `json:"ldap_start_tls,omitempty"`
	// LDAPSkipVerify 不校验服务器证书。
	LDAPSkipVerify bool `json:"ldap_skip_verify,omitempty"`
	// LDAPBindDN 查找用户的服务账号 DN。
	LDAPBindDN string `json:"ldap_bind_dn,omitempty"`
	// LDAPBaseDN 查找用户的起点 DN。
	LDAPBaseDN string `json:"ldap_base_dn,omitempty"`
	// LDAPUserFilter 查找用户的过滤条件（含 {username}）。
	LDAPUserFilter string `json:"ldap_user_filter,omitempty"`
	// LDAPUsernameAttr 登录名属性（也是外部唯一标识）。
	LDAPUsernameAttr string `json:"ldap_username_attr,omitempty"`
	// LDAPNameAttr 显示名属性。
	LDAPNameAttr string `json:"ldap_name_attr,omitempty"`
	// LDAPEmailAttr 邮箱属性。
	LDAPEmailAttr string `json:"ldap_email_attr,omitempty"`
}

// OIDCScopes 实际申请的范围列表（留空取缺省）。
func (c *IdentityProviderConfig) OIDCScopes() []string {
	scopes := strings.Fields(c.Scopes)
	if len(scopes) == 0 {
		scopes = strings.Fields(defaultOIDCScopes)
	}
	return scopes
}

// OIDCUsernameClaim 取登录名的声明（留空取缺省）。
func (c *IdentityProviderConfig) OIDCUsernameClaim() string {
	return orDefault(c.UsernameClaim, defaultOIDCUsernameClaim)
}

// LDAPAttrs 登录名 / 显示名 / 邮箱属性名（留空取缺省）。
func (c *IdentityProviderConfig) LDAPAttrs() (username, name, email string) {
	return orDefault(c.LDAPUsernameAttr, defaultLDAPUsernameAttr), orDefault(c.LDAPNameAttr, defaultLDAPNameAttr), orDefault(c.LDAPEmailAttr, defaultLDAPEmailAttr)
}

// LDAPFilter 把登录名（已按 LDAP 规则转义）代入过滤条件。
func (c *IdentityProviderConfig) LDAPFilter(escapedUsername string) string {
	return strings.ReplaceAll(c.LDAPUserFilter, ldapUsernamePlaceholder, escapedUsername)
}

func orDefault(s, fallback string) string {
	if s == "" {
		return fallback
	}
	return s
}

// IdentityProvider 身份源领域模型。Secret 为密文（kit/secretbox）：只在本域内解密使用，不出 service 层。
type IdentityProvider struct {
	ID         string
	Code       string
	Name       string
	Type       string
	Enabled    bool
	Sort       int32
	AutoCreate bool
	MatchEmail bool
	Config     IdentityProviderConfig
	Secret     []byte
	// IdentityCount 已绑定的账号数（列表读路径回填）。
	IdentityCount int64
	CreateTime    time.Time
	UpdateTime    time.Time
}

// HasSecret 是否已保存密钥。
func (p *IdentityProvider) HasSecret() bool { return len(p.Secret) > 0 }

// Redirect 是否走跳转授权（LDAP 以外的类型）。
func (p *IdentityProvider) Redirect() bool { return p.Type != IdentityTypeLDAP }

// IdentityProviderInput 新建 / 更新身份源的入参；Secret 为明文，空表示不改（新建时即不设）。
type IdentityProviderInput struct {
	Code       string
	Name       string
	Type       string
	Sort       int32
	AutoCreate bool
	MatchEmail bool
	Config     IdentityProviderConfig
	Secret     string
	Enabled    bool
}

// IdentityProviderRepo 身份源仓储，由 data 层实现。
type IdentityProviderRepo interface {
	// ListProviders 未删除的身份源，按 sort、code 升序；enabledOnly 只取启用的。带已绑定账号数。
	ListProviders(ctx context.Context, enabledOnly bool) ([]*IdentityProvider, error)
	// GetProvider 按 ID 取未删除的身份源；不存在返回 ErrIdentityProviderNotFound。
	GetProvider(ctx context.Context, id string) (*IdentityProvider, error)
	// GetProviderByCode 按编码取未删除的身份源；不存在返回 ErrIdentityProviderNotFound。
	GetProviderByCode(ctx context.Context, code string) (*IdentityProvider, error)
	// CreateProvider 插入（停用态）；编码冲突返回 ErrIdentityProviderCodeExists。
	CreateProvider(ctx context.Context, p *IdentityProvider) error
	// UpdateProvider 覆盖 name / sort / auto_create / match_email / config / secret；不存在返回 ErrIdentityProviderNotFound。
	UpdateProvider(ctx context.Context, p *IdentityProvider) error
	// SetProviderEnabled 启停；不存在返回 ErrIdentityProviderNotFound。
	SetProviderEnabled(ctx context.Context, id string, enabled bool) error
	// DeleteProvider 软删，并同事务物理删除该身份源下的全部绑定与授权中间状态；不存在返回 ErrIdentityProviderNotFound。
	DeleteProvider(ctx context.Context, id string) error
}

// IdentityProviderDeps IdentityProviderUsecase 的依赖（wire.Struct 装配）。
type IdentityProviderDeps struct {
	Repo     IdentityProviderRepo
	Sealer   secretbox.Sealer
	Outbound netguard.Policy
}

// IdentityProviderUsecase 身份源管理用例：配置校验、密钥加密与启停。
type IdentityProviderUsecase struct {
	d *IdentityProviderDeps
}

// NewIdentityProviderUsecase new an IdentityProviderUsecase（必填：Repo）。
func NewIdentityProviderUsecase(d *IdentityProviderDeps) (*IdentityProviderUsecase, error) {
	if err := deps.Require("identity provider usecase", map[string]any{"Repo": d.Repo}); err != nil {
		return nil, err
	}
	return &IdentityProviderUsecase{d: d}, nil
}

// List 全部身份源（含停用的）。
func (uc *IdentityProviderUsecase) List(ctx context.Context) ([]*IdentityProvider, error) {
	return uc.d.Repo.ListProviders(ctx, false)
}

// Create 新建身份源。配置按类型校验；密钥非空即加密保存；enabled 按入参落库，不传默认停用。
func (uc *IdentityProviderUsecase) Create(ctx context.Context, in IdentityProviderInput) (*IdentityProvider, error) {
	p := &IdentityProvider{
		Code: in.Code, Name: strings.TrimSpace(in.Name), Type: in.Type, Sort: in.Sort,
		AutoCreate: in.AutoCreate, MatchEmail: in.MatchEmail, Config: normalizeIdentityConfig(in.Type, in.Config),
		Enabled: in.Enabled,
	}
	if err := uc.validate(p); err != nil {
		return nil, err
	}
	if in.Secret != "" {
		sealed, err := uc.seal(in.Secret)
		if err != nil {
			return nil, err
		}
		p.Secret = sealed
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	p.ID = id
	now := time.Now().UTC()
	p.CreateTime, p.UpdateTime = now, now
	if err := uc.d.Repo.CreateProvider(ctx, p); err != nil {
		return nil, err
	}
	return p, nil
}

// Update 更新身份源：编码与类型不可改；密钥非空即替换，留空保持原值。启用中的身份源改完仍须满足启用条件。
func (uc *IdentityProviderUsecase) Update(ctx context.Context, id string, in IdentityProviderInput) (*IdentityProvider, error) {
	p, err := uc.d.Repo.GetProvider(ctx, id)
	if err != nil {
		return nil, err
	}
	p.Name, p.Sort, p.AutoCreate, p.MatchEmail = strings.TrimSpace(in.Name), in.Sort, in.AutoCreate, in.MatchEmail
	p.Config = normalizeIdentityConfig(p.Type, in.Config)
	if err := uc.validate(p); err != nil {
		return nil, err
	}
	if in.Secret != "" {
		if p.Secret, err = uc.seal(in.Secret); err != nil {
			return nil, err
		}
	}
	if p.Enabled && !p.HasSecret() {
		return nil, identityInvalidf("secret is required for an enabled identity provider")
	}
	if err := uc.d.Repo.UpdateProvider(ctx, p); err != nil {
		return nil, err
	}
	return p, nil
}

// SetEnabled 启停身份源；启用前要求配置合法且已保存密钥。
func (uc *IdentityProviderUsecase) SetEnabled(ctx context.Context, id string, enabled bool) error {
	if enabled {
		p, err := uc.d.Repo.GetProvider(ctx, id)
		if err != nil {
			return err
		}
		if err := uc.validate(p); err != nil {
			return err
		}
		if !p.HasSecret() {
			return identityInvalidf("secret is required before enabling")
		}
	}
	return uc.d.Repo.SetProviderEnabled(ctx, id, enabled)
}

// Delete 删除身份源（连同其全部绑定）。
func (uc *IdentityProviderUsecase) Delete(ctx context.Context, id string) error {
	return uc.d.Repo.DeleteProvider(ctx, id)
}

// seal 加密密钥明文；主密钥未配置返回 ErrIdentitySecretUnavailable。
func (uc *IdentityProviderUsecase) seal(plain string) ([]byte, error) {
	if utf8.RuneCountInString(plain) > maxIdentitySecretLen {
		return nil, identityInvalidf("secret is too long")
	}
	if uc.d.Sealer == nil {
		return nil, ErrIdentitySecretUnavailable
	}
	sealed, err := uc.d.Sealer.Seal(plain)
	if err != nil {
		if stderrors.Is(err, secretbox.ErrUnavailable) {
			return nil, ErrIdentitySecretUnavailable
		}
		return nil, err
	}
	return sealed, nil
}

// normalizeIdentityConfig 去首尾空白，并只保留该类型用得到的字段（换类型的残留字段不落库）。
func normalizeIdentityConfig(typ string, c IdentityProviderConfig) IdentityProviderConfig {
	trim := strings.TrimSpace
	switch typ {
	case IdentityTypeOIDC:
		return IdentityProviderConfig{
			ClientID: trim(c.ClientID), Issuer: strings.TrimRight(trim(c.Issuer), "/"),
			Scopes: strings.Join(strings.Fields(c.Scopes), " "), UsernameClaim: trim(c.UsernameClaim),
		}
	case IdentityTypeFeishu:
		return IdentityProviderConfig{ClientID: trim(c.ClientID)}
	case IdentityTypeDingtalk:
		return IdentityProviderConfig{ClientID: trim(c.ClientID), CorpID: trim(c.CorpID)}
	case IdentityTypeWecom:
		return IdentityProviderConfig{CorpID: trim(c.CorpID), AgentID: trim(c.AgentID)}
	case IdentityTypeLDAP:
		return IdentityProviderConfig{
			LDAPURL: trim(c.LDAPURL), LDAPStartTLS: c.LDAPStartTLS, LDAPSkipVerify: c.LDAPSkipVerify,
			LDAPBindDN: trim(c.LDAPBindDN), LDAPBaseDN: trim(c.LDAPBaseDN), LDAPUserFilter: trim(c.LDAPUserFilter),
			LDAPUsernameAttr: trim(c.LDAPUsernameAttr), LDAPNameAttr: trim(c.LDAPNameAttr), LDAPEmailAttr: trim(c.LDAPEmailAttr),
		}
	default:
		return IdentityProviderConfig{}
	}
}

var (
	// identityClaimPattern OIDC 声明名。
	identityClaimPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_.:/-]{0,63}$`)
	// ldapAttrPattern LDAP 属性名（RFC 4512 的 descr，放宽到带选项的写法）。
	ldapAttrPattern = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9;-]{0,63}$`)
	// wecomAgentPattern 企业微信 AgentId：纯数字。
	wecomAgentPattern = regexp.MustCompile(`^[0-9]{1,16}$`)
	// identityIDPattern 第三方平台分配的标识（App ID / CorpID 等）：不含空白与 URL 保留字符。
	identityIDPattern = regexp.MustCompile(`^[A-Za-z0-9._@-]{1,255}$`)
)

// validate 按类型校验非密钥配置。
func (uc *IdentityProviderUsecase) validate(p *IdentityProvider) error {
	if p.Name == "" {
		return identityInvalidf("name is required")
	}
	c := &p.Config
	switch p.Type {
	case IdentityTypeOIDC:
		if err := uc.validateIssuer(c.Issuer); err != nil {
			return err
		}
		if c.ClientID == "" {
			return identityInvalidf("client_id is required")
		}
		hasOpenID := false
		for _, s := range c.OIDCScopes() {
			hasOpenID = hasOpenID || s == "openid"
		}
		if !hasOpenID {
			return identityInvalidf("scopes must include openid")
		}
		if c.UsernameClaim != "" && !identityClaimPattern.MatchString(c.UsernameClaim) {
			return identityInvalidf("username_claim is invalid")
		}
	case IdentityTypeFeishu:
		if !identityIDPattern.MatchString(c.ClientID) {
			return identityInvalidf("client_id (App ID) is required")
		}
	case IdentityTypeDingtalk:
		if !identityIDPattern.MatchString(c.ClientID) {
			return identityInvalidf("client_id is required")
		}
		// 钉钉的登录授权面向所有钉钉用户：不限定组织的话，任何人扫码都能拿到一个有效身份。
		if !identityIDPattern.MatchString(c.CorpID) {
			return identityInvalidf("corp_id is required: only members of this organisation may sign in")
		}
	case IdentityTypeWecom:
		if !identityIDPattern.MatchString(c.CorpID) {
			return identityInvalidf("corp_id is required")
		}
		if !wecomAgentPattern.MatchString(c.AgentID) {
			return identityInvalidf("agent_id must be digits")
		}
	case IdentityTypeLDAP:
		return uc.validateLDAP(c)
	default:
		return identityInvalidf("unknown identity provider type")
	}
	return nil
}

// validateIssuer OIDC 签发方：https（回环地址允许 http，便于本机联调），不带查询串与片段，过出站地址策略。
func (uc *IdentityProviderUsecase) validateIssuer(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return identityInvalidf("issuer must be a URL without credentials, query or fragment")
	}
	host := u.Hostname()
	switch u.Scheme {
	case "https":
	case "http":
		if !isLoopbackHost(host) {
			return identityInvalidf("issuer must use https")
		}
	default:
		return identityInvalidf("issuer must use https")
	}
	if uc.d.Outbound.UnsafeHost(host) {
		return identityInvalidf("issuer host is not allowed by the outbound policy")
	}
	return nil
}

// validateLDAP LDAP 配置：地址、绑定账号、查找起点、过滤条件与属性名。
func (uc *IdentityProviderUsecase) validateLDAP(c *IdentityProviderConfig) error {
	u, err := url.Parse(c.LDAPURL)
	if err != nil || u.Hostname() == "" || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return identityInvalidf("ldap_url must look like ldap://host:389 or ldaps://host:636")
	}
	switch u.Scheme {
	case "ldap":
	case "ldaps":
		if c.LDAPStartTLS {
			return identityInvalidf("ldap_start_tls only applies to ldap:// addresses")
		}
	default:
		return identityInvalidf("ldap_url must use ldap:// or ldaps://")
	}
	if uc.d.Outbound.UnsafeHost(u.Hostname()) {
		return identityInvalidf("ldap host is not allowed by the outbound policy")
	}
	if c.LDAPBindDN == "" || c.LDAPBaseDN == "" {
		return identityInvalidf("ldap_bind_dn and ldap_base_dn are required")
	}
	f := c.LDAPUserFilter
	if !strings.HasPrefix(f, "(") || !strings.HasSuffix(f, ")") || !strings.Contains(f, ldapUsernamePlaceholder) ||
		strings.Count(f, "(") != strings.Count(f, ")") {
		return identityInvalidf("ldap_user_filter must be a parenthesised filter containing %s", ldapUsernamePlaceholder)
	}
	for _, attr := range []string{c.LDAPUsernameAttr, c.LDAPNameAttr, c.LDAPEmailAttr} {
		if attr != "" && !ldapAttrPattern.MatchString(attr) {
			return identityInvalidf("ldap attribute name %q is invalid", attr)
		}
	}
	return nil
}

// isLoopbackHost 主机是否回环（localhost 或回环 IP）。
func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
