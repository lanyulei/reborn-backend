package biz

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"net/url"
	"strings"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/netguard"
)

// IntegrationUsecase 集成：代码源与镜像仓库（全局配置，接口权限由菜单授权控制）。
// 地址按出站策略校验字面量（kit/netguard）；令牌 / 口令只写不读——代码源令牌例外，core 出站时解密。
type IntegrationUsecase struct {
	scm        ScmSourceRepo
	registries RegistryRepo
	sealer     SecretSealer
	opener     SecretOpener
	factory    SCMFactory
	dir        Directory
	outbound   netguard.Policy
	site       string
}

// IntegrationDeps IntegrationUsecase 的依赖（wire.Struct 填充）。Outbound 为代码源 / 镜像仓库地址的出站策略
// （配置 outbound）；Site 为站点地址（拼 webhook 投递地址）。
type IntegrationDeps struct {
	Scm        ScmSourceRepo
	Registries RegistryRepo
	Sealer     SecretSealer
	Opener     SecretOpener
	Factory    SCMFactory
	Dir        Directory
	Outbound   netguard.Policy
	Site       SiteURL
}

// NewIntegrationUsecase new an IntegrationUsecase.
func NewIntegrationUsecase(d IntegrationDeps) *IntegrationUsecase {
	return &IntegrationUsecase{scm: d.Scm, registries: d.Registries, sealer: d.Sealer, opener: d.Opener, factory: d.Factory, dir: d.Dir, outbound: d.Outbound, site: strings.TrimRight(string(d.Site), "/")}
}

// identityCallbackPath 授权绑定的回调页：个人设置页（固定的站内路径，不接受调用方传入的地址）。
const identityCallbackPath = "/account/settings"

// IdentityCallbackURL 在代码平台登记 OAuth 应用时填的回调地址；站点地址未配置返回空串。
func (uc *IntegrationUsecase) IdentityCallbackURL() string {
	if uc.site == "" {
		return ""
	}
	return uc.site + identityCallbackPath
}

// oauthApp 取代码源上登记的 OAuth 应用（解密应用密钥）。未配置、站点地址未配置或主密钥不可用都返回错误。
func (uc *IntegrationUsecase) oauthApp(ctx context.Context, sourceID string) (*ScmSource, OAuthApp, error) {
	src, err := uc.scm.Get(ctx, sourceID)
	if err != nil {
		return nil, OAuthApp{}, err
	}
	redirect := uc.IdentityCallbackURL()
	if !src.OAuthEnabled() || redirect == "" {
		return nil, OAuthApp{}, detail(ErrSCMInvalid, "authorization binding is not configured for this code source")
	}
	sealed, err := uc.scm.OAuthSecret(ctx, sourceID)
	if err != nil {
		return nil, OAuthApp{}, err
	}
	secret, err := uc.opener.Open(sealed)
	if err != nil {
		return nil, OAuthApp{}, detail(ErrSecretUnavailable, "the oauth client secret could not be decrypted: master key missing or changed")
	}
	return src, OAuthApp{ClientID: src.OAuthClientID, Secret: secret, RedirectURI: redirect}, nil
}

// OAuthAuthorizeURL 某代码源的授权地址。
func (uc *IntegrationUsecase) OAuthAuthorizeURL(ctx context.Context, sourceID, state, challenge string) (string, error) {
	src, app, err := uc.oauthApp(ctx, sourceID)
	if err != nil {
		return "", err
	}
	app.Secret = "" // 授权地址经浏览器，用不到也不应接触应用密钥
	return uc.factory.OAuthAuthorizeURL(src, app, state, challenge)
}

// OAuthAccount 用授权码向代码平台换取当前用户（访问令牌用完即弃）。
func (uc *IntegrationUsecase) OAuthAccount(ctx context.Context, sourceID, code, verifier string) (*SCMAccount, error) {
	src, app, err := uc.oauthApp(ctx, sourceID)
	if err != nil {
		return nil, err
	}
	return uc.factory.OAuthAccount(ctx, src, app, code, verifier)
}

// WebhookURL 代码平台应投递到的地址。
func (uc *IntegrationUsecase) WebhookURL(sourceID string) string {
	return uc.site + "/api/v1/open/cicd/webhook/" + sourceID
}

func (uc *IntegrationUsecase) fillUsers(ctx context.Context, ids []string) map[string]string {
	if len(ids) == 0 {
		return map[string]string{}
	}
	names, err := uc.dir.UserNames(ctx, ids)
	if err != nil {
		return map[string]string{}
	}
	return names
}

// ---------------------------------------------------------------------------
// 代码源
// ---------------------------------------------------------------------------

// ListSCM 全部代码源。
func (uc *IntegrationUsecase) ListSCM(ctx context.Context, keyword string) ([]*ScmSource, error) {
	items, err := uc.scm.List(ctx, strings.TrimSpace(keyword))
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(items))
	for _, s := range items {
		ids = append(ids, s.UpdateUser)
	}
	names := uc.fillUsers(ctx, ids)
	for _, s := range items {
		s.UpdateUserName = names[s.UpdateUser]
	}
	return items, nil
}

// GetSCM 单个代码源。
func (uc *IntegrationUsecase) GetSCM(ctx context.Context, id string) (*ScmSource, error) {
	return uc.scm.Get(ctx, id)
}

// validateBaseURL 校验实例地址：http(s)、无凭据 / 查询 / 片段，主机按出站策略判定。
func (uc *IntegrationUsecase) validateBaseURL(raw string, base interface{ Error() string }) (string, error) {
	raw = strings.TrimRight(strings.TrimSpace(raw), "/")
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", detail(ErrSCMInvalid, "base_url must be an http(s) URL without credentials, query or fragment")
	}
	if uc.outbound.UnsafeHost(u.Hostname()) {
		return "", detail(ErrSCMInvalid, "host %q is not allowed by the outbound policy (private / loopback addresses need outbound.allow_private)", u.Hostname())
	}
	_ = base
	return raw, nil
}

// sameOrigin 报告两个实例地址是否指向同一个目标（协议 + 主机 + 端口；主机不区分大小写，缺省端口按协议补齐）。
// 解析不了按不同处理。
func sameOrigin(a, b string) bool {
	ua, errA := url.Parse(a)
	ub, errB := url.Parse(b)
	if errA != nil || errB != nil || ua.Host == "" || ub.Host == "" {
		return false
	}
	port := func(u *url.URL) string {
		if p := u.Port(); p != "" {
			return p
		}
		if strings.EqualFold(u.Scheme, "http") {
			return "80"
		}
		return "443"
	}
	return strings.EqualFold(ua.Scheme, ub.Scheme) && strings.EqualFold(ua.Hostname(), ub.Hostname()) && port(ua) == port(ub)
}

func (uc *IntegrationUsecase) normalizeSCM(in *ScmSourceInput, create bool) error {
	in.Name = strings.TrimSpace(in.Name)
	in.Description = strings.TrimSpace(in.Description)
	in.CACert = strings.TrimSpace(strings.ReplaceAll(in.CACert, "\r\n", "\n"))
	switch {
	case in.Name == "":
		return detail(ErrSCMInvalid, "name must not be blank")
	case !cc.ValidSCMKind(in.Kind):
		return detail(ErrSCMInvalid, "unknown scm kind")
	case create && (in.Token == nil || *in.Token == ""):
		return detail(ErrSCMInvalid, "access token is required")
	case in.Token != nil && strings.ContainsAny(*in.Token, " \t\r\n"):
		return detail(ErrSCMInvalid, "access token must not contain whitespace")
	}
	in.OAuthClientID = strings.TrimSpace(in.OAuthClientID)
	switch {
	case len(in.OAuthClientID) > 255 || strings.ContainsAny(in.OAuthClientID, " \t\r\n"):
		return detail(ErrSCMInvalid, "oauth client id must be at most 255 characters without whitespace")
	case in.OAuthClientSecret != nil && strings.ContainsAny(*in.OAuthClientSecret, " \t\r\n"):
		return detail(ErrSCMInvalid, "oauth client secret must not contain whitespace")
	case in.OAuthClientID == "" && in.OAuthClientSecret != nil && *in.OAuthClientSecret != "":
		return detail(ErrSCMInvalid, "oauth client id is required with the oauth client secret")
	case create && in.OAuthClientID != "" && (in.OAuthClientSecret == nil || *in.OAuthClientSecret == ""):
		return detail(ErrSCMInvalid, "oauth client secret is required with the oauth client id")
	}
	if in.Kind == cc.SCMGitHub && strings.TrimSpace(in.BaseURL) == "" {
		in.BaseURL = "https://github.com"
	}
	base, err := uc.validateBaseURL(in.BaseURL, ErrSCMInvalid)
	if err != nil {
		return err
	}
	in.BaseURL = base
	return nil
}

// newWebhookSecret 随机 webhook 密钥。
func newWebhookSecret() (string, error) {
	buf := make([]byte, 24)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(buf), nil
}

// CreateSCM 新建代码源；未给 webhook 密钥时随机生成。
func (uc *IntegrationUsecase) CreateSCM(ctx context.Context, userID string, in ScmSourceInput) (*ScmSource, error) {
	if err := uc.normalizeSCM(&in, true); err != nil {
		return nil, err
	}
	token, err := uc.sealer.Seal(*in.Token)
	if err != nil {
		return nil, err
	}
	secret := ""
	if in.WebhookSecret != nil && *in.WebhookSecret != "" {
		secret = *in.WebhookSecret
	} else if secret, err = newWebhookSecret(); err != nil {
		return nil, err
	}
	sealedSecret, err := uc.sealer.Seal(secret)
	if err != nil {
		return nil, err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	var oauthSecret []byte
	if in.OAuthClientID != "" {
		if oauthSecret, err = uc.sealer.Seal(*in.OAuthClientSecret); err != nil {
			return nil, err
		}
	}
	s := &ScmSource{
		ID: id, Name: in.Name, Kind: in.Kind, BaseURL: in.BaseURL, CACert: in.CACert, Enabled: in.Enabled, Description: in.Description,
		OAuthClientID: in.OAuthClientID,
	}
	if err := uc.scm.Create(ctx, s, token, sealedSecret, oauthSecret, userID); err != nil {
		return nil, err
	}
	return uc.scm.Get(ctx, id)
}

// UpdateSCM 编辑代码源（类型不可改）。
func (uc *IntegrationUsecase) UpdateSCM(ctx context.Context, userID, id string, in ScmSourceInput, version int32) (*ScmSource, error) {
	cur, err := uc.scm.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	in.Kind = cur.Kind
	if err := uc.normalizeSCM(&in, false); err != nil {
		return nil, err
	}
	var token, secret SecretChange
	if in.Token != nil && *in.Token != "" {
		sealed, err := uc.sealer.Seal(*in.Token)
		if err != nil {
			return nil, err
		}
		token = SecretChange{Set: true, Sealed: sealed}
	} else if cur.HasToken && !sameOrigin(cur.BaseURL, in.BaseURL) {
		// 已保存的令牌只属于已保存的实例：改了协议 / 主机 / 端口而不重填令牌，等于把令牌发给新地址。同主机改路径不受影响。
		return nil, detail(ErrSCMInvalid, "access token: re-enter the access token when the scheme, host or port of base_url changes")
	}
	if in.WebhookSecret != nil && *in.WebhookSecret != "" {
		sealed, err := uc.sealer.Seal(*in.WebhookSecret)
		if err != nil {
			return nil, err
		}
		secret = SecretChange{Set: true, Sealed: sealed}
	}
	var oauthSecret SecretChange
	switch {
	case in.OAuthClientID == "":
		oauthSecret = SecretChange{Set: true} // 不配置：清除已保存的应用密钥
	case in.OAuthClientSecret != nil && *in.OAuthClientSecret != "":
		sealed, err := uc.sealer.Seal(*in.OAuthClientSecret)
		if err != nil {
			return nil, err
		}
		oauthSecret = SecretChange{Set: true, Sealed: sealed}
	case !cur.HasOAuthSecret || cur.OAuthClientID != in.OAuthClientID || !sameOrigin(cur.BaseURL, in.BaseURL):
		// 已保存的应用密钥只属于已保存的那个应用和实例：换了应用 ID 或实例地址而不重填，等于把密钥发给别处。
		return nil, detail(ErrSCMInvalid, "oauth client secret: enter the client secret when the client id or the scheme, host or port of base_url changes")
	}
	s := &ScmSource{
		ID: id, Name: in.Name, Kind: cur.Kind, BaseURL: in.BaseURL, CACert: in.CACert, Enabled: in.Enabled, Description: in.Description,
		OAuthClientID: in.OAuthClientID,
	}
	if err := uc.scm.Update(ctx, s, token, secret, oauthSecret, version, userID); err != nil {
		return nil, err
	}
	return uc.scm.Get(ctx, id)
}

// DeleteSCM 删除代码源。
func (uc *IntegrationUsecase) DeleteSCM(ctx context.Context, userID, id string) error {
	return uc.scm.Delete(ctx, id, userID)
}

// Client 按代码源构造已认证的客户端（令牌在这里解密，只进出站请求）。
func (uc *IntegrationUsecase) Client(ctx context.Context, sourceID string) (*ScmSource, SCMClient, error) {
	src, err := uc.scm.Get(ctx, sourceID)
	if err != nil {
		return nil, nil, err
	}
	token, _, err := uc.scm.Secrets(ctx, sourceID)
	if err != nil {
		return nil, nil, err
	}
	plain := ""
	if len(token) > 0 {
		if plain, err = uc.opener.Open(token); err != nil {
			return nil, nil, detail(ErrSCMUnreachable, "the scm token could not be decrypted: master key missing or changed")
		}
	}
	client, err := uc.factory.Client(src, plain)
	if err != nil {
		return nil, nil, err
	}
	return src, client, nil
}

// WebhookSecret 代码源的 webhook 密钥明文（校验投递签名、创建 webhook 时用）。
func (uc *IntegrationUsecase) WebhookSecret(ctx context.Context, sourceID string) (string, error) {
	_, secret, err := uc.scm.Secrets(ctx, sourceID)
	if err != nil {
		return "", err
	}
	if len(secret) == 0 {
		return "", nil
	}
	return uc.opener.Open(secret)
}

// TestSCM 测试连接。
func (uc *IntegrationUsecase) TestSCM(ctx context.Context, id string) (ok bool, login, msg string, err error) {
	_, client, err := uc.Client(ctx, id)
	if err != nil {
		if Rejected(err) || errorsIs(err, ErrSCMUnreachable) {
			return false, "", Message(err), nil
		}
		return false, "", "", err
	}
	login, err = client.Test(ctx)
	if err != nil {
		if errors.Is(err, ErrSCMUnreachable) || Rejected(err) {
			return false, "", Message(err), nil
		}
		return false, "", "", err
	}
	return true, login, "", nil
}

// SearchRepos 搜索仓库。
func (uc *IntegrationUsecase) SearchRepos(ctx context.Context, id, keyword string) ([]Repo, error) {
	_, client, err := uc.Client(ctx, id)
	if err != nil {
		return nil, err
	}
	return client.SearchRepos(ctx, strings.TrimSpace(keyword))
}

// ListBranches 仓库分支。
func (uc *IntegrationUsecase) ListBranches(ctx context.Context, id, repo, keyword string) ([]string, string, error) {
	if !cc.ValidRepoPath(repo) {
		return nil, "", detail(ErrSCMInvalid, "invalid repo path")
	}
	_, client, err := uc.Client(ctx, id)
	if err != nil {
		return nil, "", err
	}
	branches, err := client.ListBranches(ctx, repo, strings.TrimSpace(keyword))
	if err != nil {
		return nil, "", err
	}
	def := ""
	if info, err := client.RepoInfo(ctx, repo); err == nil {
		def = info.DefaultBranch
	}
	return branches, def, nil
}

// ---------------------------------------------------------------------------
// 镜像仓库
// ---------------------------------------------------------------------------

// ListRegistries 全部镜像仓库。
func (uc *IntegrationUsecase) ListRegistries(ctx context.Context, keyword string) ([]*Registry, error) {
	items, err := uc.registries.List(ctx, strings.TrimSpace(keyword))
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(items))
	for _, r := range items {
		ids = append(ids, r.UpdateUser)
	}
	names := uc.fillUsers(ctx, ids)
	for _, r := range items {
		r.UpdateUserName = names[r.UpdateUser]
	}
	return items, nil
}

// GetRegistry 单个镜像仓库。
func (uc *IntegrationUsecase) GetRegistry(ctx context.Context, id string) (*Registry, error) {
	return uc.registries.Get(ctx, id)
}

func (uc *IntegrationUsecase) normalizeRegistry(in *RegistryInput) error {
	in.Name = strings.TrimSpace(in.Name)
	in.Server = strings.TrimSpace(strings.TrimSuffix(in.Server, "/"))
	in.Prefix = strings.Trim(strings.TrimSpace(in.Prefix), "/")
	in.Username = strings.TrimSpace(in.Username)
	in.Description = strings.TrimSpace(in.Description)
	switch {
	case in.Name == "":
		return detail(ErrRegistryInvalid, "name must not be blank")
	case !cc.ValidRegistryKind(in.Kind):
		return detail(ErrRegistryInvalid, "unknown registry kind")
	case in.Server == "" || strings.ContainsAny(in.Server, " \t\r\n/@") || !cc.ValidImage(in.Server+"/x"):
		return detail(ErrRegistryInvalid, "server must be host[:port] (e.g. harbor.example.com)")
	case in.Prefix != "" && !cc.ValidImage(in.Server+"/"+in.Prefix+"/x"):
		return detail(ErrRegistryInvalid, "prefix must be a valid image path segment")
	case in.Secret != nil && len(*in.Secret) > 4096:
		return detail(ErrRegistryInvalid, "secret is too long")
	}
	host := in.Server
	if i := strings.LastIndex(host, ":"); i > 0 {
		host = host[:i]
	}
	if uc.outbound.UnsafeHost(host) {
		return detail(ErrRegistryInvalid, "host %q is not allowed by the outbound policy", host)
	}
	if in.Prefix != "" {
		in.Prefix += "/"
	}
	return nil
}

// CreateRegistry 新建镜像仓库。
func (uc *IntegrationUsecase) CreateRegistry(ctx context.Context, userID string, in RegistryInput) (*Registry, error) {
	if err := uc.normalizeRegistry(&in); err != nil {
		return nil, err
	}
	var sealed []byte
	if in.Secret != nil && *in.Secret != "" {
		var err error
		if sealed, err = uc.sealer.Seal(*in.Secret); err != nil {
			return nil, err
		}
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	r := &Registry{ID: id, Name: in.Name, Kind: in.Kind, Server: in.Server, Prefix: in.Prefix, Username: in.Username, Insecure: in.Insecure, Enabled: in.Enabled, Description: in.Description}
	if err := uc.registries.Create(ctx, r, sealed, userID); err != nil {
		return nil, err
	}
	return uc.registries.Get(ctx, id)
}

// UpdateRegistry 编辑镜像仓库。
func (uc *IntegrationUsecase) UpdateRegistry(ctx context.Context, userID, id string, in RegistryInput, version int32) (*Registry, error) {
	cur, err := uc.registries.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := uc.normalizeRegistry(&in); err != nil {
		return nil, err
	}
	var change SecretChange
	if in.Secret != nil && *in.Secret != "" {
		sealed, err := uc.sealer.Seal(*in.Secret)
		if err != nil {
			return nil, err
		}
		change = SecretChange{Set: true, Sealed: sealed}
	} else if cur.HasSecret && (!strings.EqualFold(cur.Server, in.Server) || (in.Insecure && !cur.Insecure)) {
		// 已保存的口令只属于已保存的仓库地址：改了主机 / 端口、或从 HTTPS 改成明文（insecure）而不重填口令，
		// 等于把口令发给新地址 / 改走明文。改前缀、账号、名称不受影响。
		return nil, detail(ErrRegistryInvalid, "secret: re-enter the password or token when the server changes or insecure is turned on")
	}
	r := &Registry{ID: id, Name: in.Name, Kind: in.Kind, Server: in.Server, Prefix: in.Prefix, Username: in.Username, Insecure: in.Insecure, Enabled: in.Enabled, Description: in.Description}
	if err := uc.registries.Update(ctx, r, change, version, userID); err != nil {
		return nil, err
	}
	return uc.registries.Get(ctx, id)
}

// DeleteRegistry 删除镜像仓库。
func (uc *IntegrationUsecase) DeleteRegistry(ctx context.Context, userID, id string) error {
	return uc.registries.Delete(ctx, id, userID)
}
