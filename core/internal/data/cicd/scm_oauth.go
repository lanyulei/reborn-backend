package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// ---------------------------------------------------------------------------
// 代码平台的 OAuth（只用于账号绑定时验证「这个登录名是谁的」）。
//
// 端点全部由代码源的类型与实例地址推出，不接受另填的地址；请求与其它代码平台调用走同一个出站客户端（出站策略拨号、
// 自签 CA、不跟随跳转）。只申请读取当前用户所需的最小权限。访问令牌只在 OAuthAccount 里用一次：不返回、不保存，
// 错误信息里只带 HTTP 状态码，不带应答正文与请求地址的查询串。
// ---------------------------------------------------------------------------

// oauthEndpoints 一种代码平台的 OAuth 端点。
type oauthEndpoints struct {
	authorize, token, user string
	// scope 读取当前用户所需的最小权限（空 = 不申请任何权限，平台缺省只给公开资料）。
	scope string
	// pkce 平台支持 PKCE（S256）；tokenInQuery 访问令牌走查询参数（Gitee）；loginField 当前用户接口里登录名的字段。
	pkce, tokenInQuery bool
	loginField         string
}

func oauthEndpointsOf(kind int32, base *url.URL) (oauthEndpoints, error) {
	b := base.String()
	switch kind {
	case cc.SCMGitLab:
		return oauthEndpoints{authorize: b + "/oauth/authorize", token: b + "/oauth/token", user: b + "/api/v4/user", scope: "read_user", pkce: true, loginField: "username"}, nil
	case cc.SCMGitHub:
		api := b + "/api/v3"
		if strings.EqualFold(base.Host, "github.com") {
			api = base.Scheme + "://api.github.com"
		}
		// 不申请 scope：GitHub 缺省即可读取授权用户的公开资料（ID 与登录名）。
		return oauthEndpoints{authorize: b + "/login/oauth/authorize", token: b + "/login/oauth/access_token", user: api + "/user", pkce: true, loginField: "login"}, nil
	case cc.SCMGitea:
		return oauthEndpoints{authorize: b + "/login/oauth/authorize", token: b + "/login/oauth/access_token", user: b + "/api/v1/user", scope: "read:user", pkce: true, loginField: "login"}, nil
	case cc.SCMGitee:
		return oauthEndpoints{authorize: b + "/oauth/authorize", token: b + "/oauth/token", user: b + "/api/v5/user", scope: "user_info", tokenInQuery: true, loginField: "login"}, nil
	}
	return oauthEndpoints{}, fmt.Errorf("%w: unsupported code platform kind %d", biz.ErrSCMInvalid, kind)
}

// OAuthAuthorizeURL implements biz.SCMFactory.
func (f *SCMFactory) OAuthAuthorizeURL(src *biz.ScmSource, app biz.OAuthApp, state, challenge string) (string, error) {
	_, base, err := f.httpClient(src)
	if err != nil {
		return "", err
	}
	ep, err := oauthEndpointsOf(src.Kind, base)
	if err != nil {
		return "", err
	}
	q := url.Values{"client_id": {app.ClientID}, "redirect_uri": {app.RedirectURI}, "response_type": {"code"}, "state": {state}}
	if ep.scope != "" {
		q.Set("scope", ep.scope)
	}
	if ep.pkce && challenge != "" {
		q.Set("code_challenge", challenge)
		q.Set("code_challenge_method", "S256")
	}
	return ep.authorize + "?" + q.Encode(), nil
}

// OAuthAccount implements biz.SCMFactory.
func (f *SCMFactory) OAuthAccount(ctx context.Context, src *biz.ScmSource, app biz.OAuthApp, code, verifier string) (*biz.SCMAccount, error) {
	hc, base, err := f.httpClient(src)
	if err != nil {
		return nil, err
	}
	ep, err := oauthEndpointsOf(src.Kind, base)
	if err != nil {
		return nil, err
	}
	form := url.Values{
		"grant_type": {"authorization_code"}, "code": {code}, "redirect_uri": {app.RedirectURI},
		"client_id": {app.ClientID}, "client_secret": {app.Secret},
	}
	if ep.pkce && verifier != "" {
		form.Set("code_verifier", verifier)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, ep.token, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	var tok struct {
		AccessToken string `json:"access_token"`
	}
	if err := oauthDo(hc, req, "token", &tok); err != nil {
		return nil, err
	}
	if tok.AccessToken == "" {
		return nil, fmt.Errorf("%w: oauth token endpoint returned no access token", biz.ErrSCMUnreachable)
	}
	userURL := ep.user
	if ep.tokenInQuery {
		userURL += "?" + url.Values{"access_token": {tok.AccessToken}}.Encode()
	}
	if req, err = http.NewRequestWithContext(ctx, http.MethodGet, userURL, nil); err != nil {
		return nil, errors.New("build oauth user request")
	}
	if !ep.tokenInQuery {
		req.Header.Set("Authorization", "Bearer "+tok.AccessToken)
	}
	var me map[string]json.RawMessage
	if err := oauthDo(hc, req, "user", &me); err != nil {
		return nil, err
	}
	var (
		id    int64
		login string
	)
	if json.Unmarshal(me["id"], &id) != nil || id <= 0 || json.Unmarshal(me[ep.loginField], &login) != nil || login == "" {
		return nil, fmt.Errorf("%w: oauth user endpoint returned no usable account", biz.ErrSCMUnreachable)
	}
	// 与评论接口取到的评论人 ID 同一口径（十进制的数字 ID）。
	return &biz.SCMAccount{ID: strconv.FormatInt(id, 10), Login: login}, nil
}

// oauthDo 发一次 OAuth 请求并解析 JSON。错误里只有阶段与 HTTP 状态码：应答正文可能回显授权码 / 令牌，地址的查询串可能带令牌。
func oauthDo(hc *http.Client, req *http.Request, stage string, out any) error {
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "reborn-cicd")
	resp, err := hc.Do(req)
	if err != nil {
		return fmt.Errorf("%w: oauth %s request: %v", biz.ErrSCMUnreachable, stage, stripURLQuery(err))
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return fmt.Errorf("%w: oauth %s response could not be read", biz.ErrSCMUnreachable, stage)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("%w: oauth %s endpoint returned %d", biz.ErrSCMUnreachable, stage, resp.StatusCode)
	}
	if json.Unmarshal(raw, out) != nil {
		return fmt.Errorf("%w: oauth %s response is not valid JSON", biz.ErrSCMUnreachable, stage)
	}
	return nil
}
