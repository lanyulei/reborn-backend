package data

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"

	"golang.org/x/oauth2"
)

// 飞书、钉钉、企业微信的网页授权登录。三家的授权页都同时支持扫码与「本机客户端已登录时一键授权」，
// 所以登录页只需要整页跳转过去；在各自客户端内打开时则直接免登（企业微信要换一个授权入口）。

// ---------------------------------------------------------------------------
// 飞书
// ---------------------------------------------------------------------------

// feishuAuthURL 飞书授权页（带 PKCE；不申请额外权限，只取基本身份）。
func (g *identityGateway) feishuAuthURL(p *biz.IdentityProvider, in biz.AuthURLInput) string {
	return withQuery(g.endpoints.FeishuAccounts+"/open-apis/authen/v1/authorize", url.Values{
		"client_id":             {p.Config.ClientID},
		"redirect_uri":          {in.RedirectURI},
		"response_type":         {"code"},
		"state":                 {in.State},
		"code_challenge":        {oauth2.S256ChallengeFromVerifier(in.CodeVerifier)},
		"code_challenge_method": {"S256"},
	})
}

// feishuExchange 授权码 → user_access_token → 用户信息。外部唯一标识取 union_id（同一开发主体下稳定），
// 没有时退到 open_id。飞书的自建应用只有本企业、且在应用可用范围内的成员才能授权。
func (g *identityGateway) feishuExchange(ctx context.Context, p *biz.IdentityProvider, secret string, in biz.ExchangeInput) (*biz.ExternalProfile, error) {
	var token struct {
		Code             int    `json:"code"`
		AccessToken      string `json:"access_token"`
		Error            string `json:"error"`
		ErrorDescription string `json:"error_description"`
	}
	if err := g.doJSON(ctx, "feishu token", http.MethodPost, g.endpoints.FeishuAccounts+"/oauth/v3/token", nil, map[string]string{
		"grant_type": "authorization_code", "client_id": p.Config.ClientID, "client_secret": secret,
		"code": in.Code, "redirect_uri": in.RedirectURI, "code_verifier": in.CodeVerifier,
	}, &token); err != nil {
		return nil, err
	}
	if token.AccessToken == "" {
		return nil, fmt.Errorf("feishu token: code %d %s %s", token.Code, token.Error, token.ErrorDescription)
	}
	var info struct {
		Code int    `json:"code"`
		Msg  string `json:"msg"`
		Data struct {
			Name            string `json:"name"`
			EnName          string `json:"en_name"`
			OpenID          string `json:"open_id"`
			UnionID         string `json:"union_id"`
			UserID          string `json:"user_id"`
			Email           string `json:"email"`
			EnterpriseEmail string `json:"enterprise_email"`
		} `json:"data"`
	}
	if err := g.doJSON(ctx, "feishu user info", http.MethodGet, g.endpoints.FeishuOpen+"/open-apis/authen/v1/user_info",
		map[string]string{"Authorization": "Bearer " + token.AccessToken}, nil, &info); err != nil {
		return nil, err
	}
	if info.Code != 0 {
		return nil, fmt.Errorf("feishu user info: code %d %s", info.Code, info.Msg)
	}
	email := firstNonEmpty(info.Data.EnterpriseEmail, info.Data.Email)
	return &biz.ExternalProfile{
		Subject: firstNonEmpty(info.Data.UnionID, info.Data.OpenID), Username: info.Data.UserID,
		Name: firstNonEmpty(info.Data.Name, info.Data.EnName), Email: email, EmailVerified: email != "",
	}, nil
}

// ---------------------------------------------------------------------------
// 钉钉
// ---------------------------------------------------------------------------

// dingtalkAuthURL 钉钉统一授权页。scope 带 corpid：用户要选定一个组织，换令牌时拿到它的 CorpId 用来核对。
func (g *identityGateway) dingtalkAuthURL(p *biz.IdentityProvider, in biz.AuthURLInput) string {
	return withQuery(g.endpoints.DingtalkLogin+"/oauth2/auth", url.Values{
		"client_id":     {p.Config.ClientID},
		"redirect_uri":  {in.RedirectURI},
		"response_type": {"code"},
		"scope":         {"openid corpid"},
		"state":         {in.State},
		"prompt":        {"consent"},
	})
}

// dingtalkExchange 授权码 → 用户令牌 → 个人信息。钉钉的登录授权面向所有钉钉用户，必须核对用户选定的组织
// 就是配置的 CorpId，否则任何钉钉账号都能拿到一个「有效」身份。外部唯一标识取 unionId。
func (g *identityGateway) dingtalkExchange(ctx context.Context, p *biz.IdentityProvider, secret string, in biz.ExchangeInput) (*biz.ExternalProfile, error) {
	var token struct {
		AccessToken string `json:"accessToken"`
		CorpID      string `json:"corpId"`
		Code        string `json:"code"`
		Message     string `json:"message"`
	}
	if err := g.doJSON(ctx, "dingtalk token", http.MethodPost, g.endpoints.DingtalkAPI+"/v1.0/oauth2/userAccessToken", nil, map[string]string{
		"clientId": p.Config.ClientID, "clientSecret": secret, "code": in.Code, "grantType": "authorization_code",
	}, &token); err != nil {
		return nil, err
	}
	if token.AccessToken == "" {
		return nil, fmt.Errorf("dingtalk token: %s %s", token.Code, token.Message)
	}
	if token.CorpID == "" || token.CorpID != p.Config.CorpID {
		return nil, errors.New("dingtalk user did not sign in with the configured organisation")
	}
	var me struct {
		Nick    string `json:"nick"`
		UnionID string `json:"unionId"`
		Email   string `json:"email"`
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	if err := g.doJSON(ctx, "dingtalk user info", http.MethodGet, g.endpoints.DingtalkAPI+"/v1.0/contact/users/me",
		map[string]string{"x-acs-dingtalk-access-token": token.AccessToken}, nil, &me); err != nil {
		return nil, err
	}
	if me.UnionID == "" {
		return nil, fmt.Errorf("dingtalk user info: %s %s", me.Code, me.Message)
	}
	email := strings.TrimSpace(me.Email)
	return &biz.ExternalProfile{Subject: me.UnionID, Name: strings.TrimSpace(me.Nick), Email: email, EmailVerified: email != ""}, nil
}

// ---------------------------------------------------------------------------
// 企业微信
// ---------------------------------------------------------------------------

// wecomToken 缓存的企业微信应用凭证（access_token）。
type wecomToken struct {
	token  string
	expire time.Time
}

// wecomInApp 请求是否来自企业微信客户端的内置浏览器。
func wecomInApp(userAgent string) bool {
	return strings.Contains(strings.ToLower(userAgent), "wxwork")
}

// wecomAuthURL 企业微信授权入口：客户端内走网页授权（静默免登），其余走网页登录页（扫码，或桌面端已登录时一键授权）。
func (g *identityGateway) wecomAuthURL(p *biz.IdentityProvider, in biz.AuthURLInput) string {
	if wecomInApp(in.UserAgent) {
		return withQuery(g.endpoints.WecomOAuth+"/connect/oauth2/authorize", url.Values{
			"appid":         {p.Config.CorpID},
			"redirect_uri":  {in.RedirectURI},
			"response_type": {"code"},
			"scope":         {"snsapi_base"},
			"state":         {in.State},
			"agentid":       {p.Config.AgentID},
		}) + "#wechat_redirect"
	}
	return withQuery(g.endpoints.WecomLogin+"/wwlogin/sso/login", url.Values{
		"login_type":   {"CorpApp"},
		"appid":        {p.Config.CorpID},
		"agentid":      {p.Config.AgentID},
		"redirect_uri": {in.RedirectURI},
		"state":        {in.State},
	})
}

// wecomTokenKey 凭证缓存键：企业 + 应用 + 密钥指纹（换了 Secret 即换键，不会拿旧凭证）。
func wecomTokenKey(p *biz.IdentityProvider, secret string) string {
	sum := sha256.Sum256([]byte(secret))
	return p.Config.CorpID + "/" + p.Config.AgentID + "/" + hex.EncodeToString(sum[:8])
}

// wecomAccessToken 取应用凭证（有效期内复用；fresh 为真时强制重取）。
func (g *identityGateway) wecomAccessToken(ctx context.Context, p *biz.IdentityProvider, secret string, fresh bool) (string, error) {
	key := wecomTokenKey(p, secret)
	if !fresh {
		g.mu.Lock()
		cached, ok := g.wecomTokens[key]
		g.mu.Unlock()
		if ok && time.Now().Before(cached.expire) {
			return cached.token, nil
		}
	}
	var out struct {
		ErrCode     int    `json:"errcode"`
		ErrMsg      string `json:"errmsg"`
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
	}
	if err := g.doJSON(ctx, "wecom access token", http.MethodGet, withQuery(g.endpoints.WecomAPI+"/cgi-bin/gettoken", url.Values{
		"corpid": {p.Config.CorpID}, "corpsecret": {secret},
	}), nil, nil, &out); err != nil {
		return "", err
	}
	if out.ErrCode != 0 || out.AccessToken == "" {
		return "", fmt.Errorf("wecom access token: errcode %d %s", out.ErrCode, out.ErrMsg)
	}
	ttl := time.Duration(out.ExpiresIn)*time.Second - time.Minute
	if ttl > 0 {
		g.mu.Lock()
		g.wecomTokens[key] = wecomToken{token: out.AccessToken, expire: time.Now().Add(ttl)}
		g.mu.Unlock()
	}
	return out.AccessToken, nil
}

// wecomTokenExpired 凭证无效 / 过期的错误码（缓存的凭证被平台提前作废时出现）。
func wecomTokenExpired(code int) bool { return code == 40014 || code == 42001 }

// wecomExchange 授权码 → 成员 userid（→ 显示名，尽力而为）。只有本企业成员才有 userid：返回 openid 的是
// 非成员，拒绝。外部唯一标识取 userid（企业内唯一）。
func (g *identityGateway) wecomExchange(ctx context.Context, p *biz.IdentityProvider, secret string, in biz.ExchangeInput) (*biz.ExternalProfile, error) {
	var who struct {
		ErrCode int    `json:"errcode"`
		ErrMsg  string `json:"errmsg"`
		UserID  string `json:"userid"`
	}
	// 授权码只能用一次：只在「凭证失效」这一种确定没有消耗授权码的错误上换凭证重试。
	for attempt := range 2 {
		token, err := g.wecomAccessToken(ctx, p, secret, attempt > 0)
		if err != nil {
			return nil, err
		}
		if err := g.doJSON(ctx, "wecom user identity", http.MethodGet, withQuery(g.endpoints.WecomAPI+"/cgi-bin/auth/getuserinfo", url.Values{
			"access_token": {token}, "code": {in.Code},
		}), nil, nil, &who); err != nil {
			return nil, err
		}
		if !wecomTokenExpired(who.ErrCode) {
			break
		}
	}
	if who.ErrCode != 0 {
		return nil, fmt.Errorf("wecom user identity: errcode %d %s", who.ErrCode, who.ErrMsg)
	}
	if who.UserID == "" {
		return nil, errors.New("wecom user is not a member of the configured organisation")
	}
	profile := &biz.ExternalProfile{Subject: who.UserID, Username: who.UserID}
	// 显示名要再读一次成员信息；应用没有通讯录读取权限或服务器不在企业可信 IP 内时读不到，不影响登录。
	if token, err := g.wecomAccessToken(ctx, p, secret, false); err == nil {
		var member struct {
			ErrCode int    `json:"errcode"`
			Name    string `json:"name"`
		}
		if g.doJSON(ctx, "wecom member", http.MethodGet, withQuery(g.endpoints.WecomAPI+"/cgi-bin/user/get", url.Values{
			"access_token": {token}, "userid": {who.UserID},
		}), nil, nil, &member) == nil && member.ErrCode == 0 {
			profile.Name = strings.TrimSpace(member.Name)
		}
	}
	return profile, nil
}
