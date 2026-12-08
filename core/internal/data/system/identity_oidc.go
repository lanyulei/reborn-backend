package data

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"

	"github.com/coreos/go-oidc/v3/oidc"
	"golang.org/x/oauth2"
)

// oidcProviderTTL 发现文档的缓存时长：到期后重新读取（签发方换了端点 / 轮换了公钥地址能在这个时间内生效）。
// 签名公钥集由 go-oidc 自行按需刷新。
const oidcProviderTTL = 10 * time.Minute

// oidcEntry 一个签发方的发现结果。
type oidcEntry struct {
	provider *oidc.Provider
	expire   time.Time
}

// oidcProvider 取（或读取并缓存）签发方的发现文档。发现与后续的公钥刷新都用不随请求取消的上下文：
// go-oidc 的公钥集会记住构造时的上下文，用请求上下文的话请求一结束缓存里的公钥集就再也刷新不了。
func (g *identityGateway) oidcProvider(ctx context.Context, issuer string) (*oidc.Provider, error) {
	g.mu.Lock()
	entry, ok := g.oidcProviders[issuer]
	g.mu.Unlock()
	if ok && time.Now().Before(entry.expire) {
		return entry.provider, nil
	}
	provider, err := oidc.NewProvider(oidc.ClientContext(context.WithoutCancel(ctx), g.client), issuer)
	if err != nil {
		if ok {
			// 刷新失败时继续用旧的发现结果：签发方短暂不可达不该让已经在用的登录方式立刻失效。
			return entry.provider, nil
		}
		return nil, fmt.Errorf("oidc discovery: %w", stripURL(err))
	}
	g.mu.Lock()
	g.oidcProviders[issuer] = &oidcEntry{provider: provider, expire: time.Now().Add(oidcProviderTTL)}
	g.mu.Unlock()
	return provider, nil
}

func oidcConfig(provider *oidc.Provider, p *biz.IdentityProvider, secret, redirectURI string) *oauth2.Config {
	return &oauth2.Config{
		ClientID: p.Config.ClientID, ClientSecret: secret, Endpoint: provider.Endpoint(),
		RedirectURL: redirectURI, Scopes: p.Config.OIDCScopes(),
	}
}

// oidcAuthURL 授权码流程的授权地址：带 state、nonce 与 PKCE（S256）挑战。
func (g *identityGateway) oidcAuthURL(ctx context.Context, p *biz.IdentityProvider, secret string, in biz.AuthURLInput) (string, error) {
	provider, err := g.oidcProvider(ctx, p.Config.Issuer)
	if err != nil {
		return "", err
	}
	return oidcConfig(provider, p, secret, in.RedirectURI).AuthCodeURL(in.State, oidc.Nonce(in.Nonce), oauth2.S256ChallengeOption(in.CodeVerifier)), nil
}

// oidcClaims 用到的标准声明。email_verified 有的签发方给字符串，按 any 接。
type oidcClaims struct {
	Name          string `json:"name"`
	Email         string `json:"email"`
	EmailVerified any    `json:"email_verified"`
}

// oidcExchange 用授权码换令牌，校验 ID Token（签名、签发方、受众、有效期由 go-oidc 校验；nonce 在这里比对），
// 取出外部身份。显示名 / 邮箱不在 ID Token 里时再读一次 UserInfo（尽力而为，且要求 sub 一致）。
func (g *identityGateway) oidcExchange(ctx context.Context, p *biz.IdentityProvider, secret string, in biz.ExchangeInput) (*biz.ExternalProfile, error) {
	provider, err := g.oidcProvider(ctx, p.Config.Issuer)
	if err != nil {
		return nil, err
	}
	ctx = oidc.ClientContext(ctx, g.client)
	token, err := oidcConfig(provider, p, secret, in.RedirectURI).Exchange(ctx, in.Code, oauth2.VerifierOption(in.CodeVerifier))
	if err != nil {
		return nil, fmt.Errorf("oidc token exchange: %w", stripURL(err))
	}
	rawIDToken, _ := token.Extra("id_token").(string)
	if rawIDToken == "" {
		return nil, errors.New("oidc token response has no id_token")
	}
	idToken, err := provider.Verifier(&oidc.Config{ClientID: p.Config.ClientID}).Verify(ctx, rawIDToken)
	if err != nil {
		return nil, fmt.Errorf("oidc id token verification: %w", err)
	}
	if subtle.ConstantTimeCompare([]byte(idToken.Nonce), []byte(in.Nonce)) != 1 {
		return nil, errors.New("oidc id token nonce mismatch")
	}
	var claims oidcClaims
	all := map[string]any{}
	if err := idToken.Claims(&claims); err != nil {
		return nil, fmt.Errorf("decode oidc id token claims: %w", err)
	}
	if err := idToken.Claims(&all); err != nil {
		return nil, fmt.Errorf("decode oidc id token claims: %w", err)
	}
	usernameClaim := p.Config.OIDCUsernameClaim()
	username, _ := all[usernameClaim].(string)
	if (claims.Name == "" || claims.Email == "" || username == "") && provider.UserInfoEndpoint() != "" {
		if info, ierr := provider.UserInfo(ctx, oauth2.StaticTokenSource(token)); ierr == nil && info.Subject == idToken.Subject {
			var extra oidcClaims
			more := map[string]any{}
			if info.Claims(&extra) == nil && info.Claims(&more) == nil {
				if claims.Name == "" {
					claims.Name = extra.Name
				}
				if claims.Email == "" {
					claims.Email, claims.EmailVerified = extra.Email, extra.EmailVerified
				}
				if username == "" {
					username, _ = more[usernameClaim].(string)
				}
			}
		}
	}
	return &biz.ExternalProfile{
		Subject: idToken.Subject, Username: username, Name: claims.Name, Email: claims.Email,
		EmailVerified: claimTrue(claims.EmailVerified),
	}, nil
}

// claimTrue 布尔声明的宽松读取：true 或字符串 "true"。
func claimTrue(v any) bool {
	switch t := v.(type) {
	case bool:
		return t
	case string:
		return t == "true"
	default:
		return false
	}
}
