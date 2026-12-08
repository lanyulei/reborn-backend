package data

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/kit/netguard"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
)

// fakeOIDC 一个最小的 OIDC 签发方：发现文档、公钥集、令牌端点（校验 PKCE 与客户端密钥）。
type fakeOIDC struct {
	srv       *httptest.Server
	key       *rsa.PrivateKey
	challenge string // 授权请求带来的 code_challenge
	nonce     string // 签进 ID Token 的 nonce
	audience  string
}

func newFakeOIDC(t *testing.T) *fakeOIDC {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeOIDC{key: key, audience: "client-1"}
	mux := http.NewServeMux()
	f.srv = httptest.NewServer(mux)
	t.Cleanup(f.srv.Close)
	writeJSON := func(w http.ResponseWriter, v any) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(v)
	}
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]any{
			"issuer": f.srv.URL, "authorization_endpoint": f.srv.URL + "/auth", "token_endpoint": f.srv.URL + "/token",
			"jwks_uri": f.srv.URL + "/keys", "id_token_signing_alg_values_supported": []string{"RS256"},
		})
	})
	mux.HandleFunc("/keys", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: &key.PublicKey, KeyID: "k1", Algorithm: "RS256", Use: "sig"}}})
	})
	mux.HandleFunc("/token", func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		id, secret, _ := r.BasicAuth()
		if id == "" {
			id, secret = r.PostForm.Get("client_id"), r.PostForm.Get("client_secret")
		}
		sum := sha256.Sum256([]byte(r.PostForm.Get("code_verifier")))
		if id != "client-1" || secret != "s3cret" || r.PostForm.Get("code") != "good-code" ||
			base64.RawURLEncoding.EncodeToString(sum[:]) != f.challenge {
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(w, map[string]string{"error": "invalid_grant"})
			return
		}
		signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: key}, (&jose.SignerOptions{}).WithHeader("kid", "k1"))
		if err != nil {
			t.Error(err)
		}
		now := time.Now()
		raw, err := jwt.Signed(signer).Claims(map[string]any{
			"iss": f.srv.URL, "sub": "sub-42", "aud": f.audience, "exp": now.Add(time.Minute).Unix(), "iat": now.Unix(),
			"nonce": f.nonce, "preferred_username": "alice", "name": "Alice", "email": "alice@example.com", "email_verified": true,
		}).Serialize()
		if err != nil {
			t.Error(err)
		}
		writeJSON(w, map[string]any{"access_token": "at", "token_type": "Bearer", "expires_in": 60, "id_token": raw})
	})
	return f
}

func oidcProviderFor(issuer string) *biz.IdentityProvider {
	return &biz.IdentityProvider{Code: "sso", Type: biz.IdentityTypeOIDC, Config: biz.IdentityProviderConfig{ClientID: "client-1", Issuer: issuer}}
}

// OIDC 全流程：授权地址带 state / nonce / S256 挑战；换取时校验 PKCE、签名、受众与 nonce。
func TestIdentityGateway_OIDC(t *testing.T) {
	f := newFakeOIDC(t)
	g := NewIdentityGateway(netguard.Policy{})
	ctx := context.Background()
	p := oidcProviderFor(f.srv.URL)
	const verifier = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFG"

	authURL, err := g.AuthURL(ctx, p, "s3cret", biz.AuthURLInput{State: "st", Nonce: "n-1", CodeVerifier: verifier, RedirectURI: "https://ops.example.com/user/login/callback"})
	if err != nil {
		t.Fatalf("AuthURL: %v", err)
	}
	q, _ := url.Parse(authURL)
	if !strings.HasPrefix(authURL, f.srv.URL+"/auth?") || q.Query().Get("state") != "st" || q.Query().Get("nonce") != "n-1" ||
		q.Query().Get("code_challenge_method") != "S256" || q.Query().Get("code_challenge") == "" || strings.Contains(authURL, "s3cret") {
		t.Fatalf("unexpected authorize url: %s", authURL)
	}
	f.challenge, f.nonce = q.Query().Get("code_challenge"), "n-1"

	in := biz.ExchangeInput{Code: "good-code", Nonce: "n-1", CodeVerifier: verifier, RedirectURI: "https://ops.example.com/user/login/callback"}
	profile, err := g.Exchange(ctx, p, "s3cret", in)
	if err != nil {
		t.Fatalf("Exchange: %v", err)
	}
	if profile.Subject != "sub-42" || profile.Username != "alice" || profile.Name != "Alice" || profile.Email != "alice@example.com" || !profile.EmailVerified {
		t.Fatalf("unexpected profile: %+v", profile)
	}

	for name, mutate := range map[string]func(in *biz.ExchangeInput){
		"wrong pkce verifier": func(in *biz.ExchangeInput) { in.CodeVerifier = strings.Repeat("x", 43) },
		"wrong code":          func(in *biz.ExchangeInput) { in.Code = "bad" },
		"nonce mismatch":      func(in *biz.ExchangeInput) { in.Nonce = "other" },
	} {
		bad := in
		mutate(&bad)
		if _, err := g.Exchange(ctx, p, "s3cret", bad); err == nil {
			t.Errorf("%s: Exchange succeeded, want error", name)
		}
	}
	// ID Token 是签给别的客户端的：拒绝。
	f.audience = "someone-else"
	if _, err := g.Exchange(ctx, p, "s3cret", in); err == nil {
		t.Error("audience mismatch: Exchange succeeded, want error")
	}
}

// 三家平台的换取：字段解析、钉钉的组织核对、企业微信的非成员拒绝，以及错误里不带密钥。
func TestIdentityGateway_Vendors(t *testing.T) {
	const wecomSecret = "wecom-secret-value"
	mux := http.NewServeMux()
	srv := httptest.NewServer(mux)
	defer srv.Close()
	writeJSON := func(w http.ResponseWriter, v any) { _ = json.NewEncoder(w).Encode(v) }
	dingCorp := "ding-corp"
	wecomUser := "zhangsan"
	mux.HandleFunc("/oauth/v3/token", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["client_secret"] != "fs-secret" || body["code"] != "c1" || body["code_verifier"] == "" {
			writeJSON(w, map[string]any{"code": 20003, "error": "invalid_grant"})
			return
		}
		writeJSON(w, map[string]any{"code": 0, "access_token": "u-token"})
	})
	mux.HandleFunc("/open-apis/authen/v1/user_info", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer u-token" {
			writeJSON(w, map[string]any{"code": 99991668, "msg": "invalid token"})
			return
		}
		writeJSON(w, map[string]any{"code": 0, "data": map[string]string{
			"name": "张三", "open_id": "ou_1", "union_id": "on_1", "user_id": "zs", "enterprise_email": "zs@corp.example",
		}})
	})
	mux.HandleFunc("/v1.0/oauth2/userAccessToken", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]any{"accessToken": "d-token", "corpId": dingCorp})
	})
	mux.HandleFunc("/v1.0/contact/users/me", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("x-acs-dingtalk-access-token") != "d-token" {
			w.WriteHeader(http.StatusUnauthorized)
			writeJSON(w, map[string]any{"code": "InvalidAuthentication"})
			return
		}
		writeJSON(w, map[string]any{"nick": "李四", "unionId": "union-4", "email": "ls@corp.example"})
	})
	mux.HandleFunc("/cgi-bin/gettoken", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("corpsecret") != wecomSecret {
			writeJSON(w, map[string]any{"errcode": 40001, "errmsg": "invalid credential"})
			return
		}
		writeJSON(w, map[string]any{"errcode": 0, "access_token": "w-token", "expires_in": 7200})
	})
	mux.HandleFunc("/cgi-bin/auth/getuserinfo", func(w http.ResponseWriter, _ *http.Request) {
		if wecomUser == "" {
			writeJSON(w, map[string]any{"errcode": 0, "openid": "external-openid"})
			return
		}
		writeJSON(w, map[string]any{"errcode": 0, "userid": wecomUser})
	})
	mux.HandleFunc("/cgi-bin/user/get", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]any{"errcode": 0, "name": "张三"})
	})

	g := NewIdentityGateway(netguard.Policy{})
	g.endpoints = identityEndpoints{
		FeishuAccounts: srv.URL, FeishuOpen: srv.URL, DingtalkLogin: srv.URL, DingtalkAPI: srv.URL,
		WecomLogin: srv.URL, WecomOAuth: srv.URL, WecomAPI: srv.URL,
	}
	ctx := context.Background()
	in := biz.ExchangeInput{Code: "c1", CodeVerifier: strings.Repeat("v", 43), RedirectURI: "https://ops.example.com/user/login/callback"}

	feishu := &biz.IdentityProvider{Type: biz.IdentityTypeFeishu, Config: biz.IdentityProviderConfig{ClientID: "cli_1"}}
	if got, err := g.Exchange(ctx, feishu, "fs-secret", in); err != nil || got.Subject != "on_1" || got.Name != "张三" || got.Email != "zs@corp.example" {
		t.Fatalf("feishu exchange = %+v, %v", got, err)
	}
	if _, err := g.Exchange(ctx, feishu, "wrong", in); err == nil {
		t.Error("feishu exchange with a wrong secret succeeded")
	}

	ding := &biz.IdentityProvider{Type: biz.IdentityTypeDingtalk, Config: biz.IdentityProviderConfig{ClientID: "ding1", CorpID: "ding-corp"}}
	if got, err := g.Exchange(ctx, ding, "x", in); err != nil || got.Subject != "union-4" || got.Name != "李四" {
		t.Fatalf("dingtalk exchange = %+v, %v", got, err)
	}
	dingCorp = "another-corp" // 用户选了别的组织：拒绝
	if _, err := g.Exchange(ctx, ding, "x", in); err == nil {
		t.Error("dingtalk exchange for another organisation succeeded")
	}

	wecom := &biz.IdentityProvider{Type: biz.IdentityTypeWecom, Config: biz.IdentityProviderConfig{CorpID: "ww1", AgentID: "1000002"}}
	if got, err := g.Exchange(ctx, wecom, wecomSecret, in); err != nil || got.Subject != "zhangsan" || got.Name != "张三" {
		t.Fatalf("wecom exchange = %+v, %v", got, err)
	}
	wecomUser = "" // 非企业成员只有 openid：拒绝
	if _, err := g.Exchange(ctx, wecom, wecomSecret, in); err == nil {
		t.Error("wecom exchange for a non-member succeeded")
	}
	// 连接失败时的错误不带请求地址（企业微信的 Secret 在查询串里）。
	g.endpoints.WecomAPI = "http://127.0.0.1:1"
	g.wecomTokens = map[string]wecomToken{}
	if _, err := g.Exchange(ctx, wecom, wecomSecret, in); err == nil || strings.Contains(err.Error(), wecomSecret) {
		t.Errorf("wecom transport error leaks the secret or is nil: %v", err)
	}

	// 授权地址：企业微信客户端内走网页授权，其余走网页登录页；地址里都不出现密钥。
	web := g.wecomAuthURL(wecom, biz.AuthURLInput{State: "s", RedirectURI: in.RedirectURI, UserAgent: "Mozilla/5.0 Chrome"})
	app := g.wecomAuthURL(wecom, biz.AuthURLInput{State: "s", RedirectURI: in.RedirectURI, UserAgent: "Mozilla/5.0 wxwork/4.1"})
	if !strings.Contains(web, "/wwlogin/sso/login?") || !strings.Contains(web, "login_type=CorpApp") ||
		!strings.Contains(app, "/connect/oauth2/authorize?") || !strings.HasSuffix(app, "#wechat_redirect") {
		t.Errorf("unexpected wecom authorize urls: %s | %s", web, app)
	}
	if u := g.dingtalkAuthURL(ding, biz.AuthURLInput{State: "s", RedirectURI: in.RedirectURI}); !strings.Contains(u, "scope=openid+corpid") {
		t.Errorf("dingtalk authorize url must request the corpid scope: %s", u)
	}
}
