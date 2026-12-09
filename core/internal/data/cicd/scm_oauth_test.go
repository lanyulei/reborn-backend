package data

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/netguard"
)

// 各代码平台的 OAuth 端点都由类型与实例地址推出，只申请读取当前用户的最小权限。
func TestOAuthAuthorizeURL(t *testing.T) {
	app := biz.OAuthApp{ClientID: "app-id", Secret: "never-in-url", RedirectURI: "https://reborn.example.com/account/settings"}
	cases := []struct {
		kind              int32
		base, path, scope string
		pkce              bool
	}{
		{cc.SCMGitLab, "https://gitlab.example.com/git", "https://gitlab.example.com/git/oauth/authorize", "read_user", true},
		{cc.SCMGitHub, "https://github.com", "https://github.com/login/oauth/authorize", "", true},
		{cc.SCMGitea, "https://gitea.example.com", "https://gitea.example.com/login/oauth/authorize", "read:user", true},
		{cc.SCMGitee, "https://gitee.com", "https://gitee.com/oauth/authorize", "user_info", false},
	}
	f := NewSCMFactory(netguard.Policy{})
	for _, c := range cases {
		raw, err := f.OAuthAuthorizeURL(&biz.ScmSource{Kind: c.kind, BaseURL: c.base}, app, "the-state", "the-challenge")
		if err != nil {
			t.Fatalf("kind %d: %v", c.kind, err)
		}
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		q := u.Query()
		u.RawQuery = ""
		if u.String() != c.path {
			t.Errorf("kind %d: authorize endpoint = %s, want %s", c.kind, u, c.path)
		}
		if q.Get("client_id") != "app-id" || q.Get("redirect_uri") != app.RedirectURI || q.Get("response_type") != "code" || q.Get("state") != "the-state" {
			t.Errorf("kind %d: query = %v", c.kind, q)
		}
		if q.Get("scope") != c.scope || q.Has("scope") != (c.scope != "") {
			t.Errorf("kind %d: scope = %q, want %q", c.kind, q.Get("scope"), c.scope)
		}
		if (q.Get("code_challenge") == "the-challenge" && q.Get("code_challenge_method") == "S256") != c.pkce || q.Has("code_challenge") != c.pkce {
			t.Errorf("kind %d: pkce params = %v, want pkce = %v", c.kind, q, c.pkce)
		}
		if strings.Contains(raw, "never-in-url") {
			t.Errorf("kind %d: the client secret leaked into the authorize url", c.kind)
		}
	}
	if _, err := f.OAuthAuthorizeURL(&biz.ScmSource{Kind: 99, BaseURL: "https://x.example.com"}, app, "s", "c"); !errors.Is(err, biz.ErrSCMInvalid) {
		t.Errorf("unknown kind: err = %v, want ErrSCMInvalid", err)
	}
}

// 用授权码换当前用户：令牌请求带应用密钥与 PKCE 校验串，用户请求带换来的令牌；失败时错误里没有令牌、授权码、应用密钥
// 与代码平台的应答正文。
func TestOAuthAccount(t *testing.T) {
	const (
		token  = "access-token-xyz"
		secret = "app-secret-xyz"
		code   = "auth-code-xyz"
	)
	type platform struct {
		kind                 int32
		tokenPath, userPath  string
		loginField           string
		tokenInQuery, wantCV bool
	}
	platforms := []platform{
		{cc.SCMGitLab, "/oauth/token", "/api/v4/user", "username", false, true},
		{cc.SCMGitHub, "/login/oauth/access_token", "/api/v3/user", "login", false, true},
		{cc.SCMGitea, "/login/oauth/access_token", "/api/v1/user", "login", false, true},
		{cc.SCMGitee, "/oauth/token", "/api/v5/user", "login", true, false},
	}
	app := biz.OAuthApp{ClientID: "app-id", Secret: secret, RedirectURI: "https://reborn.example.com/account/settings"}
	for _, p := range platforms {
		// mode：ok / token-rejected / no-token / user-rejected / no-id / redirect
		for _, mode := range []string{"ok", "token-rejected", "no-token", "user-rejected", "no-id", "redirect"} {
			var tokenCalls, userCalls int
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case p.tokenPath:
					tokenCalls++
					_ = r.ParseForm()
					f := r.PostForm
					if r.Method != http.MethodPost || f.Get("grant_type") != "authorization_code" || f.Get("code") != code || f.Get("client_id") != "app-id" ||
						f.Get("client_secret") != secret || f.Get("redirect_uri") != app.RedirectURI || (f.Get("code_verifier") == "the-verifier") != p.wantCV {
						t.Errorf("kind %d: token request = %s %v", p.kind, r.Method, f)
					}
					switch mode {
					case "token-rejected":
						w.WriteHeader(http.StatusBadRequest)
						_, _ = w.Write([]byte(`{"error":"invalid_grant","echo":"` + code + ` ` + secret + `"}`))
					case "no-token":
						_, _ = w.Write([]byte(`{"error":"bad_verification_code"}`))
					case "redirect":
						http.Redirect(w, r, "http://169.254.169.254/latest", http.StatusFound)
					default:
						_, _ = w.Write([]byte(`{"access_token":"` + token + `","token_type":"bearer"}`))
					}
				case p.userPath:
					userCalls++
					got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
					if p.tokenInQuery {
						got = r.URL.Query().Get("access_token")
					}
					if got != token {
						t.Errorf("kind %d: user request carries token %q", p.kind, got)
					}
					switch mode {
					case "user-rejected":
						w.WriteHeader(http.StatusUnauthorized)
						_, _ = w.Write([]byte(`{"message":"bad ` + token + `"}`))
					case "no-id":
						_, _ = w.Write([]byte(`{"` + p.loginField + `":"alice"}`))
					default:
						_, _ = w.Write([]byte(`{"id":42,"` + p.loginField + `":"alice","name":"Alice","email":"a@example.com"}`))
					}
				default:
					t.Errorf("kind %d: unexpected request %s", p.kind, r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			account, err := NewSCMFactory(netguard.Policy{}).OAuthAccount(context.Background(), &biz.ScmSource{Kind: p.kind, BaseURL: srv.URL}, app, code, "the-verifier")
			srv.Close()
			if mode == "ok" {
				if err != nil || account == nil || account.ID != "42" || account.Login != "alice" {
					t.Errorf("kind %d: account = %+v, err = %v", p.kind, account, err)
				}
				if tokenCalls != 1 || userCalls != 1 {
					t.Errorf("kind %d: calls token=%d user=%d", p.kind, tokenCalls, userCalls)
				}
				continue
			}
			if err == nil || account != nil {
				t.Errorf("kind %d %s: account = %+v, err = %v, want an error", p.kind, mode, account, err)
				continue
			}
			if !errors.Is(err, biz.ErrSCMUnreachable) {
				t.Errorf("kind %d %s: err = %v, want ErrSCMUnreachable", p.kind, mode, err)
			}
			for _, leak := range []string{token, secret, code, "invalid_grant", "169.254"} {
				if strings.Contains(err.Error(), leak) {
					t.Errorf("kind %d %s: error leaks %q: %v", p.kind, mode, leak, err)
				}
			}
			if (mode == "token-rejected" || mode == "no-token" || mode == "redirect") && userCalls != 0 {
				t.Errorf("kind %d %s: the user endpoint must not be called without a token", p.kind, mode)
			}
		}
	}
}
