package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// 口令被重置 / 修改后，此前签发的访问令牌经完整中间件链立即 401 TOKEN_INVALID（不等过期），旧刷新令牌换不出
// 新令牌；用新口令重新登录的令牌可用；别的用户的令牌不受影响。
func TestHTTPServer_PasswordChangeRevokesAccessTokens(t *testing.T) {
	t.Parallel()
	ts, signer := newTestHTTPServer(t)
	admin := testBearer(t, signer, e2eActorID)
	bob := createUser(t, ts, admin, "bob")
	createUser(t, ts, admin, "carol")

	login := func(username, password string) loginJSON {
		t.Helper()
		code, body := doRequest(t, http.MethodPost, ts.URL+"/api/v1/login", `{"username":"`+username+`","password":"`+password+`"}`)
		if code != http.StatusOK {
			t.Fatalf("login %s: status = %d body = %q", username, code, body)
		}
		var out loginJSON
		if err := json.Unmarshal([]byte(body), &out); err != nil || out.AccessToken == "" {
			t.Fatalf("login %s response %q: %v", username, body, err)
		}
		return out
	}
	wantMe := func(what, token string, wantCode int, wantBody string) {
		t.Helper()
		code, body := doRequestWithToken(t, http.MethodGet, ts.URL+"/api/v1/me", token, "")
		if code != wantCode || !strings.Contains(body, wantBody) {
			t.Fatalf("%s: /me status = %d body = %q, want %d containing %q", what, code, body, wantCode, wantBody)
		}
	}
	wantRefreshRejected := func(what string, ts *httptest.Server, refreshToken string) {
		t.Helper()
		code, body := doRequest(t, http.MethodPost, ts.URL+"/api/v1/token/refresh", `{"refreshToken":"`+refreshToken+`"}`)
		if code != http.StatusUnauthorized || !strings.Contains(body, "TOKEN_INVALID") {
			t.Fatalf("%s: refresh status = %d body = %q, want 401 TOKEN_INVALID", what, code, body)
		}
	}

	bobOld := login("bob", "plain-secret")
	carol := login("carol", "plain-secret")
	wantMe("bob before reset", bobOld.AccessToken, http.StatusOK, `"bob"`)

	// 管理员重置 bob 的密码。
	code, body := doRequestWithToken(t, http.MethodPost, ts.URL+"/api/v1/system/user/"+bob.Id+"/password", admin, `{"password":"reset-secret-1"}`)
	if code != http.StatusOK {
		t.Fatalf("reset password: status = %d body = %q", code, body)
	}
	wantMe("bob's old token after reset", bobOld.AccessToken, http.StatusUnauthorized, "TOKEN_INVALID")
	code, body = doRequestWithToken(t, http.MethodGet, ts.URL+"/api/v1/system/user?page=1&page_size=10", bobOld.AccessToken, "")
	if code != http.StatusUnauthorized || !strings.Contains(body, "TOKEN_INVALID") {
		t.Fatalf("bob's old token on a business endpoint: status = %d body = %q, want 401 TOKEN_INVALID", code, body)
	}
	wantRefreshRejected("bob's old refresh token after reset", ts, bobOld.RefreshToken)
	wantMe("carol after bob's reset", carol.AccessToken, http.StatusOK, `"carol"`)
	bobNew := login("bob", "reset-secret-1")
	wantMe("bob's new token after reset", bobNew.AccessToken, http.StatusOK, `"bob"`)

	// bob 本人修改密码：当前会话的访问令牌同样立即失效（前端改密成功后回登录页）。
	code, body = doRequestWithToken(t, http.MethodPost, ts.URL+"/api/v1/me/password", bobNew.AccessToken,
		`{"oldPassword":"reset-secret-1","newPassword":"changed-secret-2"}`)
	if code != http.StatusOK {
		t.Fatalf("change my password: status = %d body = %q", code, body)
	}
	wantMe("bob's token after changing the password", bobNew.AccessToken, http.StatusUnauthorized, "TOKEN_INVALID")
	wantRefreshRejected("bob's refresh token after changing the password", ts, bobNew.RefreshToken)
	wantMe("bob's token after logging in again", login("bob", "changed-secret-2").AccessToken, http.StatusOK, `"bob"`)
	wantMe("carol after bob's change", carol.AccessToken, http.StatusOK, `"carol"`)
}
