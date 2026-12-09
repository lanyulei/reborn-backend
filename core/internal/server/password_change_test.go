package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
)

// presetAdminPassword 迁移 0001 注释里写明的种子口令（公开数据，不是任何环境的凭据）。
const presetAdminPassword = "Admin123!"

// newPasswordGateServer 起一个测试服务器，security.force_password_change 取 force；并预置一个口令仍是迁移预置
// 初始口令的超级管理员 admin。
func newPasswordGateServer(t *testing.T, force bool) (*httptest.Server, testServices) {
	t.Helper()
	svc := newTestServices(t)
	admin := &biz.User{ID: "018f3e1a-0d00-7000-8000-0000000000aa", Username: "admin", Nickname: "admin", Password: biz.PresetAdminPasswordHash, IsAdmin: true, Status: biz.StatusEnabled}
	if err := svc.store.CreateUser(context.Background(), admin); err != nil {
		t.Fatalf("seed preset admin: %v", err)
	}
	services := svc.services()
	gate, err := biz.NewPasswordChangeGate(&conf.Security{ForcePasswordChange: strconv.FormatBool(force)}, svc.store)
	if err != nil {
		t.Fatalf("NewPasswordChangeGate() error = %v", err)
	}
	services.PasswordChange = gate
	srv := NewHTTPServer(&conf.Server{Http: &kitconf.HTTP{}}, testLogger(), services, svc.signer, svc.authz, AllRoles(), nil, nil, nil, nil)
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	return ts, svc
}

type presetLoginJSON struct {
	AccessToken            string `json:"accessToken"`
	RefreshToken           string `json:"refreshToken"`
	PasswordChangeRequired bool   `json:"passwordChangeRequired"`
}

func loginPresetAdmin(t *testing.T, ts *httptest.Server) presetLoginJSON {
	t.Helper()
	code, body := doRequest(t, http.MethodPost, ts.URL+"/api/v1/login", `{"username":"admin","password":"`+presetAdminPassword+`"}`)
	if code != http.StatusOK {
		t.Fatalf("login with the preset password: status = %d body = %q", code, body)
	}
	var out presetLoginJSON
	if err := json.Unmarshal([]byte(body), &out); err != nil || out.AccessToken == "" || out.RefreshToken == "" {
		t.Fatalf("login response %q: %v", body, err)
	}
	return out
}

// 开关开启：仍是预置初始口令的账号能登录，但只有「当前登录者 / 改本人密码 / 登出 / 刷新令牌」可用，其余一律
// 403 PASSWORD_CHANGE_REQUIRED；改密后旧访问令牌随即失效（口令已变），用新口令重新登录即不再受限；别的账号不受影响。
func TestHTTPServer_ForcePasswordChange(t *testing.T) {
	t.Parallel()
	ts, svc := newPasswordGateServer(t, true)
	const listUsers = "/api/v1/system/user?page=1&page_size=10"

	login := loginPresetAdmin(t, ts)
	if !login.PasswordChangeRequired {
		t.Fatal("login response must carry passwordChangeRequired for the preset password")
	}
	token := login.AccessToken

	// 被拦的：业务接口、管理接口、别的自助接口（通用附件、订阅中心这类需登录免授权的入口同样不放行）。
	for _, c := range []struct{ method, path, body string }{
		{http.MethodGet, listUsers, ""},
		{http.MethodGet, "/api/v1/system/role?page=1&page_size=10", ""},
		{http.MethodGet, "/api/v1/system/status/overview", ""},
		{http.MethodPost, "/api/v1/system/role", `{"name":"x","code":"xx_role"}`},
		{http.MethodGet, "/api/v1/file/018f3e1a-0d00-7000-8000-0000000000ff", ""},
	} {
		code, body := doRequestWithToken(t, c.method, ts.URL+c.path, token, c.body)
		if code != http.StatusForbidden || !strings.Contains(body, "PASSWORD_CHANGE_REQUIRED") {
			t.Fatalf("%s %s before the change: status = %d body = %q, want 403 PASSWORD_CHANGE_REQUIRED", c.method, c.path, code, body)
		}
	}
	// 放行的：当前登录者（仍带提示位）、刷新令牌（免登录接口）。
	code, body := doRequestWithToken(t, http.MethodGet, ts.URL+"/api/v1/me", token, "")
	if code != http.StatusOK || !strings.Contains(body, `"passwordChangeRequired":true`) {
		t.Fatalf("/me before the change: status = %d body = %q, want 200 with the hint", code, body)
	}
	code, body = doRequest(t, http.MethodPost, ts.URL+"/api/v1/token/refresh", `{"refreshToken":"`+login.RefreshToken+`"}`)
	if code != http.StatusOK {
		t.Fatalf("token refresh before the change: status = %d body = %q, want 200", code, body)
	}

	// 别的账号不受影响：超管照常放行，普通用户照常按接口权限判定（不是「先改密」）。
	if code, body := doRequestWithToken(t, http.MethodGet, ts.URL+listUsers, testBearer(t, svc.signer, e2eActorID), ""); code != http.StatusOK {
		t.Fatalf("another admin: status = %d body = %q, want 200", code, body)
	}
	zoe := createUser(t, ts, testBearer(t, svc.signer, e2eActorID), "zoe")
	code, body = doRequestWithToken(t, http.MethodGet, ts.URL+listUsers, testBearer(t, svc.signer, zoe.Id), "")
	if code != http.StatusForbidden || !strings.Contains(body, "PERMISSION_DENIED") {
		t.Fatalf("ordinary user: status = %d body = %q, want the usual 403 PERMISSION_DENIED", code, body)
	}

	// 改密（错误的现密码照常报错，不解除限制）。
	code, body = doRequestWithToken(t, http.MethodPost, ts.URL+"/api/v1/me/password", token, `{"oldPassword":"wrong-one","newPassword":"N3w-Passw0rd!"}`)
	if code != http.StatusBadRequest || !strings.Contains(body, "PASSWORD_MISMATCH") {
		t.Fatalf("change password with a wrong old password: status = %d body = %q, want 400 PASSWORD_MISMATCH", code, body)
	}
	if code, body := doRequestWithToken(t, http.MethodGet, ts.URL+listUsers, token, ""); code != http.StatusForbidden || !strings.Contains(body, "PASSWORD_CHANGE_REQUIRED") {
		t.Fatalf("after a failed change: status = %d body = %q, want still 403 PASSWORD_CHANGE_REQUIRED", code, body)
	}
	code, body = doRequestWithToken(t, http.MethodPost, ts.URL+"/api/v1/me/password", token, `{"oldPassword":"`+presetAdminPassword+`","newPassword":"N3w-Passw0rd!"}`)
	if code != http.StatusOK {
		t.Fatalf("change password: status = %d body = %q, want 200", code, body)
	}
	// 改密前签发的访问令牌随即失效（前端改密成功后回登录页）；用新口令重新登录后放行，提示位同时消失。
	if code, body := doRequestWithToken(t, http.MethodGet, ts.URL+listUsers, token, ""); code != http.StatusUnauthorized || !strings.Contains(body, "TOKEN_INVALID") {
		t.Fatalf("old token after the change: status = %d body = %q, want 401 TOKEN_INVALID", code, body)
	}
	code, body = doRequest(t, http.MethodPost, ts.URL+"/api/v1/login", `{"username":"admin","password":"N3w-Passw0rd!"}`)
	var relogin presetLoginJSON
	if err := json.Unmarshal([]byte(body), &relogin); code != http.StatusOK || err != nil || relogin.PasswordChangeRequired {
		t.Fatalf("login with the new password: status = %d body = %q err = %v, want 200 without the hint", code, body, err)
	}
	token = relogin.AccessToken
	if code, body := doRequestWithToken(t, http.MethodGet, ts.URL+listUsers, token, ""); code != http.StatusOK {
		t.Fatalf("after the change: status = %d body = %q, want 200", code, body)
	}
	code, body = doRequestWithToken(t, http.MethodGet, ts.URL+"/api/v1/me", token, "")
	if code != http.StatusOK || strings.Contains(body, `"passwordChangeRequired":true`) {
		t.Fatalf("/me after the change: status = %d body = %q, want 200 without the hint", code, body)
	}
}

// 开关开启时登出不被拦（否则用户连退出都做不到）。
func TestHTTPServer_ForcePasswordChange_AllowsLogout(t *testing.T) {
	t.Parallel()
	ts, _ := newPasswordGateServer(t, true)
	login := loginPresetAdmin(t, ts)
	if code, body := doRequestWithToken(t, http.MethodPost, ts.URL+"/api/v1/logout", login.AccessToken, `{}`); code != http.StatusOK {
		t.Fatalf("logout on the preset password: status = %d body = %q, want 200", code, body)
	}
}

// 开关关闭（缺省）：与加入这个开关之前完全一样——预置口令只是提示，什么都不拦。
func TestHTTPServer_ForcePasswordChange_OffByDefault(t *testing.T) {
	t.Parallel()
	for name, build := range map[string]func(t *testing.T) *httptest.Server{
		"gate present but switched off": func(t *testing.T) *httptest.Server { ts, _ := newPasswordGateServer(t, false); return ts },
		"no gate wired (zero Services field)": func(t *testing.T) *httptest.Server {
			ts, svc := newTestHTTPServerWithServices(t)
			admin := &biz.User{ID: "018f3e1a-0d00-7000-8000-0000000000aa", Username: "admin", Nickname: "admin", Password: biz.PresetAdminPasswordHash, IsAdmin: true, Status: biz.StatusEnabled}
			if err := svc.store.CreateUser(context.Background(), admin); err != nil {
				t.Fatalf("seed preset admin: %v", err)
			}
			return ts
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ts := build(t)
			login := loginPresetAdmin(t, ts)
			if !login.PasswordChangeRequired {
				t.Fatal("the hint must still be there with the switch off")
			}
			if code, body := doRequestWithToken(t, http.MethodGet, ts.URL+"/api/v1/system/user?page=1&page_size=10", login.AccessToken, ""); code != http.StatusOK {
				t.Fatalf("list users on the preset password with the switch off: status = %d body = %q, want 200", code, body)
			}
		})
	}
}
