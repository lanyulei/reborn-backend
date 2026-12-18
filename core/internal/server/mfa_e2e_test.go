package server

import (
	"context"
	"crypto/hmac"
	"crypto/sha1" //nolint:gosec // G505：RFC 6238 的缺省算法，验证器 App 通用
	"encoding/base32"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
)

const mfaAdminID = "018f3e1a-0d00-7000-8000-0000000000aa"

// newMfaServer 起一个测试服务器并预置超级管理员 admin（口令为迁移注释里公开的种子口令）。require 非空时按
// security.mfa.require 挂上强制开启的判定；带审计记录器（核对请求打码）。
func newMfaServer(t *testing.T, require string) (*httptest.Server, testServices, *biz.OperationLogRecorder) {
	t.Helper()
	svc := newTestServices(t)
	admin := &biz.User{ID: mfaAdminID, Username: "admin", Nickname: "admin", Password: biz.PresetAdminPasswordHash, IsAdmin: true, Status: biz.StatusEnabled}
	if err := svc.store.CreateUser(context.Background(), admin); err != nil {
		t.Fatalf("seed admin: %v", err)
	}
	services := svc.services()
	if require != "" {
		settings, err := biz.NewMfaSettings(&conf.Security{Mfa: &conf.Security_Mfa{Require: require}})
		if err != nil {
			t.Fatalf("NewMfaSettings() error = %v", err)
		}
		services.MfaEnrollment = biz.NewMfaGate(settings, svc.mfaStore, svc.mfaStore, svc.mfaPasskeys, svc.authz, svc.store)
	}
	recorder := biz.NewOperationLogRecorder(svc.opLogs, testLogger())
	srv := NewHTTPServer(&conf.Server{Http: &kitconf.HTTP{}}, testLogger(), services, svc.signer, svc.authz, AllRoles(), nil, nil, recorder, nil)
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	return ts, svc, recorder
}

// e2eTotp 独立实现的 RFC 6238 动态口令（HMAC-SHA1、6 位、30 秒），与验证器 App 同算法：服务端的实现要能对上它。
// offset 是相对当前时间步的偏移。
func e2eTotp(t *testing.T, secret string, offset int64) string {
	t.Helper()
	key, err := base32.StdEncoding.WithPadding(base32.NoPadding).DecodeString(secret)
	if err != nil {
		t.Fatalf("decode totp secret %q: %v", secret, err)
	}
	var msg [8]byte
	binary.BigEndian.PutUint64(msg[:], uint64(time.Now().Unix()/30+offset)) //nolint:gosec // G115：时间步为正
	mac := hmac.New(sha1.New, key)
	mac.Write(msg[:])
	sum := mac.Sum(nil)
	at := sum[len(sum)-1] & 0x0f
	return fmt.Sprintf("%06d", (binary.BigEndian.Uint32(sum[at:at+4])&0x7fffffff)%1_000_000)
}

type mfaLoginJSON struct {
	AccessToken           string   `json:"accessToken"`
	RefreshToken          string   `json:"refreshToken"`
	MfaRequired           bool     `json:"mfaRequired"`
	MfaToken              string   `json:"mfaToken"`
	MfaMethods            []string `json:"mfaMethods"`
	MfaEnrollmentRequired bool     `json:"mfaEnrollmentRequired"`
	RecoveryCodesLeft     int      `json:"recoveryCodesLeft"`
	User                  struct {
		ID         string `json:"id"`
		MfaEnabled bool   `json:"mfaEnabled"`
	} `json:"user"`
}

type mfaStatusJSON struct {
	Enabled           bool `json:"enabled"`
	TotpEnabled       bool `json:"totpEnabled"`
	RecoveryCodesLeft int  `json:"recoveryCodesLeft"`
	Required          bool `json:"required"`
	TotpAvailable     bool `json:"totpAvailable"`
	PasskeyAvailable  bool `json:"passkeyAvailable"`
	Passkeys          []struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"passkeys"`
}

// mfaCall 发请求并断言状态码（及错误原因），把应答解到 out。
func mfaCall(t *testing.T, method, url, token, body string, wantStatus int, wantReason string, out any) {
	t.Helper()
	code, raw := doRequestWithToken(t, method, url, token, body)
	if code != wantStatus || (wantReason != "" && !strings.Contains(raw, `"reason":"`+wantReason+`"`)) {
		t.Fatalf("%s %s = %d %s; want %d %s", method, url, code, raw, wantStatus, wantReason)
	}
	if out != nil {
		if err := json.Unmarshal([]byte(raw), out); err != nil {
			t.Fatalf("decode %s: %v", raw, err)
		}
	}
}

func mfaAdminLogin(t *testing.T, ts *httptest.Server) mfaLoginJSON {
	t.Helper()
	var out mfaLoginJSON
	mfaCall(t, http.MethodPost, ts.URL+"/api/v1/login", "", `{"username":"admin","password":"`+presetAdminPassword+`"}`, http.StatusOK, "", &out)
	return out
}

// mfaEnableTotp 用 token 的身份走完动态口令绑定，返回密钥与恢复码。
func mfaEnableTotp(t *testing.T, ts *httptest.Server, token, ticket string) (secret string, recovery []string) {
	t.Helper()
	var start struct{ Secret, URI string }
	mfaCall(t, http.MethodPost, ts.URL+"/api/v1/me/mfa/totp", token, `{"ticket":"`+ticket+`"}`, http.StatusOK, "", &start)
	if start.Secret == "" || !strings.HasPrefix(start.URI, "otpauth://totp/Reborn:admin?") || !strings.Contains(start.URI, "secret="+start.Secret) {
		t.Fatalf("totp enrollment = %+v", start)
	}
	var confirm struct {
		RecoveryCodes []string `json:"recoveryCodes"`
	}
	mfaCall(t, http.MethodPost, ts.URL+"/api/v1/me/mfa/totp/confirm", token, `{"code":"`+e2eTotp(t, start.Secret, 0)+`"}`, http.StatusOK, "", &confirm)
	return start.Secret, confirm.RecoveryCodes
}

// 动态口令的完整闭环（HTTP 口径）：绑定 → 登录变两步 → 第二步 → 管理要票据 → 用恢复码换票据 → 重新生成恢复码 →
// 移除 → 登录回到一步；并核对匿名 / 鉴权边界、登录日志与审计打码。
func TestHTTPServer_MfaTotp(t *testing.T) {
	t.Parallel()
	ts, svc, recorder := newMfaServer(t, "")
	base := ts.URL + "/api/v1"

	// 自助接口要登录；登录第二步的两个接口免登录，但要有效票据。
	mfaCall(t, http.MethodGet, base+"/me/mfa", "", "", http.StatusUnauthorized, "", nil)
	mfaCall(t, http.MethodPost, base+"/me/mfa/totp", "", `{}`, http.StatusUnauthorized, "", nil)
	mfaCall(t, http.MethodPost, base+"/login/mfa", "", `{"mfa_token":"nope","code":"123456"}`, http.StatusUnauthorized, "MFA_CHALLENGE_INVALID", nil)
	mfaCall(t, http.MethodPost, base+"/login/mfa/passkey", "", `{"mfa_token":"nope"}`, http.StatusUnauthorized, "MFA_CHALLENGE_INVALID", nil)
	// code 与 credential 恰给一个。
	mfaCall(t, http.MethodPost, base+"/login/mfa", "", `{"mfa_token":"nope"}`, http.StatusBadRequest, "", nil)
	mfaCall(t, http.MethodPost, base+"/login/mfa", "", `{"mfa_token":"nope","code":"123456","credential":"x"}`, http.StatusBadRequest, "", nil)

	first := mfaAdminLogin(t, ts)
	if first.MfaRequired || first.AccessToken == "" || first.User.MfaEnabled {
		t.Fatalf("login without mfa = %+v", first)
	}
	token := first.AccessToken
	var status mfaStatusJSON
	mfaCall(t, http.MethodGet, base+"/me/mfa", token, "", http.StatusOK, "", &status)
	if status.Enabled || !status.TotpAvailable || !status.PasskeyAvailable || status.Required {
		t.Fatalf("initial status = %+v", status)
	}
	// 还没开启：没有可用来验证的方式，也没有恢复码可生成。
	mfaCall(t, http.MethodPost, base+"/me/mfa/verify", token, `{"code":"123456"}`, http.StatusConflict, "MFA_STATE_INVALID", nil)
	mfaCall(t, http.MethodPost, base+"/me/mfa/totp/confirm", token, `{"code":"123456"}`, http.StatusConflict, "MFA_STATE_INVALID", nil)

	secret, recovery := mfaEnableTotp(t, ts, token, "")
	if len(recovery) != 10 {
		t.Fatalf("recovery codes = %v, want 10", recovery)
	}
	mfaCall(t, http.MethodGet, base+"/me/mfa", token, "", http.StatusOK, "", &status)
	if !status.Enabled || !status.TotpEnabled || status.RecoveryCodesLeft != 10 {
		t.Fatalf("status after enabling = %+v", status)
	}

	// 登录变成两步：第一步不给令牌。
	pending := mfaAdminLogin(t, ts)
	if !pending.MfaRequired || pending.MfaToken == "" || pending.AccessToken != "" || pending.RefreshToken != "" ||
		strings.Join(pending.MfaMethods, ",") != "totp,recovery_code" {
		t.Fatalf("login with mfa = %+v", pending)
	}
	mfaCall(t, http.MethodPost, base+"/login/mfa", "", `{"mfa_token":"`+pending.MfaToken+`","code":"000000"}`, http.StatusBadRequest, "MFA_CODE_INVALID", nil)
	// 绑定确认用掉了当前时间步；下一步的验证码在容差内。
	var done mfaLoginJSON
	mfaCall(t, http.MethodPost, base+"/login/mfa", "", `{"mfa_token":"`+pending.MfaToken+`","code":"`+e2eTotp(t, secret, 1)+`"}`, http.StatusOK, "", &done)
	if done.AccessToken == "" || done.RefreshToken == "" || done.User.ID != mfaAdminID || !done.User.MfaEnabled || done.RecoveryCodesLeft != -1 {
		t.Fatalf("second step = %+v", done)
	}
	mfaCall(t, http.MethodPost, base+"/login/mfa", "", `{"mfa_token":"`+pending.MfaToken+`","code":"`+recovery[9]+`"}`, http.StatusUnauthorized, "MFA_CHALLENGE_INVALID", nil)
	token = done.AccessToken
	var profile struct {
		MfaEnabled            bool `json:"mfaEnabled"`
		MfaEnrollmentRequired bool `json:"mfaEnrollmentRequired"`
	}
	mfaCall(t, http.MethodGet, base+"/me", token, "", http.StatusOK, "", &profile)
	if !profile.MfaEnabled || profile.MfaEnrollmentRequired {
		t.Fatalf("profile = %+v", profile)
	}

	// 已开启之后的管理操作要票据。
	mfaCall(t, http.MethodPost, base+"/me/mfa/totp/remove", token, `{"ticket":"forged"}`, http.StatusForbidden, "MFA_VERIFICATION_REQUIRED", nil)
	mfaCall(t, http.MethodPost, base+"/me/mfa/recovery-codes", token, `{"ticket":"forged"}`, http.StatusForbidden, "MFA_VERIFICATION_REQUIRED", nil)
	mfaCall(t, http.MethodPost, base+"/me/mfa/passkey", token, `{}`, http.StatusForbidden, "MFA_VERIFICATION_REQUIRED", nil)
	// 登录票据不能当管理票据。
	other := mfaAdminLogin(t, ts)
	mfaCall(t, http.MethodPost, base+"/me/mfa/totp/remove", token, `{"ticket":"`+other.MfaToken+`"}`, http.StatusForbidden, "MFA_VERIFICATION_REQUIRED", nil)
	// 用恢复码登录：返回剩余个数。
	var viaRecovery mfaLoginJSON
	mfaCall(t, http.MethodPost, base+"/login/mfa", "", `{"mfa_token":"`+other.MfaToken+`","code":"`+strings.ToUpper(recovery[0])+`"}`, http.StatusOK, "", &viaRecovery)
	if viaRecovery.RecoveryCodesLeft != 9 {
		t.Fatalf("recovery login left = %d, want 9", viaRecovery.RecoveryCodesLeft)
	}

	// 口令不能换票据（请求里根本没有这个字段）；验证码错误 400，恢复码换票据。
	mfaCall(t, http.MethodPost, base+"/me/mfa/verify", token, `{"code":"000000"}`, http.StatusBadRequest, "MFA_CODE_INVALID", nil)
	var verified struct {
		Ticket    string `json:"ticket"`
		ExpiresIn string `json:"expiresIn"`
	}
	mfaCall(t, http.MethodPost, base+"/me/mfa/verify", token, `{"code":"`+recovery[1]+`"}`, http.StatusOK, "", &verified)
	if verified.Ticket == "" {
		t.Fatalf("verify = %+v", verified)
	}
	var regenerated struct {
		RecoveryCodes []string `json:"recoveryCodes"`
	}
	mfaCall(t, http.MethodPost, base+"/me/mfa/recovery-codes", token, `{"ticket":"`+verified.Ticket+`"}`, http.StatusOK, "", &regenerated)
	if len(regenerated.RecoveryCodes) != 10 || regenerated.RecoveryCodes[0] == recovery[0] {
		t.Fatalf("regenerated = %v", regenerated.RecoveryCodes)
	}
	// 管理员在用户列表里看得到谁开启了。
	actor := testBearer(t, svc.signer, e2eActorID)
	_, list := doRequestWithToken(t, http.MethodGet, base+"/system/user?page=1&page_size=50", actor, "")
	if strings.Count(list, `"mfaEnabled":true`) != 1 {
		t.Fatalf("user list should flag exactly one user with mfa: %s", list)
	}

	mfaCall(t, http.MethodPost, base+"/me/mfa/totp/remove", token, `{"ticket":"`+verified.Ticket+`"}`, http.StatusOK, "", nil)
	mfaCall(t, http.MethodGet, base+"/me/mfa", token, "", http.StatusOK, "", &status)
	if status.Enabled || status.RecoveryCodesLeft != 0 {
		t.Fatalf("status after removing = %+v", status)
	}
	if again := mfaAdminLogin(t, ts); again.MfaRequired || again.AccessToken == "" {
		t.Fatalf("login after disabling mfa = %+v", again)
	}

	// 登录日志：第二步失败记为 8；审计里验证码 / 恢复码 / 票据都打码。
	logs, _, err := svc.store.ListLoginLogs(context.Background(), biz.LoginLogFilter{}, 1, 100)
	if err != nil {
		t.Fatalf("ListLoginLogs() error = %v", err)
	}
	failed := 0
	for _, l := range logs {
		if l.Result == biz.LoginResultMfaFailed {
			failed++
		}
	}
	if failed != 1 {
		t.Fatalf("login logs with result 8 = %d, want 1", failed)
	}
	if err := recorder.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	audited := 0
	for _, l := range svc.opLogs.snapshot() {
		if !strings.HasPrefix(l.Operation, "/system.v1.MfaService/") {
			continue
		}
		audited++
		if strings.HasSuffix(l.Operation, "/CompleteMfaLogin") || strings.HasSuffix(l.Operation, "/StartMfaLoginPasskey") {
			t.Errorf("anonymous second-step calls must not be audited: %+v", l)
		}
		for _, leak := range []string{recovery[1], verified.Ticket, "forged", other.MfaToken} {
			if strings.Contains(l.Request, leak) {
				t.Errorf("audit of %s leaks %q: %s", l.Operation, leak, l.Request)
			}
		}
		if strings.Contains(l.Request, `"code":"`) && !strings.Contains(l.Request, `"code":"***"`) {
			t.Errorf("audit of %s records a verification code: %s", l.Operation, l.Request)
		}
	}
	if audited == 0 {
		t.Fatal("mfa management calls were not audited")
	}
}

// 通行密钥（协议以替身代替）：登记 → 登录第二步取断言选项 → 断言通过；移除要票据（用通行密钥换）。
func TestHTTPServer_MfaPasskey(t *testing.T) {
	t.Parallel()
	ts, svc, _ := newMfaServer(t, "")
	base := ts.URL + "/api/v1"
	token := mfaAdminLogin(t, ts).AccessToken

	var start struct{ Challenge, Options string }
	mfaCall(t, http.MethodPost, base+"/me/mfa/passkey", token, `{}`, http.StatusOK, "", &start)
	if start.Challenge == "" || !strings.Contains(start.Options, "publicKey") {
		t.Fatalf("passkey registration = %+v", start)
	}
	mfaCall(t, http.MethodPost, base+"/me/mfa/passkey/confirm", token, `{"challenge":"`+start.Challenge+`","credential":"rejected","name":"k"}`, http.StatusBadRequest, "MFA_CODE_INVALID", nil)
	// challenge 一次性：失败的那次已经把它用掉，须重新发起。
	mfaCall(t, http.MethodPost, base+"/me/mfa/passkey/confirm", token, `{"challenge":"`+start.Challenge+`","credential":"ok:cred-1","name":"k"}`, http.StatusConflict, "MFA_STATE_INVALID", nil)
	mfaCall(t, http.MethodPost, base+"/me/mfa/passkey", token, `{}`, http.StatusOK, "", &start)
	var confirm struct {
		Passkey       struct{ ID, Name string }
		RecoveryCodes []string `json:"recoveryCodes"`
	}
	mfaCall(t, http.MethodPost, base+"/me/mfa/passkey/confirm", token, `{"challenge":"`+start.Challenge+`","credential":"ok:cred-1","name":" 办公电脑 "}`, http.StatusOK, "", &confirm)
	if confirm.Passkey.ID == "" || confirm.Passkey.Name != "办公电脑" || len(confirm.RecoveryCodes) != 10 {
		t.Fatalf("passkey confirm = %+v", confirm)
	}

	pending := mfaAdminLogin(t, ts)
	if !pending.MfaRequired || strings.Join(pending.MfaMethods, ",") != "passkey,recovery_code" {
		t.Fatalf("login = %+v", pending)
	}
	var assertion struct{ Options string }
	mfaCall(t, http.MethodPost, base+"/login/mfa/passkey", "", `{"mfa_token":"`+pending.MfaToken+`"}`, http.StatusOK, "", &assertion)
	if !strings.Contains(assertion.Options, "publicKey") {
		t.Fatalf("assertion options = %+v", assertion)
	}
	mfaCall(t, http.MethodPost, base+"/login/mfa", "", `{"mfa_token":"`+pending.MfaToken+`","credential":"bad"}`, http.StatusBadRequest, "MFA_CODE_INVALID", nil)
	var done mfaLoginJSON
	mfaCall(t, http.MethodPost, base+"/login/mfa", "", `{"mfa_token":"`+pending.MfaToken+`","credential":"ok:cred-1"}`, http.StatusOK, "", &done)
	if done.AccessToken == "" {
		t.Fatalf("second step = %+v", done)
	}
	token = done.AccessToken

	// 移除要票据：用通行密钥验证换取。challenge 无效时不是 401（客户端会把 401 当作令牌失效）。
	mfaCall(t, http.MethodPost, base+"/me/mfa/passkey/"+confirm.Passkey.ID+"/remove", token, `{"ticket":"forged"}`, http.StatusForbidden, "MFA_VERIFICATION_REQUIRED", nil)
	mfaCall(t, http.MethodPost, base+"/me/mfa/verify", token, `{"challenge":"nope","credential":"ok:cred-1"}`, http.StatusBadRequest, "MFA_CODE_INVALID", nil)
	var verify struct{ Challenge, Options string }
	mfaCall(t, http.MethodPost, base+"/me/mfa/verify/passkey", token, `{}`, http.StatusOK, "", &verify)
	var verified struct{ Ticket string }
	mfaCall(t, http.MethodPost, base+"/me/mfa/verify", token, `{"challenge":"`+verify.Challenge+`","credential":"ok:cred-1"}`, http.StatusOK, "", &verified)
	mfaCall(t, http.MethodPost, base+"/me/mfa/passkey/"+confirm.Passkey.ID+"/remove", token, `{"ticket":"`+verified.Ticket+`"}`, http.StatusOK, "", nil)
	if again := mfaAdminLogin(t, ts); again.MfaRequired {
		t.Fatalf("login after removing the only passkey = %+v", again)
	}

	// 部署没有配置 WebAuthn 站点：登记不可用。
	svc.mfaPasskeys.Site = false
	mfaCall(t, http.MethodPost, base+"/me/mfa/passkey", again(t, ts), `{}`, http.StatusBadRequest, "MFA_UNAVAILABLE", nil)
}

func again(t *testing.T, ts *httptest.Server) string {
	t.Helper()
	return mfaAdminLogin(t, ts).AccessToken
}

// 第二步连续失败：一张票据试满即作废，该账号的二次验证随即锁定（429），换新票据、给对的恢复码也不放行；
// 管理员重置后恢复为一步登录。
func TestHTTPServer_MfaLockoutAndReset(t *testing.T) {
	t.Parallel()
	ts, svc, _ := newMfaServer(t, "")
	base := ts.URL + "/api/v1"
	token := mfaAdminLogin(t, ts).AccessToken
	_, recovery := mfaEnableTotp(t, ts, token, "")

	pending := mfaAdminLogin(t, ts)
	for range 5 {
		mfaCall(t, http.MethodPost, base+"/login/mfa", "", `{"mfa_token":"`+pending.MfaToken+`","code":"000000"}`, http.StatusBadRequest, "MFA_CODE_INVALID", nil)
	}
	mfaCall(t, http.MethodPost, base+"/login/mfa", "", `{"mfa_token":"`+pending.MfaToken+`","code":"`+recovery[0]+`"}`, http.StatusUnauthorized, "MFA_CHALLENGE_INVALID", nil)
	fresh := mfaAdminLogin(t, ts)
	mfaCall(t, http.MethodPost, base+"/login/mfa", "", `{"mfa_token":"`+fresh.MfaToken+`","code":"`+recovery[0]+`"}`, http.StatusTooManyRequests, "", nil)
	// 已登录会话里的管理前验证共用同一个锁定。
	mfaCall(t, http.MethodPost, base+"/me/mfa/verify", token, `{"code":"`+recovery[0]+`"}`, http.StatusTooManyRequests, "", nil)

	// 重置：不能重置自己；别的管理员可以。重置后对方的会话（刷新令牌）被吊销。
	reset := base + "/system/user/" + mfaAdminID + "/mfa/reset"
	mfaCall(t, http.MethodPost, reset, token, `{}`, http.StatusBadRequest, "USER_SELF_OPERATION", nil)
	mfaCall(t, http.MethodPost, reset, "", `{}`, http.StatusUnauthorized, "", nil)
	first := mfaAdminLogin(t, ts) // 仍需第二步
	if !first.MfaRequired {
		t.Fatalf("login before reset = %+v", first)
	}
	actor := testBearer(t, svc.signer, e2eActorID)
	mfaCall(t, http.MethodPost, reset, actor, `{}`, http.StatusOK, "", nil)
	mfaCall(t, http.MethodPost, base+"/login/mfa", "", `{"mfa_token":"`+first.MfaToken+`","code":"`+recovery[0]+`"}`, http.StatusUnauthorized, "MFA_CHALLENGE_INVALID", nil)
	after := mfaAdminLogin(t, ts)
	if after.MfaRequired || after.AccessToken == "" || after.User.MfaEnabled {
		t.Fatalf("login after reset = %+v", after)
	}
	mfaCall(t, http.MethodPost, base+"/system/user/018f3e1a-0d00-7000-8000-00000000dead/mfa/reset", actor, `{}`, http.StatusNotFound, "", nil)
}

// security.mfa.require=all：没有开启二次验证的账号能登录，但只有「当前登录者 / 改密 / 登出 / 二次验证自助」可用，
// 其余 403 MFA_ENROLLMENT_REQUIRED；开启后同一个访问令牌的下一个请求即放行。admin 档只约束超级管理员。
func TestHTTPServer_MfaEnrollmentRequired(t *testing.T) {
	t.Parallel()
	ts, _, _ := newMfaServer(t, "all")
	base := ts.URL + "/api/v1"
	const listUsers = "/system/user?page=1&page_size=10"
	token := mfaAdminLogin(t, ts).AccessToken

	for _, c := range []struct{ method, path, body string }{
		{http.MethodGet, listUsers, ""},
		{http.MethodGet, "/system/role?page=1&page_size=10", ""},
		{http.MethodPost, "/system/role", `{"name":"x","code":"xx_role"}`},
	} {
		mfaCall(t, c.method, base+c.path, token, c.body, http.StatusForbidden, "MFA_ENROLLMENT_REQUIRED", nil)
	}
	mfaCall(t, http.MethodGet, base+"/me", token, "", http.StatusOK, "", nil)
	var status mfaStatusJSON
	mfaCall(t, http.MethodGet, base+"/me/mfa", token, "", http.StatusOK, "", &status)
	if status.Enabled {
		t.Fatalf("status = %+v", status)
	}
	mfaEnableTotp(t, ts, token, "")
	mfaCall(t, http.MethodGet, base+listUsers, token, "", http.StatusOK, "", nil)

	// admin 档：普通账号不受约束，超级管理员受约束。
	ts2, svc2, _ := newMfaServer(t, "admin")
	plain := &biz.User{ID: "018f3e1a-0d00-7000-8000-0000000000bb", Username: "plain", Nickname: "plain", Status: biz.StatusEnabled}
	if err := svc2.store.CreateUser(context.Background(), plain); err != nil {
		t.Fatalf("seed plain user: %v", err)
	}
	mfaCall(t, http.MethodGet, ts2.URL+"/api/v1/me", testBearer(t, svc2.signer, plain.ID), "", http.StatusOK, "", nil)
	mfaCall(t, http.MethodGet, ts2.URL+"/api/v1"+listUsers, mfaAdminLogin(t, ts2).AccessToken, "", http.StatusForbidden, "MFA_ENROLLMENT_REQUIRED", nil)
}
