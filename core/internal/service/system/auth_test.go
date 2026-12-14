package service

import (
	"context"
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	v1 "github.com/lanyulei/reborn/backend/core/api/system/v1"
	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/core/internal/testfake"

	jwtx "github.com/go-kratos/kratos/contrib/middleware/jwt/v3"
	"github.com/go-kratos/kratos/v3/errors"
	"github.com/golang-jwt/jwt/v5"
)

// newAuthService 构造真实用例链 + 内存仓储的 AuthService 与配套用例；
// authorizer 一并返回供测试走真实授权链（PermissionUsecase.Replace 后
// 快照即时刷新）。
func newAuthService(t *testing.T) (*AuthService, *biz.AuthUsecase, *testfake.Store, *biz.Authorizer) {
	t.Helper()
	store := testfake.NewStore()
	hasher, err := testfake.NewHasher()
	if err != nil {
		t.Fatalf("testfake.NewHasher() error = %v", err)
	}
	signer, err := testfake.NewSigner()
	if err != nil {
		t.Fatalf("testfake.NewSigner() error = %v", err)
	}
	uc, err := biz.NewAuthUsecase(biz.AuthDeps{
		UserReader:     store,
		Roles:          store,
		RefreshReader:  store,
		RefreshWriter:  store,
		Hasher:         hasher,
		Signer:         signer,
		LoginLogWriter: store,
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("biz.NewAuthUsecase() error = %v", err)
	}
	authorizer, err := testfake.NewAuthorizer(store, time.Minute)
	if err != nil {
		t.Fatalf("testfake.NewAuthorizer() error = %v", err)
	}
	authz := biz.NewAuthzUsecase(store, store, store, authorizer)
	files, _, _, err := testfake.NewFileUsecase(nil)
	if err != nil {
		t.Fatalf("testfake.NewFileUsecase() error = %v", err)
	}
	users := biz.NewUserUsecase(biz.UserDeps{Reader: store, Writer: store, Roles: store, RoleReader: store, Hasher: hasher, Tokens: store})
	return NewAuthService(uc, authz, biz.NewAvatarUsecase(store, store, files, testfake.NewAvatarStore()), users), uc, store, authorizer
}

// seedAuthUser 预置可登录用户（真实 Argon2id 哈希）。
func seedAuthUser(t *testing.T, store *testfake.Store, username string) *biz.User {
	t.Helper()
	hasher, err := testfake.NewHasher()
	if err != nil {
		t.Fatalf("testfake.NewHasher() error = %v", err)
	}
	hash, err := hasher.Hash("plain-secret")
	if err != nil {
		t.Fatalf("hash seed password: %v", err)
	}
	u := &biz.User{ID: "user-" + username, Username: username, Password: hash, Nickname: username, Status: biz.StatusEnabled}
	if err := store.CreateUser(context.Background(), u); err != nil {
		t.Fatalf("seed user %s: %v", username, err)
	}
	return u
}

// claimsContext 模拟鉴权中间件注入后的请求 ctx。
func claimsContext(userID string) context.Context {
	return jwtx.NewContext(context.Background(), &biz.AccessClaims{
		RegisteredClaims: jwt.RegisteredClaims{Subject: userID},
	})
}

func TestAuthService_Login(t *testing.T) {
	t.Parallel()
	svc, _, store, _ := newAuthService(t)
	seedAuthUser(t, store, "alice")
	ctx := context.Background()

	resp, err := svc.Login(ctx, &v1.LoginRequest{Username: "alice", Password: "plain-secret"})
	if err != nil {
		t.Fatalf("Login() error = %v", err)
	}
	if resp.GetAccessToken() == "" || resp.GetRefreshToken() == "" || resp.GetExpiresIn() != 900 {
		t.Fatalf("Login() tokens = (%q, %q, %d), want non-empty and 15m", resp.GetAccessToken(), resp.GetRefreshToken(), resp.GetExpiresIn())
	}
	if resp.GetUser().GetUsername() != "alice" || resp.GetUser().GetId() == "" {
		t.Fatalf("Login() user = %+v", resp.GetUser())
	}

	if _, err := svc.Login(ctx, &v1.LoginRequest{Username: "alice", Password: "wrong-password"}); !errors.Is(err, biz.ErrInvalidCredentials) {
		t.Fatalf("Login(wrong password) error = %v, want ErrInvalidCredentials", err)
	}
	if _, err := svc.Login(ctx, &v1.LoginRequest{Username: "nobody", Password: "plain-secret"}); !errors.Is(err, biz.ErrInvalidCredentials) {
		t.Fatalf("Login(unknown user) error = %v, want ErrInvalidCredentials", err)
	}

	// 登录审计：三次尝试各落一条，成功/密码错误回填 user id，用户不存在为空。
	logs, total, err := store.ListLoginLogs(ctx, biz.LoginLogFilter{}, 1, 10)
	if err != nil {
		t.Fatalf("ListLoginLogs() error = %v", err)
	}
	if total != 3 || len(logs) != 3 {
		t.Fatalf("ListLoginLogs() = (%d total, %d items), want (3, 3)", total, len(logs))
	}
	byResult := map[int32]biz.LoginLog{}
	for _, l := range logs {
		byResult[l.Result] = *l
	}
	for _, want := range []struct {
		result  int32
		wantUID bool
	}{
		{biz.LoginResultSuccess, true},
		{biz.LoginResultWrongPassword, true},
		{biz.LoginResultUserNotFound, false},
	} {
		l, ok := byResult[want.result]
		if !ok {
			t.Fatalf("login log result %d missing, got %v", want.result, byResult)
		}
		if want.wantUID && l.UserID == "" {
			t.Errorf("login log result %d: user id empty, want backfilled", want.result)
		}
		if !want.wantUID && l.UserID != "" {
			t.Errorf("login log result %d: user id = %q, want empty", want.result, l.UserID)
		}
	}
}

func TestAuthService_RefreshToken(t *testing.T) {
	t.Parallel()
	svc, uc, store, _ := newAuthService(t)
	seedAuthUser(t, store, "alice")
	ctx := context.Background()
	_, pair, err := uc.Login(ctx, "alice", "plain-secret", "", "")
	if err != nil {
		t.Fatalf("Login() error = %v", err)
	}

	resp, err := svc.RefreshToken(ctx, &v1.RefreshTokenRequest{RefreshToken: pair.RefreshToken})
	if err != nil {
		t.Fatalf("RefreshToken() error = %v", err)
	}
	if resp.GetAccessToken() == "" || resp.GetRefreshToken() == "" || resp.GetExpiresIn() != 900 {
		t.Fatalf("RefreshToken() = (%q, %q, %d)", resp.GetAccessToken(), resp.GetRefreshToken(), resp.GetExpiresIn())
	}

	// 旧令牌已轮换：重放按无效拒绝。
	if _, err := svc.RefreshToken(ctx, &v1.RefreshTokenRequest{RefreshToken: pair.RefreshToken}); !errors.Is(err, biz.ErrTokenInvalid) {
		t.Fatalf("RefreshToken(replay) error = %v, want ErrTokenInvalid", err)
	}
}

// TestAuthService_LogoutClaims 用户身份提取契约：仅接受中间件注入的
// AccessClaims 且 Subject 非空，其余一律按无效令牌拒绝。
func TestAuthService_LogoutClaims(t *testing.T) {
	t.Parallel()
	svc, _, store, _ := newAuthService(t)
	u := seedAuthUser(t, store, "alice")

	if _, err := svc.Logout(claimsContext(u.ID), &v1.LogoutRequest{}); err != nil {
		t.Fatalf("Logout(valid claims) error = %v", err)
	}

	cases := []struct {
		name string
		ctx  context.Context
	}{
		{"no claims", context.Background()},
		{"wrong claims type", jwtx.NewContext(context.Background(), &jwt.RegisteredClaims{Subject: u.ID})},
		{"empty subject", claimsContext("")},
	}
	for _, tc := range cases {
		if _, err := svc.Logout(tc.ctx, &v1.LogoutRequest{}); !errors.Is(err, biz.ErrTokenInvalid) {
			t.Errorf("%s: Logout() error = %v, want ErrTokenInvalid", tc.name, err)
		}
	}
}

func TestAuthService_GetLoginProfile(t *testing.T) {
	t.Parallel()
	svc, _, store, _ := newAuthService(t)
	u := seedAuthUser(t, store, "alice")
	role := &biz.Role{ID: "role-admin", Code: "admin", Name: "管理员", Status: biz.RoleStatusEnabled}
	if err := store.CreateRole(context.Background(), role); err != nil {
		t.Fatalf("seed role: %v", err)
	}
	if err := store.BindUserRoles(context.Background(), u.ID, []string{role.ID}); err != nil {
		t.Fatalf("bind role: %v", err)
	}

	resp, err := svc.GetLoginProfile(claimsContext(u.ID), &v1.GetLoginProfileRequest{})
	if err != nil {
		t.Fatalf("GetLoginProfile() error = %v", err)
	}
	if resp.GetUser().GetId() != u.ID || resp.GetUser().GetUsername() != "alice" {
		t.Fatalf("GetLoginProfile() user = %+v", resp.GetUser())
	}
	if len(resp.GetRoles()) != 1 || resp.GetRoles()[0].GetCode() != "admin" {
		t.Fatalf("GetLoginProfile() roles = %+v", resp.GetRoles())
	}

	// claims 缺失与用户不存在分别按无效令牌/404 拒绝。
	if _, err := svc.GetLoginProfile(context.Background(), &v1.GetLoginProfileRequest{}); !errors.Is(err, biz.ErrTokenInvalid) {
		t.Fatalf("GetLoginProfile(no claims) error = %v, want ErrTokenInvalid", err)
	}
	if _, err := svc.GetLoginProfile(claimsContext("user-missing"), &v1.GetLoginProfileRequest{}); !errors.Is(err, biz.ErrUserNotFound) {
		t.Fatalf("GetLoginProfile(missing user) error = %v, want ErrUserNotFound", err)
	}
}

// TestAuthService_GetLoginProfileGrants permissions/menus/elements 出参契约：
// 走真实授权链（PermissionUsecase.SetGrants 提交后快照即时刷新），普通用户
// permissions 返回级联物化后的操作 code 并集（字典序），menus/elements 返回
// 直接授权并集；is_admin 超管三者均为空（前端按 is_admin 放行）。
func TestAuthService_GetLoginProfileGrants(t *testing.T) {
	t.Parallel()
	svc, _, store, authorizer := newAuthService(t)
	u := seedAuthUser(t, store, "alice")
	role := &biz.Role{ID: "role-ops", Code: "ops", Name: "运维", Status: biz.RoleStatusEnabled}
	if err := store.CreateRole(context.Background(), role); err != nil {
		t.Fatalf("seed role: %v", err)
	}
	if err := store.BindUserRoles(context.Background(), u.ID, []string{role.ID}); err != nil {
		t.Fatalf("bind role: %v", err)
	}
	grants := biz.GrantSet{
		Menus:    []string{"system.user"},
		Elements: []string{"system.role.grant"},
		Apis:     []string{biz.OperationCode("/system.v1.RoleService/ListRoles")},
	}
	permUC := biz.NewPermissionUsecase(store, store, authorizer, biznotify.NewNotificationUsecase(store, nil), testfake.NewTxManager())
	if err := permUC.SetGrants(context.Background(), role.ID, grants, ""); err != nil {
		t.Fatalf("grant permissions: %v", err)
	}

	resp, err := svc.GetLoginProfile(claimsContext(u.ID), &v1.GetLoginProfileRequest{})
	if err != nil {
		t.Fatalf("GetLoginProfile() error = %v", err)
	}
	// 接口权限只来自 apis 直接授权（菜单/元素仅控可见性，不级联）。
	want := slices.Clone(grants.Apis)
	slices.Sort(want)
	if got := resp.GetPermissions(); !slices.Equal(got, want) {
		t.Fatalf("GetLoginProfile() permissions = %v, want %v", got, want)
	}
	if got := resp.GetMenus(); !slices.Equal(got, grants.Menus) {
		t.Fatalf("GetLoginProfile() menus = %v, want %v", got, grants.Menus)
	}
	if got := resp.GetElements(); !slices.Equal(got, grants.Elements) {
		t.Fatalf("GetLoginProfile() elements = %v, want %v", got, grants.Elements)
	}

	// is_admin 超管：无需枚举，返回空集合。
	root := seedAuthUser(t, store, "root")
	root.IsAdmin = true
	if err := store.UpdateUser(context.Background(), root.ID, biz.UserUpdate{IsAdmin: &root.IsAdmin}); err != nil {
		t.Fatalf("promote root: %v", err)
	}
	resp, err = svc.GetLoginProfile(claimsContext(root.ID), &v1.GetLoginProfileRequest{})
	if err != nil {
		t.Fatalf("GetLoginProfile(admin) error = %v", err)
	}
	if got := resp.GetPermissions(); len(got) != 0 {
		t.Fatalf("GetLoginProfile(admin) permissions = %v, want empty", got)
	}
	if got := resp.GetMenus(); len(got) != 0 {
		t.Fatalf("GetLoginProfile(admin) menus = %v, want empty", got)
	}
	if got := resp.GetElements(); len(got) != 0 {
		t.Fatalf("GetLoginProfile(admin) elements = %v, want empty", got)
	}
}

// TestParseIP 客户端 IP 解析：合法 v4/v6（含方括号、空白）规范化，非法串
// （超长/伪造/主机名）返回空，不回退原串入库。
func TestParseIP(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		" 10.1.2.3 ":            "10.1.2.3",
		"[2001:db8::1]":         "2001:db8::1",
		"2001:DB8:0:0::1":       "2001:db8::1",
		"evil.example.com":      "",
		"10.1.2.3, 10.0.0.1":    "",
		strings.Repeat("a", 60): "",
		"":                      "",
	}
	for in, want := range cases {
		if got := parseIP(in); got != want {
			t.Errorf("parseIP(%q) = %q, want %q", in, got, want)
		}
	}
}

// TestResolveClientIP 客户端 IP 判定：公网直连忽略 XFF（客户端可伪造）；
// 对端为回环/内网代理时取 XFF 最右段（最近一跳代理追加），最左段不采信。
func TestResolveClientIP(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		remote string
		xff    []string
		want   string
	}{
		{"direct public ignores xff", "203.0.113.9:4711", []string{"1.2.3.4"}, "203.0.113.9"},
		{"no xff", "203.0.113.9:4711", nil, "203.0.113.9"},
		{"loopback proxy single hop", "127.0.0.1:5000", []string{"198.51.100.7"}, "198.51.100.7"},
		{"spoofed leftmost ignored", "10.0.0.2:5000", []string{"1.2.3.4, 198.51.100.7"}, "198.51.100.7"},
		{"multiple headers rightmost", "10.0.0.2:5000", []string{"1.2.3.4", "198.51.100.7"}, "198.51.100.7"},
		{"garbage xff falls back to peer", "127.0.0.1:5000", []string{"not-an-ip"}, "127.0.0.1"},
		{"proxy without xff", "[::1]:5000", nil, "::1"},
		{"unparseable remote", "bogus", []string{"1.2.3.4"}, ""},
	}
	for _, tc := range cases {
		if got := resolveClientIP(tc.remote, tc.xff); got != tc.want {
			t.Errorf("%s: resolveClientIP() = %q, want %q", tc.name, got, tc.want)
		}
	}
}

// 改用对象存储之前上传的头像（旧位置上的文件）：照常读到并在首次读取时导入；之后的上传以
// 新文件为准。导入不会盖掉已有的新头像。
func TestAvatarUsecase_LegacyAvatar(t *testing.T) {
	t.Parallel()
	store := testfake.NewStore()
	files, _, _, err := testfake.NewFileUsecase(nil)
	if err != nil {
		t.Fatalf("testfake.NewFileUsecase() error = %v", err)
	}
	legacy := testfake.NewAvatarStore()
	uc := biz.NewAvatarUsecase(store, store, files, legacy)
	ctx := context.Background()
	u := &biz.User{ID: "018f3e1a-0000-7000-8000-0000000000ab", Username: "legacy_avatar", Status: biz.StatusEnabled}
	if err := store.CreateUser(ctx, u); err != nil {
		t.Fatalf("seed user: %v", err)
	}
	if _, _, err := uc.Get(ctx, u.ID, ""); !errors.Is(err, biz.ErrAvatarNotFound) {
		t.Fatalf("Get(no avatar) error = %v, want ErrAvatarNotFound", err)
	}
	newPNG := []byte("\x89PNG\r\n\x1a\nnew-avatar")
	legacy.SetLegacyAvatar(u.ID, []byte("old-webp"), "image/webp")
	for range 2 {
		if data, mime, err := uc.Get(ctx, u.ID, ""); err != nil || mime != "image/webp" || string(data) != "old-webp" {
			t.Fatalf("Get(legacy) = %q, %q, %v", data, mime, err)
		}
	}
	// 已导入：旧位置上的文件变了也不影响读取。
	legacy.SetLegacyAvatar(u.ID, []byte("changed-on-disk"), "image/png")
	if data, _, err := uc.Get(ctx, u.ID, ""); err != nil || string(data) != "old-webp" {
		t.Fatalf("Get(after import) = %q, %v; want the imported copy", data, err)
	}
	url, err := uc.Upload(ctx, u.ID, newPNG)
	if err != nil || url != biz.AvatarURL(u.ID, biz.LogoVersion(newPNG)) {
		t.Fatalf("Upload() = %q, %v", url, err)
	}
	if data, mime, err := uc.Get(ctx, u.ID, ""); err != nil || mime != "image/png" || string(data) != string(newPNG) {
		t.Fatalf("Get(after upload) = %q, %q, %v", data, mime, err)
	}
	// 类型按内容判定：不是允许的图片即拒绝，原头像不动。
	for name, data := range map[string][]byte{"html": []byte("<html><script>1</script></html>"), "svg": []byte("<svg/>"), "text": []byte("hello")} {
		if _, err := uc.Upload(ctx, u.ID, data); !errors.Is(err, biz.ErrImageTypeInvalid) {
			t.Errorf("Upload(%s) error = %v, want ErrImageTypeInvalid", name, err)
		}
	}
	if data, _, err := uc.Get(ctx, u.ID, ""); err != nil || string(data) != string(newPNG) {
		t.Fatalf("rejected uploads must not replace the avatar: %q, %v", data, err)
	}
	if got, err := store.GetUser(ctx, u.ID); err != nil || got.Avatar != url {
		t.Fatalf("user avatar url = %q, %v; want %q", got.Avatar, err, url)
	}
}

// 自助修改密码：现密码错误拒绝且旧密码仍可登录；改成后旧密码失效、新密码可登录；无身份拒绝。
func TestAuthService_ChangeMyPassword(t *testing.T) {
	t.Parallel()
	svc, _, store, _ := newAuthService(t)
	u := seedAuthUser(t, store, "alice")
	ctx, bg := claimsContext(u.ID), context.Background()

	if _, err := svc.ChangeMyPassword(ctx, &v1.ChangeMyPasswordRequest{OldPassword: "wrong-secret", NewPassword: "new-secret-123"}); !errors.Is(err, biz.ErrPasswordMismatch) {
		t.Fatalf("ChangeMyPassword(wrong current) error = %v, want ErrPasswordMismatch", err)
	}
	if _, err := svc.Login(bg, &v1.LoginRequest{Username: "alice", Password: "plain-secret"}); err != nil {
		t.Fatalf("old password must still work after a rejected change: %v", err)
	}
	if _, err := svc.ChangeMyPassword(ctx, &v1.ChangeMyPasswordRequest{OldPassword: "plain-secret", NewPassword: "new-secret-123"}); err != nil {
		t.Fatalf("ChangeMyPassword() error = %v", err)
	}
	if _, err := svc.Login(bg, &v1.LoginRequest{Username: "alice", Password: "plain-secret"}); !errors.Is(err, biz.ErrInvalidCredentials) {
		t.Fatalf("Login(old password) error = %v, want ErrInvalidCredentials", err)
	}
	if _, err := svc.Login(bg, &v1.LoginRequest{Username: "alice", Password: "new-secret-123"}); err != nil {
		t.Fatalf("Login(new password) error = %v", err)
	}
	if _, err := svc.ChangeMyPassword(bg, &v1.ChangeMyPasswordRequest{OldPassword: "new-secret-123", NewPassword: "another-secret-1"}); !errors.Is(err, biz.ErrTokenInvalid) {
		t.Fatalf("ChangeMyPassword(no identity) error = %v, want ErrTokenInvalid", err)
	}
}

// TestAuthService_PasswordChangeRequired 内置超管的口令仍是迁移预置的初始口令时，登录应答与当前登录者
// 信息都带出 password_change_required（纯提示：登录照常成功）；改密后两处都不再带出。
func TestAuthService_PasswordChangeRequired(t *testing.T) {
	t.Parallel()
	svc, _, store, _ := newAuthService(t)
	ctx := context.Background()
	admin := &biz.User{ID: "user-admin", Username: "admin", Password: biz.PresetAdminPasswordHash, IsAdmin: true, Status: biz.StatusEnabled}
	if err := store.CreateUser(ctx, admin); err != nil {
		t.Fatalf("seed preset admin: %v", err)
	}
	alice := seedAuthUser(t, store, "alice")
	const preset = "Admin123!" // 迁移 0001 注释里写明的种子口令（公开数据，不是任何环境的凭据）

	login, err := svc.Login(ctx, &v1.LoginRequest{Username: "admin", Password: preset})
	if err != nil || login.GetAccessToken() == "" || !login.GetPasswordChangeRequired() {
		t.Fatalf("Login(preset password) = (required=%v, %v), want a successful login carrying the hint", login.GetPasswordChangeRequired(), err)
	}
	profile, err := svc.GetLoginProfile(claimsContext(admin.ID), &v1.GetLoginProfileRequest{})
	if err != nil || !profile.GetPasswordChangeRequired() {
		t.Fatalf("GetLoginProfile(preset password) = (required=%v, %v), want the hint", profile.GetPasswordChangeRequired(), err)
	}
	// 普通用户不带。
	if login, err := svc.Login(ctx, &v1.LoginRequest{Username: "alice", Password: "plain-secret"}); err != nil || login.GetPasswordChangeRequired() {
		t.Fatalf("Login(ordinary user) = (required=%v, %v), want no hint", login.GetPasswordChangeRequired(), err)
	}
	if profile, err := svc.GetLoginProfile(claimsContext(alice.ID), &v1.GetLoginProfileRequest{}); err != nil || profile.GetPasswordChangeRequired() {
		t.Fatalf("GetLoginProfile(ordinary user) = (required=%v, %v), want no hint", profile.GetPasswordChangeRequired(), err)
	}

	// 提示不拦截任何接口：带着提示照常改密；改密后两处都不再带出。
	if _, err := svc.ChangeMyPassword(claimsContext(admin.ID), &v1.ChangeMyPasswordRequest{OldPassword: preset, NewPassword: "N3w-Passw0rd!"}); err != nil {
		t.Fatalf("ChangeMyPassword() error = %v", err)
	}
	login, err = svc.Login(ctx, &v1.LoginRequest{Username: "admin", Password: "N3w-Passw0rd!"})
	if err != nil || login.GetPasswordChangeRequired() {
		t.Fatalf("Login(after change) = (required=%v, %v), want no hint", login.GetPasswordChangeRequired(), err)
	}
	if profile, err := svc.GetLoginProfile(claimsContext(admin.ID), &v1.GetLoginProfileRequest{}); err != nil || profile.GetPasswordChangeRequired() {
		t.Fatalf("GetLoginProfile(after change) = (required=%v, %v), want no hint", profile.GetPasswordChangeRequired(), err)
	}
}
