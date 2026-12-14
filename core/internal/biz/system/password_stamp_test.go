package biz

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/go-kratos/kratos/v3/errors"
)

// stampingUsers 对齐 data 层：按 ID 的读路径回填口令指纹、不带口令哈希。
type stampingUsers struct{ *userStoreStub }

func (s stampingUsers) GetUser(ctx context.Context, id string) (*User, error) {
	u, err := s.userStoreStub.GetUser(ctx, id)
	if err != nil {
		return nil, err
	}
	cp := *u
	cp.PasswordStamp, cp.Password = PasswordStamp(u.Password), ""
	return &cp, nil
}

// 访问令牌绑定签发时的口令指纹：管理员重置 / 本人修改密码后，此前签发的访问令牌（登录签发的与刷新换发的）立即
// 判为失效，旧刷新令牌也换不出新令牌；改密后重新登录拿到的令牌有效；别的用户不受影响。
func TestPasswordChangeInvalidatesAccessTokens(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	stub := newUserStoreStub()
	users := stampingUsers{stub}
	refresh := newRefreshStoreStub()
	signer := newDefaultSigner(t)
	auth, err := NewAuthUsecase(AuthDeps{
		UserReader: users, Roles: stub, RefreshReader: refresh, RefreshWriter: refresh,
		Hasher: testHasher(t), Signer: signer, LoginLogWriter: &loginLogStub{}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewAuthUsecase() error = %v", err)
	}
	userUC := NewUserUsecase(UserDeps{Reader: users, Writer: stub, Roles: stub, RoleReader: stub, Hasher: testHasher(t), Tokens: refresh})
	authz := NewAuthzUsecase(users, stub, stub, nil)
	alice := seedLoginUser(t, stub, "alice", StatusEnabled)
	bob := seedLoginUser(t, stub, "bob", StatusEnabled)

	login := func(username, password string) *TokenPair {
		t.Helper()
		_, pair, err := auth.Login(ctx, username, password, "10.0.0.1", "ua")
		if err != nil {
			t.Fatalf("Login(%s) error = %v", username, err)
		}
		return pair
	}
	changed := func(userID, access string) bool {
		t.Helper()
		claims, err := signer.ParseAccess(access)
		if err != nil {
			t.Fatalf("ParseAccess() error = %v", err)
		}
		if claims.PasswordStamp == "" {
			t.Fatal("access token carries no password stamp")
		}
		got, err := authz.PasswordChanged(ctx, userID, claims.PasswordStamp)
		if err != nil {
			t.Fatalf("PasswordChanged() error = %v", err)
		}
		return got
	}

	first := login("alice", "plain-secret")
	rotated, err := auth.Refresh(ctx, first.RefreshToken)
	if err != nil {
		t.Fatalf("Refresh() error = %v", err)
	}
	bobPair := login("bob", "plain-secret")
	if changed(alice.ID, first.AccessToken) || changed(alice.ID, rotated.AccessToken) || changed(bob.ID, bobPair.AccessToken) {
		t.Fatal("fresh access tokens reported as invalidated")
	}

	// 管理员重置：登录签发的与刷新换发的旧访问令牌都失效，旧刷新令牌换不出新的。
	if err := userUC.ResetPassword(ctx, alice.ID, "reset-secret-1"); err != nil {
		t.Fatalf("ResetPassword() error = %v", err)
	}
	if !changed(alice.ID, first.AccessToken) || !changed(alice.ID, rotated.AccessToken) {
		t.Fatal("access tokens issued before the reset are still accepted")
	}
	if _, err := auth.Refresh(ctx, rotated.RefreshToken); !errors.Is(err, ErrTokenInvalid) {
		t.Fatalf("Refresh() with a pre-reset refresh token error = %v, want ErrTokenInvalid", err)
	}
	if changed(bob.ID, bobPair.AccessToken) {
		t.Fatal("another user's access token was invalidated")
	}
	second := login("alice", "reset-secret-1")
	if changed(alice.ID, second.AccessToken) {
		t.Fatal("access token issued after the reset is rejected")
	}

	// 本人修改：同样立即失效（哪怕新密码与旧密码相同，盐重取、指纹也变）。
	if err := userUC.ChangeMyPassword(ctx, alice.ID, "reset-secret-1", "reset-secret-1"); err != nil {
		t.Fatalf("ChangeMyPassword() error = %v", err)
	}
	if !changed(alice.ID, second.AccessToken) {
		t.Fatal("access token issued before the password change is still accepted")
	}
	if _, err := auth.Refresh(ctx, second.RefreshToken); !errors.Is(err, ErrTokenInvalid) {
		t.Fatalf("Refresh() with a pre-change refresh token error = %v, want ErrTokenInvalid", err)
	}
	if third := login("alice", "reset-secret-1"); changed(alice.ID, third.AccessToken) {
		t.Fatal("access token issued after the password change is rejected")
	}
	if changed(bob.ID, bobPair.AccessToken) {
		t.Fatal("another user's access token was invalidated")
	}

	// 委托令牌（助手会话 / Agent 运行回环用）与用户令牌同一口径：带签发时的口令指纹，口令改写后立即失效。
	current, err := users.GetUser(ctx, alice.ID)
	if err != nil {
		t.Fatalf("GetUser() error = %v", err)
	}
	delegated, err := signer.SignDelegated(alice.ID, "alice", current.PasswordStamp, "018f3e1a-7b1c-7cc1-9d2a-3f5e7a9b0c01", time.Now(), 5*time.Minute)
	if err != nil {
		t.Fatalf("SignDelegated() error = %v", err)
	}
	if dc, err := signer.ParseAccess(delegated); err != nil || !dc.Delegated() || dc.PasswordStamp != current.PasswordStamp {
		t.Fatalf("delegated claims = %+v, err = %v: must carry the password stamp", dc, err)
	}
	if changed(alice.ID, delegated) {
		t.Fatal("fresh delegated token reported as invalidated")
	}
	if err := userUC.ResetPassword(ctx, alice.ID, "reset-secret-2"); err != nil {
		t.Fatalf("ResetPassword() error = %v", err)
	}
	if !changed(alice.ID, delegated) {
		t.Fatal("delegated token issued before the reset is still accepted")
	}
}

// 不带口令指纹的令牌（委托令牌、升级前签发的）不比对；用户不存在交给后续判定；读库失败 fail closed。
func TestAuthzUsecase_PasswordChangedEdges(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	stub := newUserStoreStub()
	alice := seedLoginUser(t, stub, "alice", StatusEnabled)
	authz := NewAuthzUsecase(stampingUsers{stub}, stub, stub, nil)
	if got, err := authz.PasswordChanged(ctx, alice.ID, ""); got || err != nil {
		t.Fatalf("PasswordChanged(no stamp) = %v, %v", got, err)
	}
	if got, err := authz.PasswordChanged(ctx, "user-missing", "stamp"); got || err != nil {
		t.Fatalf("PasswordChanged(missing user) = %v, %v", got, err)
	}
	// 读路径没有回填指纹（不应出现）时按不一致处理，不放行。
	if got, err := NewAuthzUsecase(stub, stub, stub, nil).PasswordChanged(ctx, alice.ID, PasswordStamp(alice.Password)); !got || err != nil {
		t.Fatalf("PasswordChanged(reader without stamp) = %v, %v", got, err)
	}
	if _, err := NewAuthzUsecase(&failingUserReader{}, stub, stub, nil).PasswordChanged(ctx, alice.ID, "stamp"); err == nil {
		t.Fatal("PasswordChanged() with a failing store returned no error")
	}
}
