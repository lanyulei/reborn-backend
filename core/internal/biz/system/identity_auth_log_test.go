package biz

import (
	"context"
	stderrors "errors"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/go-kratos/kratos/v3/errors"
)

// 三方登录用例的最小桩：一个启用的 OIDC 身份源、内存里的 state 与绑定、可注入结果的网关。
type externalAuthStub struct {
	provider    *IdentityProvider
	states      map[string]*AuthState
	identities  map[string]*UserIdentity // subject → 绑定
	profile     *ExternalProfile
	exchangeErr error
}

func (s *externalAuthStub) ListProviders(context.Context, bool) ([]*IdentityProvider, error) {
	return []*IdentityProvider{s.provider}, nil
}

func (s *externalAuthStub) GetProvider(_ context.Context, id string) (*IdentityProvider, error) {
	if id != s.provider.ID {
		return nil, ErrIdentityProviderNotFound
	}
	return s.provider, nil
}

func (s *externalAuthStub) GetProviderByCode(context.Context, string) (*IdentityProvider, error) {
	return s.provider, nil
}
func (s *externalAuthStub) CreateProvider(context.Context, *IdentityProvider) error { return nil }
func (s *externalAuthStub) UpdateProvider(context.Context, *IdentityProvider) error { return nil }
func (s *externalAuthStub) SetProviderEnabled(context.Context, string, bool) error  { return nil }
func (s *externalAuthStub) DeleteProvider(context.Context, string) error            { return nil }

func (s *externalAuthStub) FindIdentity(_ context.Context, _, subject string) (*UserIdentity, error) {
	if it, ok := s.identities[subject]; ok {
		return it, nil
	}
	return nil, ErrUserIdentityNotFound
}

func (s *externalAuthStub) ListUserIdentities(context.Context, string) ([]*UserIdentity, error) {
	return nil, nil
}

func (s *externalAuthStub) CreateIdentity(_ context.Context, it *UserIdentity) error {
	s.identities[it.Subject] = it
	return nil
}
func (s *externalAuthStub) TouchIdentity(context.Context, string, string, bool) error { return nil }
func (s *externalAuthStub) DeleteIdentity(_ context.Context, id string) error {
	for subject, it := range s.identities {
		if it.ID == id {
			delete(s.identities, subject)
		}
	}
	return nil
}
func (s *externalAuthStub) DeleteUserIdentity(context.Context, string, string) error { return nil }

func (s *externalAuthStub) SaveState(_ context.Context, st *AuthState) error {
	s.states[string(st.Hash)] = st
	return nil
}

func (s *externalAuthStub) ConsumeState(_ context.Context, hash []byte) (*AuthState, error) {
	st, ok := s.states[string(hash)]
	if !ok {
		return nil, ErrAuthStateNotFound
	}
	delete(s.states, string(hash))
	return st, nil
}

func (s *externalAuthStub) AuthURL(context.Context, *IdentityProvider, string, AuthURLInput) (string, error) {
	return "https://idp.example.test/authorize", nil
}

func (s *externalAuthStub) Exchange(context.Context, *IdentityProvider, string, ExchangeInput) (*ExternalProfile, error) {
	return s.profile, s.exchangeErr
}

func (s *externalAuthStub) PasswordAuth(context.Context, *IdentityProvider, string, string, string) (*ExternalProfile, error) {
	return nil, ErrInvalidCredentials
}

func (s *externalAuthStub) Open([]byte) (string, error) { return "client-secret", nil }
func (s *externalAuthStub) Enabled() bool               { return true }

func newExternalAuthUsecase(t *testing.T) (*ExternalAuthUsecase, *externalAuthStub, *userStoreStub, *loginLogStub) {
	t.Helper()
	auth, users, _, logs := newAuthUsecase(t)
	stub := &externalAuthStub{
		provider:   &IdentityProvider{ID: "idp-1", Code: "corp", Type: IdentityTypeOIDC, Enabled: true, Secret: []byte("sealed")},
		states:     map[string]*AuthState{},
		identities: map[string]*UserIdentity{},
		profile:    &ExternalProfile{Subject: "sub-1", Username: "ext-alice", Email: "alice@example.test"},
	}
	uc, err := NewExternalAuthUsecase(&ExternalAuthDeps{
		Providers: stub, Identities: stub, States: stub, Gateway: stub, Opener: stub,
		Auth: auth, Users: users, UserWriter: users, Roles: users, Hasher: testHasher(t),
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewExternalAuthUsecase() error = %v", err)
	}
	return uc, stub, users, logs
}

// startExternal 发起一次跳转授权，返回 state 原文。
func startExternal(t *testing.T, uc *ExternalAuthUsecase, bindUserID string) string {
	t.Helper()
	_, state, err := uc.Start(context.Background(), "corp", "https://app.example.test/user/login/callback", bindUserID, "ua")
	if err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	return state
}

// 三方登录没有完成（state 无效 / 拿绑定用的 state 来登录 / 身份源拒绝授权码 / 身份不可用）各落一条
// LoginResultExternalFailed：只有来源与结果，没有登录名与用户 ID，state 与授权码不进日志；对外错误不变。
func TestExternalAuth_FailedCallbackRecorded(t *testing.T) {
	t.Parallel()
	const code = "authorization-code-secret"
	cases := []struct {
		name  string
		setup func(t *testing.T, uc *ExternalAuthUsecase, stub *externalAuthStub) (state string)
	}{
		{"unknown state", func(*testing.T, *ExternalAuthUsecase, *externalAuthStub) string { return "forged-state" }},
		{"bind state used to sign in", func(t *testing.T, uc *ExternalAuthUsecase, _ *externalAuthStub) string {
			return startExternal(t, uc, "user-someone")
		}},
		{"provider rejects the code", func(t *testing.T, uc *ExternalAuthUsecase, stub *externalAuthStub) string {
			stub.exchangeErr = stderrors.New("invalid_grant: raw provider response")
			return startExternal(t, uc, "")
		}},
		{"profile without subject", func(t *testing.T, uc *ExternalAuthUsecase, stub *externalAuthStub) string {
			stub.profile = &ExternalProfile{Username: "ext-alice"}
			return startExternal(t, uc, "")
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			uc, stub, _, logs := newExternalAuthUsecase(t)
			state := tc.setup(t, uc, stub)
			_, _, err := uc.Complete(context.Background(), state, code, "10.0.0.9", "ua")
			if !errors.Is(err, ErrExternalAuthFailed) {
				t.Fatalf("Complete() error = %v, want ErrExternalAuthFailed", err)
			}
			if len(logs.entries) != 1 {
				t.Fatalf("login log entries = %d, want 1", len(logs.entries))
			}
			e := logs.entries[0]
			if e.Result != LoginResultExternalFailed || e.Username != "" || e.UserID != "" || e.IP != "10.0.0.9" || e.UserAgent != "ua" {
				t.Fatalf("login log entry = %+v", e)
			}
			for _, field := range []string{e.Username, e.UserID, e.IP, e.UserAgent} {
				if strings.Contains(field, code) || strings.Contains(field, state) || strings.Contains(field, "invalid_grant") {
					t.Fatalf("login log entry leaks the code / state / provider response: %+v", e)
				}
			}
		})
	}
}

// 外部账号验证通过但没有对应的本地用户（未绑定且身份源不自动建号）：落一条 LoginResultUserNotFound，登录名是
// 外部账号的登录名，不带用户 ID、不带外部唯一标识；对外仍是 ErrExternalAccountUnbound。
func TestExternalAuth_UnboundRecorded(t *testing.T) {
	t.Parallel()
	uc, _, _, logs := newExternalAuthUsecase(t)
	_, _, err := uc.Complete(context.Background(), startExternal(t, uc, ""), "code", "10.0.0.9", "ua")
	if !errors.Is(err, ErrExternalAccountUnbound) {
		t.Fatalf("Complete() error = %v, want ErrExternalAccountUnbound", err)
	}
	if len(logs.entries) != 1 {
		t.Fatalf("login log entries = %d, want 1", len(logs.entries))
	}
	e := logs.entries[0]
	if e.Result != LoginResultUserNotFound || e.Username != "ext-alice" || e.UserID != "" || e.IP != "10.0.0.9" || e.UserAgent != "ua" {
		t.Fatalf("login log entry = %+v", e)
	}
}

// 绑定指向的本地用户已被删除：按未绑定处理，同样落一条 LoginResultUserNotFound。
func TestExternalAuth_BoundUserDeletedRecorded(t *testing.T) {
	t.Parallel()
	uc, stub, _, logs := newExternalAuthUsecase(t)
	stub.identities["sub-1"] = &UserIdentity{ID: "identity-1", UserID: "user-gone", ProviderID: "idp-1", Subject: "sub-1"}
	_, _, err := uc.Complete(context.Background(), startExternal(t, uc, ""), "code", "10.0.0.9", "ua")
	if !errors.Is(err, ErrExternalAccountUnbound) {
		t.Fatalf("Complete() error = %v, want ErrExternalAccountUnbound", err)
	}
	if len(logs.entries) != 1 || logs.entries[0].Result != LoginResultUserNotFound || logs.entries[0].Username != "ext-alice" {
		t.Fatalf("login log entries = %+v", logs.entries)
	}
}

// 成功的三方登录照旧只落一条成功记录；已登录用户的绑定回调失败不是登录尝试，不落登录日志。
func TestExternalAuth_SuccessAndBindNotAffected(t *testing.T) {
	t.Parallel()
	uc, stub, users, logs := newExternalAuthUsecase(t)
	alice := seedLoginUser(t, users, "alice", StatusEnabled)
	stub.identities["sub-1"] = &UserIdentity{ID: "identity-1", UserID: alice.ID, ProviderID: "idp-1", Subject: "sub-1"}
	u, pair, err := uc.Complete(context.Background(), startExternal(t, uc, ""), "code", "10.0.0.9", "ua")
	if err != nil || u.ID != alice.ID || pair.AccessToken == "" {
		t.Fatalf("Complete() = %+v, %+v, %v", u, pair, err)
	}
	if len(logs.entries) != 1 || logs.entries[0].Result != LoginResultSuccess || logs.entries[0].UserID != alice.ID {
		t.Fatalf("login log entries = %+v", logs.entries)
	}
	if err := uc.CompleteBind(context.Background(), alice.ID, "forged-state", "code"); !errors.Is(err, ErrExternalAuthFailed) {
		t.Fatalf("CompleteBind() error = %v, want ErrExternalAuthFailed", err)
	}
	if len(logs.entries) != 1 {
		t.Fatalf("bind failure wrote a login log: %+v", logs.entries)
	}
}
