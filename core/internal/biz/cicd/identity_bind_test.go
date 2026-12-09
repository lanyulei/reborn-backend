package biz

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"
)

type fakeScmSources struct {
	ScmSourceRepo
	items []*ScmSource
}

func (f *fakeScmSources) List(context.Context, string) ([]*ScmSource, error) { return f.items, nil }

func (f *fakeScmSources) Get(_ context.Context, id string) (*ScmSource, error) {
	for _, s := range f.items {
		if s.ID == id {
			return s, nil
		}
	}
	return nil, ErrSCMNotFound
}

type noUserNames struct{}

func (noUserNames) UserNames(context.Context, []string) (map[string]string, error) {
	return map[string]string{}, nil
}

// fakeIdentities 按 data 层的规则实现：登录名已被别人手动绑定时拒绝，改绑时解除自己原先的登录名。
type fakeIdentities struct {
	IdentityRepo
	rows   []*Identity
	states map[string]*IdentityState
	// verified 记下 BindVerified 收到的调用；takenFor 非空时对该登录名返回 ErrIdentityTaken。
	verified []string
	takenFor string
}

func (f *fakeIdentities) SaveState(_ context.Context, st *IdentityState) error {
	if f.states == nil {
		f.states = map[string]*IdentityState{}
	}
	f.states[string(st.Hash)] = st
	return nil
}

func (f *fakeIdentities) ConsumeState(_ context.Context, hash []byte) (*IdentityState, error) {
	st, ok := f.states[string(hash)]
	if !ok {
		return nil, ErrIdentityStateNotFound
	}
	delete(f.states, string(hash))
	return st, nil
}

func (f *fakeIdentities) BindVerified(_ context.Context, sourceID string, account SCMAccount, userID string) (string, error) {
	if account.Login == f.takenFor {
		return "", ErrIdentityTaken
	}
	f.verified = append(f.verified, userID+"|"+sourceID+"|"+account.ID+"|"+account.Login)
	kept := f.rows[:0]
	for _, r := range f.rows {
		if r.SourceID == sourceID && (r.Login == account.Login || (r.UserID == userID && r.Manual)) {
			continue
		}
		kept = append(kept, r)
	}
	f.rows = append(kept, &Identity{SourceID: sourceID, Login: account.Login, UserID: userID, Manual: true, Verified: true, ExternalID: account.ID})
	return "", nil
}

func (f *fakeIdentities) Release(_ context.Context, sourceID, login, _ string) error {
	for i, r := range f.rows {
		if r.SourceID == sourceID && r.Login == login && r.Manual {
			f.rows = append(f.rows[:i], f.rows[i+1:]...)
			return nil
		}
	}
	return ErrIdentityNotFound
}

// fakeOAuth 代码平台的 OAuth：记下收到的参数，按 account / err 应答。
type fakeOAuth struct {
	SCMFactory
	account *SCMAccount
	err     error
	// 最近一次调用收到的参数。
	app                           OAuthApp
	state, challenge, code, verif string
	exchanges                     int
}

func (f *fakeOAuth) OAuthAuthorizeURL(src *ScmSource, app OAuthApp, state, challenge string) (string, error) {
	f.app, f.state, f.challenge = app, state, challenge
	return src.BaseURL + "/oauth/authorize?state=" + state, nil
}

func (f *fakeOAuth) OAuthAccount(_ context.Context, _ *ScmSource, app OAuthApp, code, verifier string) (*SCMAccount, error) {
	f.exchanges++
	f.app, f.code, f.verif = app, code, verifier
	return f.account, f.err
}

type plainOpener struct{}

func (plainOpener) Open(sealed []byte) (string, error) {
	if len(sealed) == 0 {
		return "", errors.New("no secret")
	}
	return string(sealed), nil
}

func (f *fakeScmSources) OAuthSecret(_ context.Context, id string) ([]byte, error) {
	if s, _ := f.Get(context.Background(), id); s != nil && s.HasOAuthSecret {
		return []byte("app-secret-" + s.Name), nil
	}
	return nil, nil
}

func (f *fakeIdentities) Bind(_ context.Context, sourceID, login, userID string) error {
	kept := f.rows[:0]
	for _, r := range f.rows {
		if r.SourceID != sourceID {
			kept = append(kept, r)
			continue
		}
		if r.Login == login && r.Manual && r.UserID != userID {
			return ErrIdentityTaken
		}
		if r.Login == login || (r.UserID == userID && r.Manual) {
			continue
		}
		kept = append(kept, r)
	}
	f.rows = append(kept, &Identity{SourceID: sourceID, Login: login, UserID: userID, Manual: true})
	return nil
}

func (f *fakeIdentities) Delete(_ context.Context, sourceID, userID string) error {
	kept := f.rows[:0]
	for _, r := range f.rows {
		if r.SourceID != sourceID || r.UserID != userID {
			kept = append(kept, r)
		}
	}
	f.rows = kept
	return nil
}

func (f *fakeIdentities) ByUser(_ context.Context, userID string) ([]*Identity, error) {
	var out []*Identity
	for _, r := range f.rows {
		if r.UserID == userID {
			cp := *r
			out = append(out, &cp)
		}
	}
	return out, nil
}

// 手动绑定代码平台账号：不能抢占别人已绑定的登录名、一个代码源只认一个登录名、解除后别人才能绑定；
// 列表每个代码源一条（未绑定的启用代码源也列出，停用的不列）。
func TestBindIdentity(t *testing.T) {
	t.Parallel()
	const (
		gitlab   = "018f3e1a-0a00-7000-8000-000000000001"
		gitee    = "018f3e1a-0a00-7000-8000-000000000002"
		disabled = "018f3e1a-0a00-7000-8000-000000000003"
		missing  = "018f3e1a-0a00-7000-8000-0000000000ff"
		alice    = "018f3e1a-0a01-7000-8000-000000000001"
		bob      = "018f3e1a-0a01-7000-8000-000000000002"
	)
	ids := &fakeIdentities{rows: []*Identity{
		{SourceID: gitlab, Login: "auto-matched", Email: "bob@example.com", UserID: bob},
	}}
	uc := &StatsUsecase{
		identities: ids,
		integration: NewIntegrationUsecase(IntegrationDeps{Scm: &fakeScmSources{items: []*ScmSource{
			{ID: gitlab, Name: "GitLab", Enabled: true}, {ID: gitee, Name: "Gitee", Enabled: true}, {ID: disabled, Name: "Old"},
		}}, Dir: noUserNames{}}),
	}
	ctx := context.Background()
	logins := func(items []*Identity) map[string]string {
		out := map[string]string{}
		for _, it := range items {
			out[it.SourceName] = it.Login
			if it.Manual {
				out[it.SourceName] += " (manual)"
			}
		}
		return out
	}
	expect := func(step string, items []*Identity, err error, want map[string]string) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", step, err)
		}
		got := logins(items)
		if len(got) != len(want) {
			t.Fatalf("%s: got %v, want %v", step, got, want)
		}
		for k, v := range want {
			if got[k] != v {
				t.Fatalf("%s: got %v, want %v", step, got, want)
			}
		}
	}

	items, err := uc.MyIdentities(ctx, alice)
	expect("nothing bound", items, err, map[string]string{"GitLab": "", "Gitee": ""})

	items, err = uc.BindIdentity(ctx, alice, gitlab, "  alice  ")
	expect("bind", items, err, map[string]string{"GitLab": "alice (manual)", "Gitee": ""})

	if _, err := uc.BindIdentity(ctx, bob, gitlab, "alice"); !errors.Is(err, ErrIdentityTaken) {
		t.Fatalf("claiming a login someone else bound: err = %v, want ErrIdentityTaken", err)
	}
	if errors.Is(ErrIdentityTaken, ErrSCMInvalid) {
		t.Fatal("ErrIdentityTaken must be distinguishable from ErrSCMInvalid (409 vs 400)")
	}
	items, err = uc.MyIdentities(ctx, alice)
	expect("still alice's", items, err, map[string]string{"GitLab": "alice (manual)", "Gitee": ""})
	items, err = uc.MyIdentities(ctx, bob)
	expect("bob keeps the auto-matched mapping", items, err, map[string]string{"GitLab": "auto-matched", "Gitee": ""})

	// 同一个登录名在别的代码源是另一个账号，可以绑定。
	items, err = uc.BindIdentity(ctx, bob, gitee, "alice")
	expect("same login on another source", items, err, map[string]string{"GitLab": "auto-matched", "Gitee": "alice (manual)"})

	// 改绑：旧登录名随之解除，别人可以绑定它。
	items, err = uc.BindIdentity(ctx, alice, gitlab, "alice2")
	expect("rebind", items, err, map[string]string{"GitLab": "alice2 (manual)", "Gitee": ""})
	items, err = uc.BindIdentity(ctx, bob, gitlab, "alice")
	expect("released login", items, err, map[string]string{"GitLab": "alice (manual)", "Gitee": "alice (manual)"})

	items, err = uc.BindIdentity(ctx, alice, gitlab, "")
	expect("unbind", items, err, map[string]string{"GitLab": "", "Gitee": ""})

	for _, bad := range []string{"a b", "a\tb", "a\nb"} {
		if _, err := uc.BindIdentity(ctx, alice, gitlab, bad); !errors.Is(err, ErrSCMInvalid) {
			t.Errorf("login %q: err = %v, want ErrSCMInvalid", bad, err)
		}
	}
	if _, err := uc.BindIdentity(ctx, alice, "not-a-uuid", "alice"); !errors.Is(err, ErrSCMInvalid) {
		t.Errorf("bad source id: err = %v", err)
	}
	if _, err := uc.BindIdentity(ctx, alice, missing, "alice"); !errors.Is(err, ErrSCMNotFound) {
		t.Errorf("unknown source: err = %v", err)
	}
}

const (
	tGitlab = "018f3e1a-0a00-7000-8000-000000000001" // 配置了 OAuth 应用
	tGitee  = "018f3e1a-0a00-7000-8000-000000000002" // 没有配置
	tAlice  = "018f3e1a-0a01-7000-8000-000000000001"
	tBob    = "018f3e1a-0a01-7000-8000-000000000002"
)

type identityFixture struct {
	uc    *StatsUsecase
	ids   *fakeIdentities
	oauth *fakeOAuth
	logs  *bytes.Buffer
	now   time.Time
}

func newIdentityFixture(site string) *identityFixture {
	f := &identityFixture{ids: &fakeIdentities{}, oauth: &fakeOAuth{account: &SCMAccount{ID: "42", Login: "alice"}}, logs: &bytes.Buffer{}, now: time.Unix(1_800_000_000, 0)}
	f.uc = &StatsUsecase{
		identities: f.ids, clock: func() time.Time { return f.now }, log: slog.New(slog.NewTextHandler(f.logs, nil)), dir: noUserNames{},
		integration: NewIntegrationUsecase(IntegrationDeps{
			Scm: &fakeScmSources{items: []*ScmSource{
				{ID: tGitlab, Name: "GitLab", BaseURL: "https://gitlab.example.com", Enabled: true, OAuthClientID: "app-id", HasOAuthSecret: true},
				{ID: tGitee, Name: "Gitee", BaseURL: "https://gitee.example.com", Enabled: true},
			}},
			Dir: noUserNames{}, Opener: plainOpener{}, Factory: f.oauth, Site: SiteURL(site),
		}),
	}
	return f
}

// start 发起一次授权绑定，返回浏览器拿到的 state。
func (f *identityFixture) start(t *testing.T, userID string) string {
	t.Helper()
	authURL, err := f.uc.StartIdentityBind(context.Background(), userID, tGitlab)
	if err != nil {
		t.Fatalf("StartIdentityBind: %v", err)
	}
	_, state, _ := strings.Cut(authURL, "state=")
	if len(state) < 32 {
		t.Fatalf("authorize url carries no usable state: %q", authURL)
	}
	return state
}

// 授权绑定的完整路径：state 只存哈希、PKCE 校验串不经浏览器、回调地址固定、授权码换来的账号写成已验证的绑定。
func TestIdentityBindAuthorized(t *testing.T) {
	t.Parallel()
	f := newIdentityFixture("https://reborn.example.com/")
	ctx := context.Background()
	state := f.start(t, tAlice)
	if f.oauth.app.RedirectURI != "https://reborn.example.com/account/settings" {
		t.Errorf("redirect uri = %q, want the fixed settings page under the site url", f.oauth.app.RedirectURI)
	}
	if f.oauth.app.Secret != "" {
		t.Error("the authorize url must be built without the client secret")
	}
	if len(f.ids.states) != 1 {
		t.Fatalf("states = %d, want 1", len(f.ids.states))
	}
	for hash, st := range f.ids.states {
		if hash == state || hash != string(hashState(state)) {
			t.Error("the state must be stored as its SHA-256, never in the clear")
		}
		if st.UserID != tAlice || st.SourceID != tGitlab || st.CodeVerifier == "" || pkceChallenge(st.CodeVerifier) != f.oauth.challenge {
			t.Errorf("state = %+v, want it bound to the user and source with the PKCE verifier behind the challenge", st)
		}
		if ttl := st.ExpireTime.Sub(f.now); ttl <= 0 || ttl > 10*time.Minute {
			t.Errorf("state ttl = %v, want at most 10 minutes", ttl)
		}
		if strings.Contains(f.oauth.state+f.oauth.challenge, st.CodeVerifier) {
			t.Error("the PKCE verifier must not travel through the browser")
		}
	}

	items, err := f.uc.CompleteIdentityBind(ctx, tAlice, state, "the-code")
	if err != nil {
		t.Fatalf("CompleteIdentityBind: %v", err)
	}
	if f.oauth.code != "the-code" || f.oauth.verif == "" || f.oauth.app.Secret != "app-secret-GitLab" || f.oauth.app.ClientID != "app-id" {
		t.Errorf("exchange got code=%q verifier set=%v app=%+v", f.oauth.code, f.oauth.verif != "", f.oauth.app.ClientID)
	}
	if len(f.ids.verified) != 1 || f.ids.verified[0] != tAlice+"|"+tGitlab+"|42|alice" {
		t.Fatalf("verified binds = %v", f.ids.verified)
	}
	var got *Identity
	for _, it := range items {
		if it.SourceID == tGitlab {
			got = it
		}
	}
	if got == nil || got.Login != "alice" || !got.Verified || !got.OAuth {
		t.Fatalf("my identity on the source = %+v, want alice verified", got)
	}

	// 一次性：同一个 state 不能再用，也不会再去代码平台换一次。
	if _, err := f.uc.CompleteIdentityBind(ctx, tAlice, state, "the-code"); !errors.Is(err, ErrIdentityAuthFailed) {
		t.Fatalf("replayed state: err = %v, want ErrIdentityAuthFailed", err)
	}
	if f.oauth.exchanges != 1 {
		t.Errorf("exchanges = %d, want 1 (a replayed state must not reach the code platform)", f.oauth.exchanges)
	}
}

// 回调的失败路径：都是同一个对外错误，不写入绑定；state 即使失败也已核销。
func TestIdentityBindCallbackFailures(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cases := []struct {
		name string
		// prepare 返回回调时用的（用户, state）。
		prepare  func(t *testing.T, f *identityFixture) (string, string)
		exchange bool
	}{
		{"没有发起过的 state", func(*testing.T, *identityFixture) (string, string) { return tAlice, strings.Repeat("x", 43) }, false},
		{"别人发起的 state", func(t *testing.T, f *identityFixture) (string, string) { return tBob, f.start(t, tAlice) }, false},
		{"过期的 state", func(t *testing.T, f *identityFixture) (string, string) {
			state := f.start(t, tAlice)
			f.now = f.now.Add(identityStateTTL + time.Second)
			return tAlice, state
		}, false},
		{"代码平台拒绝授权码", func(t *testing.T, f *identityFixture) (string, string) {
			f.oauth.err = errors.New("oauth token endpoint returned 400: access_token=leaked-token")
			return tAlice, f.start(t, tAlice)
		}, true},
		{"代码平台没有给出用户 ID", func(t *testing.T, f *identityFixture) (string, string) {
			f.oauth.account = &SCMAccount{Login: "alice"}
			return tAlice, f.start(t, tAlice)
		}, true},
		{"登录名不可用", func(t *testing.T, f *identityFixture) (string, string) {
			f.oauth.account = &SCMAccount{ID: "42", Login: "a b"}
			return tAlice, f.start(t, tAlice)
		}, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newIdentityFixture("https://reborn.example.com")
			userID, state := c.prepare(t, f)
			_, err := f.uc.CompleteIdentityBind(ctx, userID, state, "secret-code")
			if !errors.Is(err, ErrIdentityAuthFailed) {
				t.Fatalf("err = %v, want ErrIdentityAuthFailed", err)
			}
			if msg := err.Error(); strings.Contains(msg, "leaked-token") || strings.Contains(msg, "secret-code") {
				t.Errorf("the public error leaks details: %s", msg)
			}
			if (f.oauth.exchanges > 0) != c.exchange {
				t.Errorf("exchanges = %d, want exchange attempted = %v", f.oauth.exchanges, c.exchange)
			}
			if len(f.ids.verified) != 0 || len(f.ids.rows) != 0 {
				t.Errorf("nothing may be bound on failure: %v", f.ids.verified)
			}
			if len(f.ids.states) != 0 {
				t.Error("the state must be consumed even when the callback fails")
			}
			if logs := f.logs.String(); strings.Contains(logs, state) || strings.Contains(logs, "secret-code") {
				t.Errorf("logs must not contain the state or the authorization code: %s", logs)
			}
		})
	}

	// 已被别人验证绑定：规则性的拒绝原样返回（不是「授权失败」）。
	f := newIdentityFixture("https://reborn.example.com")
	f.ids.takenFor = "alice"
	if _, err := f.uc.CompleteIdentityBind(ctx, tAlice, f.start(t, tAlice), "code"); !errors.Is(err, ErrIdentityTaken) {
		t.Fatalf("verified by someone else: err = %v, want ErrIdentityTaken", err)
	}
}

// 哪些代码源走授权、哪些还能手填：配置了 OAuth 应用的不接受手填；没有配置的不能发起授权；站点地址没配时授权走不通，
// 列表也不把用户引过去。
func TestIdentityBindModes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newIdentityFixture("https://reborn.example.com")
	if _, err := f.uc.BindIdentity(ctx, tAlice, tGitlab, "alice"); !errors.Is(err, ErrIdentityVerifyRequired) {
		t.Fatalf("manual bind on an OAuth source: err = %v, want ErrIdentityVerifyRequired", err)
	}
	if len(f.ids.rows) != 0 {
		t.Fatal("a refused manual bind must not write anything")
	}
	if _, err := f.uc.BindIdentity(ctx, tAlice, tGitlab, ""); err != nil {
		t.Fatalf("unbinding stays available on an OAuth source: %v", err)
	}
	items, err := f.uc.BindIdentity(ctx, tAlice, tGitee, "alice")
	if err != nil {
		t.Fatalf("manual bind without OAuth: %v", err)
	}
	for _, it := range items {
		switch it.SourceID {
		case tGitee:
			if it.Login != "alice" || it.Verified || it.OAuth {
				t.Errorf("manual binding = %+v, want unverified on a source without OAuth", it)
			}
		case tGitlab:
			if !it.OAuth {
				t.Errorf("the OAuth source must be flagged for the UI: %+v", it)
			}
		}
	}
	if _, err := f.uc.StartIdentityBind(ctx, tAlice, tGitee); !errors.Is(err, ErrSCMInvalid) {
		t.Fatalf("authorize on a source without OAuth: err = %v, want ErrSCMInvalid", err)
	}
	if len(f.ids.states) != 0 {
		t.Error("a refused start must not leave a state behind")
	}

	noSite := newIdentityFixture("")
	if _, err := noSite.uc.StartIdentityBind(ctx, tAlice, tGitlab); !errors.Is(err, ErrSCMInvalid) {
		t.Fatalf("authorize without a site url: err = %v, want ErrSCMInvalid", err)
	}
	items, err = noSite.uc.MyIdentities(ctx, tAlice)
	if err != nil {
		t.Fatal(err)
	}
	for _, it := range items {
		if it.OAuth {
			t.Errorf("without a site url no source may be offered for authorization: %+v", it)
		}
	}
}

// 管理员解除：只解除指定的那一条，不存在返回 ErrIdentityNotFound。
func TestReleaseIdentity(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newIdentityFixture("https://reborn.example.com")
	f.ids.rows = []*Identity{
		{SourceID: tGitlab, Login: "alice", UserID: tAlice, Manual: true, Verified: true, ExternalID: "42"},
		{SourceID: tGitee, Login: "alice", UserID: tBob, Manual: true},
	}
	if err := f.uc.ReleaseIdentity(ctx, tBob, tGitlab, "alice"); err != nil {
		t.Fatalf("ReleaseIdentity: %v", err)
	}
	if len(f.ids.rows) != 1 || f.ids.rows[0].SourceID != tGitee {
		t.Fatalf("rows after release = %+v", f.ids.rows)
	}
	if err := f.uc.ReleaseIdentity(ctx, tBob, tGitlab, "alice"); !errors.Is(err, ErrIdentityNotFound) {
		t.Errorf("releasing a missing binding: err = %v, want ErrIdentityNotFound", err)
	}
	for _, bad := range [][2]string{{"not-a-uuid", "alice"}, {tGitlab, ""}, {tGitlab, "a b"}} {
		if err := f.uc.ReleaseIdentity(ctx, tBob, bad[0], bad[1]); !errors.Is(err, ErrSCMInvalid) {
			t.Errorf("ReleaseIdentity(%q, %q): err = %v, want ErrSCMInvalid", bad[0], bad[1], err)
		}
	}
}
