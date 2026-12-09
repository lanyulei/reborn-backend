package biz

import (
	"context"
	"errors"
	"testing"
)

type recordingScm struct {
	ScmSourceRepo
	cur         *ScmSource
	saved       *ScmSource
	oauthCreate []byte
	oauthChange SecretChange
}

func (r *recordingScm) Get(context.Context, string) (*ScmSource, error) { return r.cur, nil }

func (r *recordingScm) Create(_ context.Context, s *ScmSource, _, _, oauthSecret []byte, _ string) error {
	r.saved, r.oauthCreate, r.cur = s, oauthSecret, s
	return nil
}

func (r *recordingScm) Update(_ context.Context, s *ScmSource, _, _, oauthSecret SecretChange, _ int32, _ string) error {
	r.saved, r.oauthChange = s, oauthSecret
	return nil
}

type prefixSealer struct{}

func (prefixSealer) Seal(plain string) ([]byte, error) { return []byte("sealed:" + plain), nil }

// 代码源上的 OAuth 应用设置：应用 ID 与密钥成对；密钥加密后保存；编辑时留空保留原值，但换了应用 ID 或实例地址必须重填；
// 清空应用 ID 即清除密钥。
func TestScmOAuthSettings(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	str := func(s string) *string { return &s }
	base := ScmSourceInput{Name: "GitLab", Kind: 1, BaseURL: "https://gitlab.example.com", Token: str("tok"), Enabled: true}
	with := func(mut func(*ScmSourceInput)) ScmSourceInput {
		in := base
		mut(&in)
		return in
	}
	newUC := func(repo *recordingScm) *IntegrationUsecase {
		return NewIntegrationUsecase(IntegrationDeps{Scm: repo, Sealer: prefixSealer{}, Dir: noUserNames{}})
	}

	repo := &recordingScm{}
	uc := newUC(repo)
	for name, in := range map[string]ScmSourceInput{
		"应用 ID 没有密钥": with(func(in *ScmSourceInput) { in.OAuthClientID = "app" }),
		"密钥没有应用 ID":  with(func(in *ScmSourceInput) { in.OAuthClientSecret = str("s3cret") }),
		"应用 ID 带空白":  with(func(in *ScmSourceInput) { in.OAuthClientID, in.OAuthClientSecret = "a b", str("s3cret") }),
		"密钥带空白":      with(func(in *ScmSourceInput) { in.OAuthClientID, in.OAuthClientSecret = "app", str("s3 cret") }),
	} {
		if _, err := uc.CreateSCM(ctx, "u1", in); !errors.Is(err, ErrSCMInvalid) {
			t.Errorf("create %s: err = %v, want ErrSCMInvalid", name, err)
		}
	}
	if _, err := uc.CreateSCM(ctx, "u1", base); err != nil || repo.saved.OAuthClientID != "" || repo.oauthCreate != nil {
		t.Fatalf("create without oauth: err = %v, saved = %+v", err, repo.saved)
	}
	if _, err := uc.CreateSCM(ctx, "u1", with(func(in *ScmSourceInput) { in.OAuthClientID, in.OAuthClientSecret = " app ", str("s3cret") })); err != nil {
		t.Fatalf("create with oauth: %v", err)
	}
	if repo.saved.OAuthClientID != "app" || string(repo.oauthCreate) != "sealed:s3cret" {
		t.Fatalf("create with oauth saved id=%q secret=%q, want the trimmed id and the sealed secret", repo.saved.OAuthClientID, repo.oauthCreate)
	}

	stored := &ScmSource{ID: "s1", Kind: 1, BaseURL: "https://gitlab.example.com", HasToken: true, OAuthClientID: "app", HasOAuthSecret: true}
	edit := with(func(in *ScmSourceInput) { in.Token, in.OAuthClientID = nil, "app" })
	cases := []struct {
		name    string
		in      ScmSourceInput
		wantErr bool
		want    SecretChange
	}{
		{"留空保留已保存的密钥", edit, false, SecretChange{}},
		{"重填密钥", with(func(in *ScmSourceInput) { *in = edit; in.OAuthClientSecret = str("new") }), false, SecretChange{Set: true, Sealed: []byte("sealed:new")}},
		{"清空应用 ID 即清除密钥", with(func(in *ScmSourceInput) { *in = edit; in.OAuthClientID = "" }), false, SecretChange{Set: true}},
		{"换应用 ID 必须重填密钥", with(func(in *ScmSourceInput) { *in = edit; in.OAuthClientID = "other" }), true, SecretChange{}},
		{"换实例地址必须重填密钥", with(func(in *ScmSourceInput) {
			*in = edit
			in.BaseURL, in.Token = "https://evil.example.com", str("tok")
		}), true, SecretChange{}},
	}
	for _, c := range cases {
		repo := &recordingScm{cur: stored}
		_, err := newUC(repo).UpdateSCM(ctx, "u1", "s1", c.in, 1)
		if c.wantErr {
			if !errors.Is(err, ErrSCMInvalid) || repo.saved != nil {
				t.Errorf("%s: err = %v, saved = %v, want ErrSCMInvalid and nothing saved", c.name, err, repo.saved)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if repo.oauthChange.Set != c.want.Set || string(repo.oauthChange.Sealed) != string(c.want.Sealed) {
			t.Errorf("%s: secret change = %+v, want %+v", c.name, repo.oauthChange, c.want)
		}
	}

	// 以前没有配置过的代码源，第一次填应用 ID 时必须同时给密钥。
	repo = &recordingScm{cur: &ScmSource{ID: "s1", Kind: 1, BaseURL: "https://gitlab.example.com", HasToken: true}}
	if _, err := newUC(repo).UpdateSCM(ctx, "u1", "s1", edit, 1); !errors.Is(err, ErrSCMInvalid) {
		t.Errorf("first-time client id without a secret: err = %v, want ErrSCMInvalid", err)
	}

	if (&ScmSource{OAuthClientID: "app"}).OAuthEnabled() || (&ScmSource{HasOAuthSecret: true}).OAuthEnabled() || !stored.OAuthEnabled() {
		t.Error("OAuthEnabled needs both the client id and the stored secret")
	}
}
