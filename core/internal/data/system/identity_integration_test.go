//go:build integration

package data

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
)

// TestIntegration_IdentityRepo 身份源仓储契约：编码唯一（软删后可复用）、绑定的两条唯一约束、
// 删除身份源连带清绑定、授权状态只能取走一次且过期不返回。
func TestIntegration_IdentityRepo(t *testing.T) {
	d := newIntegrationData(t)
	ctx := context.Background()
	if _, err := d.Pool.Exec(ctx, "TRUNCATE TABLE system_identity_provider CASCADE"); err != nil {
		t.Fatalf("truncate identity tables: %v", err)
	}
	repo := NewIdentityRepo(d)
	const (
		providerA = "018f3e1a-0a00-7000-8000-000000000001"
		providerB = "018f3e1a-0a00-7000-8000-000000000002"
		userA     = "018f3e1a-0a01-7000-8000-000000000001"
		userB     = "018f3e1a-0a01-7000-8000-000000000002"
	)
	now := time.Now().UTC()
	newProvider := func(id, code string) *biz.IdentityProvider {
		return &biz.IdentityProvider{
			ID: id, Code: code, Name: "SSO " + code, Type: biz.IdentityTypeOIDC, Sort: 1, AutoCreate: true,
			Config: biz.IdentityProviderConfig{ClientID: "client", Issuer: "https://idp.example.com"},
			Secret: []byte("sealed"), CreateTime: now, UpdateTime: now,
		}
	}

	if err := repo.CreateProvider(ctx, newProvider(providerA, "sso")); err != nil {
		t.Fatalf("CreateProvider() error = %v", err)
	}
	if err := repo.CreateProvider(ctx, newProvider(providerB, "sso")); !errors.Is(err, biz.ErrIdentityProviderCodeExists) {
		t.Fatalf("CreateProvider(duplicate code) error = %v, want ErrIdentityProviderCodeExists", err)
	}
	got, err := repo.GetProviderByCode(ctx, "sso")
	if err != nil {
		t.Fatalf("GetProviderByCode() error = %v", err)
	}
	// 新建一律停用；配置与密钥原样读回。
	if got.Enabled || !got.AutoCreate || got.Config.Issuer != "https://idp.example.com" || string(got.Secret) != "sealed" {
		t.Fatalf("GetProviderByCode() = %+v", got)
	}
	if list, err := repo.ListProviders(ctx, true); err != nil || len(list) != 0 {
		t.Fatalf("ListProviders(enabledOnly) = %d items, %v; want none", len(list), err)
	}
	if err := repo.SetProviderEnabled(ctx, providerA, true); err != nil {
		t.Fatalf("SetProviderEnabled() error = %v", err)
	}
	got.Name, got.Secret = "renamed", nil
	if err := repo.UpdateProvider(ctx, got); err != nil {
		t.Fatalf("UpdateProvider() error = %v", err)
	}

	// 绑定：同一外部身份只能绑一个账号，同一账号在一个身份源下只能绑一个身份。
	identity := func(id, userID, subject string) *biz.UserIdentity {
		return &biz.UserIdentity{ID: id, UserID: userID, ProviderID: providerA, Subject: subject, DisplayName: "Alice", CreateTime: now}
	}
	if err := repo.CreateIdentity(ctx, identity("018f3e1a-0a02-7000-8000-000000000001", userA, "sub-1")); err != nil {
		t.Fatalf("CreateIdentity() error = %v", err)
	}
	if err := repo.CreateIdentity(ctx, identity("018f3e1a-0a02-7000-8000-000000000002", userB, "sub-1")); !errors.Is(err, biz.ErrExternalIdentityBound) {
		t.Fatalf("CreateIdentity(same subject) error = %v, want ErrExternalIdentityBound", err)
	}
	if err := repo.CreateIdentity(ctx, identity("018f3e1a-0a02-7000-8000-000000000003", userA, "sub-2")); !errors.Is(err, biz.ErrExternalIdentityBound) {
		t.Fatalf("CreateIdentity(same user) error = %v, want ErrExternalIdentityBound", err)
	}
	found, err := repo.FindIdentity(ctx, providerA, "sub-1")
	if err != nil || found.UserID != userA || found.LastLoginTime != nil {
		t.Fatalf("FindIdentity() = %+v, %v", found, err)
	}
	if err := repo.TouchIdentity(ctx, found.ID, "", true); err != nil {
		t.Fatalf("TouchIdentity() error = %v", err)
	}
	if mine, err := repo.ListUserIdentities(ctx, userA); err != nil || len(mine) != 1 || mine[0].DisplayName != "Alice" || mine[0].LastLoginTime == nil {
		t.Fatalf("ListUserIdentities() = %+v, %v", mine, err)
	}
	if list, err := repo.ListProviders(ctx, true); err != nil || len(list) != 1 || list[0].IdentityCount != 1 || list[0].Name != "renamed" || list[0].HasSecret() {
		t.Fatalf("ListProviders() = %+v, %v", list, err)
	}

	// 授权状态：取走一次即失效；过期的取不到。
	hash := func(s string) []byte { sum := sha256.Sum256([]byte(s)); return sum[:] }
	live := &biz.AuthState{
		Hash: hash("live"), ProviderID: providerA, RedirectURI: "https://ops.example.com/user/login/callback",
		Nonce: "n", CodeVerifier: "v", BindUserID: userA, ExpireTime: now.Add(time.Minute),
	}
	stale := &biz.AuthState{Hash: hash("stale"), ProviderID: providerA, RedirectURI: live.RedirectURI, ExpireTime: now.Add(-time.Minute)}
	for _, st := range []*biz.AuthState{stale, live} {
		if err := repo.SaveState(ctx, st); err != nil {
			t.Fatalf("SaveState() error = %v", err)
		}
	}
	st, err := repo.ConsumeState(ctx, hash("live"))
	if err != nil || st.ProviderID != providerA || st.Nonce != "n" || st.CodeVerifier != "v" || st.BindUserID != userA {
		t.Fatalf("ConsumeState() = %+v, %v", st, err)
	}
	for _, key := range []string{"live", "stale", "never"} {
		if _, err := repo.ConsumeState(ctx, hash(key)); !errors.Is(err, biz.ErrAuthStateNotFound) {
			t.Errorf("ConsumeState(%s) error = %v, want ErrAuthStateNotFound", key, err)
		}
	}

	// 删除身份源：绑定一并清掉，编码可以再用。
	if err := repo.DeleteProvider(ctx, providerA); err != nil {
		t.Fatalf("DeleteProvider() error = %v", err)
	}
	if _, err := repo.FindIdentity(ctx, providerA, "sub-1"); !errors.Is(err, biz.ErrUserIdentityNotFound) {
		t.Fatalf("FindIdentity(after delete) error = %v, want ErrUserIdentityNotFound", err)
	}
	if _, err := repo.GetProvider(ctx, providerA); !errors.Is(err, biz.ErrIdentityProviderNotFound) {
		t.Fatalf("GetProvider(after delete) error = %v, want ErrIdentityProviderNotFound", err)
	}
	if err := repo.CreateProvider(ctx, newProvider(providerB, "sso")); err != nil {
		t.Fatalf("CreateProvider(reuse code) error = %v", err)
	}
}
