//go:build integration

package data

import (
	"context"
	"slices"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/job"
	jc "github.com/lanyulei/reborn/backend/kit/jobcontract"
)

// 凭据的使用范围（allowed_role_ids）：缺省空数组，新建 / 编辑照写照读，列表与详情都带出。
func TestIntegration_CredentialAllowedRoles(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	const (
		roleA = "018f3e1a-1111-7000-8000-000000000001"
		roleB = "018f3e1a-1111-7000-8000-000000000002"
	)
	// 不带范围（存量写法）：读出来是空。
	plain := e.credential("plain")
	got, err := e.credentials.Get(ctx, plain.ID)
	if err != nil || len(got.AllowedRoleIDs) != 0 {
		t.Fatalf("Get(plain) = %+v, %v; want no usage scope", got, err)
	}
	// 新建时带范围。
	scoped := &biz.Credential{ID: newID(t), Name: "scoped", Type: jc.CredentialSSHPassword, Username: "ops", AllowedRoleIDs: []string{roleA, roleB}}
	if err := e.credentials.Create(ctx, scoped, []byte("sealed"), nil, uAlice); err != nil {
		t.Fatal(err)
	}
	if got, err = e.credentials.Get(ctx, scoped.ID); err != nil || !slices.Equal(got.AllowedRoleIDs, []string{roleA, roleB}) {
		t.Fatalf("Get(scoped) = %+v, %v", got, err)
	}
	// 编辑：改范围、再清空。
	got.AllowedRoleIDs = []string{roleB}
	if err := e.credentials.Update(ctx, got, biz.SecretChange{}, biz.SecretChange{}, got.Version, uBob); err != nil {
		t.Fatal(err)
	}
	if got, err = e.credentials.Get(ctx, scoped.ID); err != nil || !slices.Equal(got.AllowedRoleIDs, []string{roleB}) {
		t.Fatalf("after update = %+v, %v", got, err)
	}
	got.AllowedRoleIDs = nil
	if err := e.credentials.Update(ctx, got, biz.SecretChange{}, biz.SecretChange{}, got.Version, uBob); err != nil {
		t.Fatal(err)
	}
	if got, err = e.credentials.Get(ctx, scoped.ID); err != nil || len(got.AllowedRoleIDs) != 0 {
		t.Fatalf("after clear = %+v, %v", got, err)
	}
	items, total, err := e.credentials.List(ctx, biz.CredentialFilter{}, 1, 20)
	if err != nil || total != 2 || len(items) != 2 {
		t.Fatalf("List() = %d items, total %d, %v", len(items), total, err)
	}
}
