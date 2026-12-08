//go:build integration

package data

import (
	"context"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
)

// 强制改密闸门的查询：只有口令列仍是迁移预置串的账号为 true；改密后立刻为 false；不存在 / 已删除的账号为 false。
func TestIntegration_HasPresetPassword(t *testing.T) {
	d := newIntegrationData(t)
	repo := NewUserRepo(d)
	var reader biz.PresetPasswordReader = repo
	ctx := context.Background()
	const presetID, changedID, deletedID = "018f3e1a-0001-7000-8000-0000000000b1", "018f3e1a-0001-7000-8000-0000000000b2", "018f3e1a-0001-7000-8000-0000000000b3"
	seed := func(id, username, password string) {
		t.Helper()
		u := newTestUser(id, username)
		if password != "" {
			u.Password = password
		}
		if err := repo.CreateUser(ctx, u); err != nil {
			t.Fatalf("CreateUser(%s) error = %v", username, err)
		}
	}
	seed(presetID, "preset1", biz.PresetAdminPasswordHash)
	seed(changedID, "changed2", "")
	seed(deletedID, "deleted3", biz.PresetAdminPasswordHash)
	if err := repo.DeleteUser(ctx, deletedID); err != nil {
		t.Fatalf("DeleteUser() error = %v", err)
	}
	check := func(id string, want bool) {
		t.Helper()
		got, err := reader.HasPresetPassword(ctx, id)
		if err != nil || got != want {
			t.Fatalf("HasPresetPassword(%s) = %v, %v; want %v", id, got, err, want)
		}
	}
	check(presetID, true)
	check(changedID, false)
	check(deletedID, false)
	check("018f3e1a-0001-7000-8000-0000000000bf", false)

	changed := newTestUser("x", "y").Password
	if err := repo.UpdateUser(ctx, presetID, biz.UserUpdate{PasswordHash: &changed}); err != nil {
		t.Fatalf("UpdateUser(password) error = %v", err)
	}
	check(presetID, false)
}
