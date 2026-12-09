package biz

import (
	"context"
	"slices"
	"testing"

	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
)

type audienceStubDirectory struct {
	bizsystem.DirectoryRepo
	byRole map[string][]string
	asked  []string
}

func (s *audienceStubDirectory) ListActiveUserIDsByRoles(_ context.Context, codes []string) ([]string, error) {
	s.asked = codes
	var out []string
	for _, c := range codes {
		out = append(out, s.byRole[c]...)
	}
	return out, nil
}

type audienceStubAdmins struct {
	ids   []string
	calls int
}

func (s *audienceStubAdmins) ListActiveAdminIDs(context.Context) ([]string, error) {
	s.calls++
	return s.ids, nil
}

// 平台自监控通知的收件人：配置了角色只按角色取（显式配置优先，角色下没人也不回退）；没有配置回退到可用的超级管理员。
func TestMonitorEngineAudience(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	newAudience := func(roles ...string) (interface {
		UserIDs(context.Context) ([]string, error)
	}, *audienceStubDirectory, *audienceStubAdmins,
	) {
		dir := &audienceStubDirectory{byRole: map[string][]string{"sre": {"u-sre"}}}
		admins := &audienceStubAdmins{ids: []string{"u-admin-1", "u-admin-2"}}
		return NewMonitorEngineAudience(bizsystem.NewDirectoryUsecase(dir, nil, nil), bizsystem.NewAdminDirectory(admins),
			&conf.Monitor{EngineNotifyRoles: roles}), dir, admins
	}

	for _, roles := range [][]string{nil, {" ", ""}} {
		a, dir, admins := newAudience(roles...)
		if ids, err := a.UserIDs(ctx); err != nil || !slices.Equal(ids, []string{"u-admin-1", "u-admin-2"}) {
			t.Fatalf("roles %q: UserIDs() = %v, %v; want the super admins", roles, ids, err)
		}
		if dir.asked != nil || admins.calls != 1 {
			t.Fatalf("roles %q: role lookup = %v, admin lookups = %d; want only the admin lookup", roles, dir.asked, admins.calls)
		}
	}

	a, dir, admins := newAudience(" sre ", "sre")
	if ids, err := a.UserIDs(ctx); err != nil || !slices.Equal(ids, []string{"u-sre"}) {
		t.Fatalf("configured role: UserIDs() = %v, %v; want [u-sre]", ids, err)
	}
	if !slices.Equal(dir.asked, []string{"sre"}) || admins.calls != 0 {
		t.Fatalf("configured role: role lookup = %v, admin lookups = %d", dir.asked, admins.calls)
	}

	a, _, admins = newAudience("empty-role")
	if ids, err := a.UserIDs(ctx); err != nil || len(ids) != 0 || admins.calls != 0 {
		t.Fatalf("configured role without members: UserIDs() = %v, %v, admin lookups = %d; want no fallback", ids, err, admins.calls)
	}
}
