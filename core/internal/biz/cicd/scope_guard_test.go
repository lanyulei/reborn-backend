package biz

import (
	"context"
	"errors"
	"testing"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// scopeGuardRoles 用户 → (是否超管, 角色)。
type scopeGuardRoles map[string]struct {
	admin bool
	roles []string
}

func (r scopeGuardRoles) EnabledRoleIDs(_ context.Context, userID string) (bool, []string, error) {
	u := r[userID]
	return u.admin, u.roles, nil
}

// scopeGuardRepo 内存里的角色数据范围：role → project → level。
type scopeGuardRepo struct {
	ScopeRepo
	data map[string]map[string]int32
}

func (r *scopeGuardRepo) LevelsByRoles(_ context.Context, roleIDs []string) (map[string]int32, error) {
	out := map[string]int32{}
	for _, id := range roleIDs {
		for p, l := range r.data[id] {
			if l > out[p] {
				out[p] = l
			}
		}
	}
	return out, nil
}

func (r *scopeGuardRepo) Get(_ context.Context, roleID string) ([]*RoleScope, error) {
	var out []*RoleScope
	for _, p := range []string{"p1", "p2", "p3"} {
		if l, ok := r.data[roleID][p]; ok {
			out = append(out, &RoleScope{ProjectID: p, ProjectName: p, Level: l})
		}
	}
	return out, nil
}

func (r *scopeGuardRepo) Replace(_ context.Context, roleID string, items []*RoleScope, _ string) error {
	m := map[string]int32{}
	for _, it := range items {
		m[it.ProjectID] = it.Level
	}
	r.data[roleID] = m
	return nil
}

func (r *scopeGuardRepo) Set(_ context.Context, roleID, projectID string, level int32, _ int, _ string) error {
	if r.data[roleID] == nil {
		r.data[roleID] = map[string]int32{}
	}
	r.data[roleID][projectID] = level
	return nil
}

func (r *scopeGuardRepo) Remove(_ context.Context, roleID, projectID string) error {
	delete(r.data[roleID], projectID)
	return nil
}

type scopeGuardProjects struct{ ProjectRepo }

func (scopeGuardProjects) Names(_ context.Context, ids []string) (map[string]string, error) {
	out := map[string]string{}
	for _, id := range ids {
		if id == "p1" || id == "p2" || id == "p3" {
			out[id] = id
		}
	}
	return out, nil
}

// newScopeGuard：dev 的角色 r-dev 是 p1 的管理档、p2 的开发档，对 p3 没有授权；r-other 在 p1 / p3 各有一条。
func newScopeGuard() (*ScopeUsecase, *scopeGuardRepo) {
	repo := &scopeGuardRepo{data: map[string]map[string]int32{
		"r-dev":   {"p1": cc.LevelAdmin, "p2": cc.LevelDevelop},
		"r-other": {"p1": cc.LevelView, "p3": cc.LevelRelease},
	}}
	roles := scopeGuardRoles{"root": {admin: true}, "dev": {roles: []string{"r-dev"}}}
	return NewScopeUsecase(repo, roles, scopeGuardProjects{}, nil), repo
}

// 持有接口权限码的普通用户不能把自己的角色写成别的项目的管理档（自提权），也不能摘别人的授权。
func TestScopeSetProjectRequiresProjectAdmin(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	uc, repo := newScopeGuard()

	if _, err := uc.SetProject(ctx, "dev", "r-dev", "p3", cc.LevelAdmin); !errors.Is(err, ErrProjectNotFound) {
		t.Fatalf("self-grant on a project without access: err = %v, want ErrProjectNotFound", err)
	}
	if _, err := uc.SetProject(ctx, "dev", "r-dev", "p2", cc.LevelAdmin); !errors.Is(err, ErrForbidden) {
		t.Fatalf("self-promotion from develop to admin: err = %v, want ErrForbidden", err)
	}
	if err := uc.RemoveProject(ctx, "dev", "r-other", "p3"); !errors.Is(err, ErrProjectNotFound) {
		t.Fatalf("removing someone else's grant on a foreign project: err = %v, want ErrProjectNotFound", err)
	}
	if repo.data["r-dev"]["p3"] != 0 || repo.data["r-dev"]["p2"] != cc.LevelDevelop || repo.data["r-other"]["p3"] != cc.LevelRelease {
		t.Fatalf("rejected calls must not change anything: %+v", repo.data)
	}

	// 项目管理档照常管理本项目上各角色的档位（项目详情页的「数据范围」页签）。
	if it, err := uc.SetProject(ctx, "dev", "r-other", "p1", cc.LevelDevelop); err != nil || it.Level != cc.LevelDevelop {
		t.Fatalf("project admin sets a role's level: %+v, %v", it, err)
	}
	if err := uc.RemoveProject(ctx, "dev", "r-other", "p1"); err != nil {
		t.Fatalf("project admin removes a role's level: %v", err)
	}
	// 超管不受限。
	if _, err := uc.SetProject(ctx, "root", "r-dev", "p3", cc.LevelAdmin); err != nil {
		t.Fatalf("super admin: %v", err)
	}
	if err := uc.RemoveProject(ctx, "root", "r-dev", "p3"); err != nil {
		t.Fatalf("super admin: %v", err)
	}
}

// 读：非超管只看得到自己管理的项目上的条目。
func TestScopeGetFiltersToAdministeredProjects(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	uc, _ := newScopeGuard()

	got, err := uc.Get(ctx, "dev", "r-other")
	if err != nil || len(got) != 1 || got[0].ProjectID != "p1" {
		t.Fatalf("project admin view = %+v, %v; want only p1", got, err)
	}
	got, err = uc.Get(ctx, "root", "r-other")
	if err != nil || len(got) != 2 {
		t.Fatalf("super admin view = %+v, %v; want both items", got, err)
	}
}

// 整组替换：非超管只能改动自己管理的项目上的条目，其余条目必须原样带回。
func TestScopeReplaceOnlyTouchesAdministeredProjects(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	uc, repo := newScopeGuard()

	// 新增一条别的项目的管理档 → 拒绝。
	_, err := uc.Replace(ctx, "dev", "r-dev", []*RoleScope{
		{ProjectID: "p1", Level: cc.LevelAdmin}, {ProjectID: "p2", Level: cc.LevelDevelop}, {ProjectID: "p3", Level: cc.LevelAdmin},
	})
	if !errors.Is(err, ErrForbidden) {
		t.Fatalf("adding a foreign project: err = %v, want ErrForbidden", err)
	}
	// 悄悄丢掉别人在别的项目上的条目 → 拒绝。
	if _, err := uc.Replace(ctx, "dev", "r-other", []*RoleScope{{ProjectID: "p1", Level: cc.LevelView}}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("dropping a foreign project: err = %v, want ErrForbidden", err)
	}
	// 抬高自己在只有开发档的项目上的档位 → 拒绝。
	if _, err := uc.Replace(ctx, "dev", "r-dev", []*RoleScope{{ProjectID: "p1", Level: cc.LevelAdmin}, {ProjectID: "p2", Level: cc.LevelAdmin}}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("raising own level: err = %v, want ErrForbidden", err)
	}
	if repo.data["r-other"]["p3"] != cc.LevelRelease || repo.data["r-dev"]["p2"] != cc.LevelDevelop {
		t.Fatalf("rejected calls must not change anything: %+v", repo.data)
	}
	// 只改自己管理的项目上的条目、其余原样带回 → 允许。
	if _, err := uc.Replace(ctx, "dev", "r-other", []*RoleScope{{ProjectID: "p1", Level: cc.LevelRelease}, {ProjectID: "p3", Level: cc.LevelRelease}}); err != nil {
		t.Fatalf("changing an administered project: %v", err)
	}
	if repo.data["r-other"]["p1"] != cc.LevelRelease {
		t.Fatalf("level not applied: %+v", repo.data["r-other"])
	}
	// 超管整组替换不受限。
	if _, err := uc.Replace(ctx, "root", "r-other", []*RoleScope{{ProjectID: "p2", Level: cc.LevelAdmin}}); err != nil {
		t.Fatalf("super admin: %v", err)
	}
}
