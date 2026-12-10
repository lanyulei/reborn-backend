package biz

import (
	"context"
	"fmt"
	"slices"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// maxRoleScopes 单个角色的数据范围条数上限。
const maxRoleScopes = 500

// ScopeUsecase 数据范围：解析用户在各项目的档位、按档位把关、维护角色的数据范围。
// 本域所有带身份的读写都先经 Require——档位判定只有这一份。
type ScopeUsecase struct {
	repo     ScopeRepo
	roles    RoleSource
	projects ProjectRepo
	self     SelfRoles
}

// NewScopeUsecase new a ScopeUsecase.
func NewScopeUsecase(repo ScopeRepo, roles RoleSource, projects ProjectRepo, self SelfRoles) *ScopeUsecase {
	return &ScopeUsecase{repo: repo, roles: roles, projects: projects, self: self}
}

// Resolve 用户此刻的数据范围：超管不限；否则其全部启用角色在各项目的最高档位。
func (uc *ScopeUsecase) Resolve(ctx context.Context, userID string) (*Access, error) {
	isAdmin, roleIDs, err := uc.roles.EnabledRoleIDs(ctx, userID)
	if err != nil {
		return nil, err
	}
	if isAdmin {
		return &Access{Admin: true}, nil
	}
	if len(roleIDs) == 0 {
		return &Access{Levels: map[string]int32{}}, nil
	}
	levels, err := uc.repo.LevelsByRoles(ctx, roleIDs)
	if err != nil {
		return nil, err
	}
	return &Access{Levels: levels}, nil
}

// Require 用户在项目须至少具备 level 档位。没有任何授权按「项目不存在」返回（不泄露项目是否存在）；
// 有授权但档位不足返回 ErrForbidden。
func (uc *ScopeUsecase) Require(ctx context.Context, userID, projectID string, level int32) (*Access, error) {
	access, err := uc.Resolve(ctx, userID)
	if err != nil {
		return nil, err
	}
	switch {
	case access.Level(projectID) == 0:
		return nil, ErrProjectNotFound
	case !access.Allows(projectID, level):
		return nil, detail(ErrForbidden, "this action requires level %d (%s) in the project", level, levelName(level))
	}
	return access, nil
}

// levelName 档位的英文名（错误说明用）。
func levelName(level int32) string {
	switch level {
	case cc.LevelView:
		return "view"
	case cc.LevelDevelop:
		return "develop"
	case cc.LevelRelease:
		return "release"
	case cc.LevelAdmin:
		return "admin"
	}
	return fmt.Sprint(level)
}

// 角色数据范围的维护口径：超级管理员不限；其余调用者只能动自己具备管理档的项目上的条目（项目详情页的「数据范围」
// 页签就是给项目管理档用的）。接口权限码只决定「能不能进这组接口」，不代表能给任意角色划任意项目的档位——
// 否则持有权限码的人可以把自己的角色写成任意项目的管理档。

// Get 读取某个角色的数据范围。非超管只看得到自己具备管理档的项目上的条目（别的项目是否存在、谁有档位不外露）。
func (uc *ScopeUsecase) Get(ctx context.Context, actor, roleID string) ([]*RoleScope, error) {
	access, err := uc.Resolve(ctx, actor)
	if err != nil {
		return nil, err
	}
	items, err := uc.repo.Get(ctx, roleID)
	if err != nil {
		return nil, err
	}
	if access.Unrestricted() {
		return items, nil
	}
	out := make([]*RoleScope, 0, len(items))
	for _, it := range items {
		if it != nil && access.Allows(it.ProjectID, cc.LevelAdmin) {
			out = append(out, it)
		}
	}
	return out, nil
}

// Replace 整组替换某个角色的数据范围。非超管提交的结果里，与现状不同的条目（新增、移除、改档位）必须全部落在
// 自己具备管理档的项目上；没动的条目原样保留不受限。
func (uc *ScopeUsecase) Replace(ctx context.Context, actor, roleID string, items []*RoleScope) ([]*RoleScope, error) {
	if len(items) > maxRoleScopes {
		return nil, detail(ErrScopeInvalid, "at most %d scope items per role", maxRoleScopes)
	}
	seen := make(map[string]int32, len(items))
	ids := make([]string, 0, len(items))
	for _, it := range items {
		switch {
		case it == nil || it.ProjectID == "":
			return nil, detail(ErrScopeInvalid, "project is required")
		case !cc.ValidLevel(it.Level):
			return nil, detail(ErrScopeInvalid, "level must be 1-4")
		}
		if _, dup := seen[it.ProjectID]; dup {
			return nil, detail(ErrScopeInvalid, "duplicate project %s", it.ProjectID)
		}
		seen[it.ProjectID] = it.Level
		ids = append(ids, it.ProjectID)
	}
	access, err := uc.Resolve(ctx, actor)
	if err != nil {
		return nil, err
	}
	if !access.Unrestricted() {
		current, err := uc.repo.Get(ctx, roleID)
		if err != nil {
			return nil, err
		}
		before := make(map[string]int32, len(current))
		for _, it := range current {
			if it != nil {
				before[it.ProjectID] = it.Level
			}
		}
		for id, level := range seen {
			if before[id] != level && !access.Allows(id, cc.LevelAdmin) {
				return nil, detail(ErrForbidden, "changing a role's scope requires level %d (%s) in the project", cc.LevelAdmin, levelName(cc.LevelAdmin))
			}
		}
		for id := range before {
			if _, kept := seen[id]; !kept && !access.Allows(id, cc.LevelAdmin) {
				return nil, detail(ErrForbidden, "changing a role's scope requires level %d (%s) in the project", cc.LevelAdmin, levelName(cc.LevelAdmin))
			}
		}
	}
	names, err := uc.projects.Names(ctx, ids)
	if err != nil {
		return nil, err
	}
	for _, id := range ids {
		if _, ok := names[id]; !ok {
			return nil, detail(ErrScopeInvalid, "project %s does not exist", id)
		}
	}
	if err := uc.repo.Replace(ctx, roleID, items, actor); err != nil {
		return nil, err
	}
	return uc.repo.Get(ctx, roleID)
}

// SetProject 设置某个角色在单个项目上的档位：只动这一条，不读出再整份写回——与其他管理员并发修改同一角色在
// 别的项目上的范围互不覆盖。调用者须是超管或该项目的管理档。
func (uc *ScopeUsecase) SetProject(ctx context.Context, actor, roleID, projectID string, level int32) (*RoleScope, error) {
	if !cc.ValidLevel(level) {
		return nil, detail(ErrScopeInvalid, "level must be 1-4")
	}
	if _, err := uc.Require(ctx, actor, projectID, cc.LevelAdmin); err != nil {
		return nil, err
	}
	names, err := uc.projects.Names(ctx, []string{projectID})
	if err != nil {
		return nil, err
	}
	name, ok := names[projectID]
	if !ok {
		return nil, detail(ErrScopeInvalid, "project %s does not exist", projectID)
	}
	if err := uc.repo.Set(ctx, roleID, projectID, level, maxRoleScopes, actor); err != nil {
		return nil, err
	}
	return &RoleScope{ProjectID: projectID, ProjectName: name, Level: level}, nil
}

// RemoveProject 移除某个角色在单个项目上的档位（只动这一条；本来就没有时同样成功）。调用者须是超管或该项目的管理档。
func (uc *ScopeUsecase) RemoveProject(ctx context.Context, actor, roleID, projectID string) error {
	if _, err := uc.Require(ctx, actor, projectID, cc.LevelAdmin); err != nil {
		return err
	}
	return uc.repo.Remove(ctx, roleID, projectID)
}

// GrantCreator 新建项目的人自动获得该项目的管理档位：经其专属角色并入一条范围。
func (uc *ScopeUsecase) GrantCreator(ctx context.Context, userID, projectID string) error {
	roleID, err := uc.self.Ensure(ctx, userID)
	if err != nil {
		return err
	}
	return uc.repo.Grant(ctx, roleID, projectID, cc.LevelAdmin, userID)
}

// VisibleProjectIDs 用户可见的项目 ID（超管为 nil = 不限）；filter 非空时与之求交。
func VisibleProjectIDs(access *Access, filter string) ([]string, bool) {
	if filter != "" {
		if access.Level(filter) == 0 {
			return nil, false
		}
		return []string{filter}, true
	}
	if access.Unrestricted() {
		return nil, true
	}
	ids := access.ProjectIDs()
	if len(ids) == 0 {
		return []string{}, true
	}
	slices.Sort(ids)
	return ids, true
}
