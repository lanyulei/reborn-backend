package biz

import (
	"context"
	"slices"
	"strings"

	bizcicd "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	bizprovision "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// ---------------------------------------------------------------------------
// cicd：交付项目的数据范围与目录（资源编排域的资源栈归属交付项目，单向依赖 provision → cicd）
// ---------------------------------------------------------------------------

// provisionProjects 以 cicd 域的 ScopeUsecase / ProjectRepo 满足资源编排域的两个端口：数据范围按交付项目里角色的
// 档位判定，与持续交付的应用同一口径。只做类型与签名的对接，不写业务规则。
type provisionProjects struct {
	scopes   *bizcicd.ScopeUsecase
	projects bizcicd.ProjectRepo
}

// NewProvisionProjectScope 构造资源编排域的交付项目数据范围端口。
func NewProvisionProjectScope(scopes *bizcicd.ScopeUsecase, projects bizcicd.ProjectRepo) bizprovision.ProjectScope {
	return provisionProjects{scopes: scopes, projects: projects}
}

// NewProvisionProjectDirectory 构造资源编排域的交付项目目录端口。
func NewProvisionProjectDirectory(scopes *bizcicd.ScopeUsecase, projects bizcicd.ProjectRepo) bizprovision.ProjectDirectory {
	return provisionProjects{scopes: scopes, projects: projects}
}

// Resolve implements bizprovision.ProjectScope.
func (p provisionProjects) Resolve(ctx context.Context, userID string) (bizprovision.Scope, error) {
	access, err := p.scopes.Resolve(ctx, userID)
	if err != nil {
		return bizprovision.Scope{}, err
	}
	return bizprovision.Scope{All: access.Unrestricted(), Levels: access.Levels}, nil
}

// Lock implements bizprovision.ProjectScope：项目行的共享锁由 cicd 域自己的仓储加（本域不碰它的表）。
func (p provisionProjects) Lock(ctx context.Context, tx txrun.Tx, projectID string) error {
	if err := p.projects.LockAlive(ctx, tx, projectID); err != nil {
		return err
	}
	return nil
}

// List implements bizprovision.ProjectDirectory：用户有档位的未删除项目，按名称升序。
func (p provisionProjects) List(ctx context.Context, userID, keyword string) ([]bizprovision.ProjectOption, error) {
	access, err := p.scopes.Resolve(ctx, userID)
	if err != nil {
		return nil, err
	}
	ids, _ := bizcicd.VisibleProjectIDs(access, "")
	if ids != nil && len(ids) == 0 {
		return []bizprovision.ProjectOption{}, nil
	}
	items, _, err := p.projects.List(ctx, ids, strings.TrimSpace(keyword), 1, bizprovision.MaxProjectOptions)
	if err != nil {
		return nil, err
	}
	out := make([]bizprovision.ProjectOption, 0, len(items))
	for _, item := range items {
		out = append(out, bizprovision.ProjectOption{ID: item.ID, Name: item.Name})
	}
	slices.SortFunc(out, func(a, b bizprovision.ProjectOption) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

// Names implements bizprovision.ProjectDirectory：未删除项目的名称，顺序同入参无关。
func (p provisionProjects) Names(ctx context.Context, ids []string) ([]bizprovision.ProjectOption, error) {
	if len(ids) == 0 {
		return []bizprovision.ProjectOption{}, nil
	}
	items, _, err := p.projects.List(ctx, ids, "", 1, bizprovision.MaxProjectOptions)
	if err != nil {
		return nil, err
	}
	out := make([]bizprovision.ProjectOption, 0, len(items))
	for _, item := range items {
		out = append(out, bizprovision.ProjectOption{ID: item.ID, Name: item.Name})
	}
	return out, nil
}
