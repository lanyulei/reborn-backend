package biz

import (
	"context"
	"strings"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// ---------------------------------------------------------------------------
// GitOps 位置授权。提交与预览用的是配置仓库所在代码源的令牌（集成身份），而代码源是全局的：如果绑定可以随便指向任意
// 代码源 / 仓库，项目里有编辑权的人就能借平台的身份读（预览 diff）、写（把自己控制的镜像写进去）别的团队的配置仓库。
// 因此绑定保存时对「位置」授权：
//   - 位置（代码源 + 仓库）就是应用自己的代码源 + 仓库：不需要额外权限；
//   - 否则是外部配置仓库：须超管或持有「绑定外部配置仓库」（权限目录元素 cicd.app.gitops_external，接口
//     CheckCicdExternalGitopsRepo）；已保存的外部绑定在「写到哪里、写什么键」都没变时不重复要求（普通编辑者仍可改
//     提交说明、是否等待同步、与路径无关的变量），任何一处变化都要。
// 写入口只有 normalizeBinding（接入向导的 envs 与 PutEnv）；发布的配置快照只来自绑定（configOf）或同一应用同一环境
// 的历史发布（回滚），没有内联配置的入口——所以已保存的状态可信，发布 / 预览时不再重判。
// ---------------------------------------------------------------------------

// gitopsCaller 位置授权要用的上下文：谁在改、哪个应用、现有的绑定（没有为 nil）。
type gitopsCaller struct {
	UserID string
	App    *Application
	Cur    *AppEnv
}

// gitopsExternal 位置是否在应用自己的代码源 + 仓库之外（仓库路径在各代码平台上不区分大小写）。
func gitopsExternal(app *Application, g *GitOpsDeploy) bool {
	return g.ScmSourceID != app.ScmSourceID || !strings.EqualFold(strings.Trim(g.Repo, "/"), strings.Trim(app.Repo, "/"))
}

// gitopsSameWrite 两份配置是否写到同一处、写同样的键：代码源、仓库、分支、路径（含路径里引用的绑定变量的取值）、
// 更新方式及各方式的定位字段都相同。提交说明与是否等待同步不算。
func gitopsSameWrite(cur, next *GitOpsDeploy, curVars, nextVars map[string]string) bool {
	if cur.ScmSourceID != next.ScmSourceID || cur.Repo != next.Repo || cur.Branch != next.Branch || cur.Path != next.Path || cur.Kind != next.Kind ||
		cur.ImageName != next.ImageName || cur.Pin != next.Pin || cur.Key != next.Key || cur.ValueFormat != next.ValueFormat || cur.Doc != next.Doc ||
		cur.ImageKey != next.ImageKey || cur.TagKey != next.TagKey {
		return false
	}
	for _, ph := range gitopsPlaceholder.FindAllString(next.Path, -1) {
		name := ph[2 : len(ph)-1]
		a, aok := curVars[name]
		b, bok := nextVars[name]
		if aok != bok || a != b {
			return false
		}
	}
	return true
}

// gitopsNeedsRight 保存这份 GitOps 绑定是否需要「绑定外部配置仓库」的权限（纯函数）。
func gitopsNeedsRight(app *Application, cur *AppEnv, next *GitOpsDeploy, nextVars map[string]string) bool {
	if !gitopsExternal(app, next) {
		return false
	}
	if cur != nil && cur.Method == cc.DeployGitOps && cur.Config.GitOps != nil && gitopsSameWrite(cur.Config.GitOps, next, cur.Variables, nextVars) {
		return false
	}
	return true
}

// authorizeGitOps 位置授权：需要权限而调用者没有时返回 403（先于任何对配置仓库的访问，不泄露仓库 / 分支是否存在）。
func (uc *ApplicationUsecase) authorizeGitOps(ctx context.Context, caller gitopsCaller, next *GitOpsDeploy, nextVars map[string]string) error {
	if !gitopsNeedsRight(caller.App, caller.Cur, next, nextVars) {
		return nil
	}
	ok, err := uc.d.Perms.CanBindExternalGitOps(ctx, caller.UserID)
	if err != nil {
		return err
	}
	if !ok {
		return detail(ErrGitOpsForbidden, "binding a configuration repository other than the application's own repository (or changing where an external binding writes) requires the permission \"绑定外部配置仓库\"; ask a platform administrator")
	}
	return nil
}

// CheckGitOpsRepo 检查外部配置仓库的分支能否被代码源令牌访问，返回头提交（接口权限即「绑定外部配置仓库」，由授权中间件判定）。
func (uc *ApplicationUsecase) CheckGitOpsRepo(ctx context.Context, sourceID, repo, branch string) (string, error) {
	g := &GitOpsDeploy{ScmSourceID: sourceID, Repo: strings.Trim(strings.TrimSpace(repo), "/"), Branch: strings.TrimSpace(branch)}
	if !cc.ValidRepoPath(g.Repo) || !cc.ValidRef(g.Branch) {
		return "", detail(ErrGitOpsInvalid, "invalid repo or branch")
	}
	_, client, err := gitopsClient(ctx, uc.d.Integration, g)
	if err != nil {
		return "", err
	}
	sha, err := client.ResolveRef(ctx, g.Repo, g.Branch)
	if err != nil {
		return "", detail(ErrGitOpsInvalid, "branch %s of %s is not accessible: %s", g.Branch, g.Repo, Message(err))
	}
	return sha, nil
}
