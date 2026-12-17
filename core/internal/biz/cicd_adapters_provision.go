package biz

import (
	"context"

	bizcicd "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	bizprovision "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
)

// ---------------------------------------------------------------------------
// provision：交付项目下资源编排的资源栈（删除交付项目前的占用检查，单向依赖 cicd → provision）
// ---------------------------------------------------------------------------

// cicdProjectStacks 以资源编排域的仓储满足 cicd 域的占用检查端口：只做一行转发。
type cicdProjectStacks struct {
	stacks bizprovision.StackRepo
}

// NewCicdProjectUsage 构造 cicd 域的「交付项目下还有没有资源栈」检查。
func NewCicdProjectUsage(stacks bizprovision.StackRepo) bizcicd.ProjectUsage {
	return cicdProjectStacks{stacks: stacks}
}

// CountInProject implements bizcicd.ProjectUsage。调用方的 ctx 带着删除项目的事务句柄，计数走同一条连接。
func (c cicdProjectStacks) CountInProject(ctx context.Context, projectID string) (int64, error) {
	return c.stacks.CountInProject(ctx, projectID)
}
