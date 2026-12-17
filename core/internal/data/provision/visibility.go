package data

import (
	"github.com/lanyulei/reborn/backend/kit/dbx"
)

// 数据范围的列表过滤（biz.Scope / biz.Visibility 的 SQL 侧）：只列「没有归属项目」的栈，以及归属在用户可见的
// 交付项目里的栈。projects 为 nil = 不限，什么都不加。判定（能不能看、能不能改某一个栈）走 biz.Scope 的方法，
// 这里只管列表。
//
// 两个写法：查询里已经 JOIN 了 provision_stack 用 scopeStacks；子表（运行、计划……）只存 stack_id 的，
// 用 scopeByStack 走主键子查询，列表与计数不必为此多 JOIN 一张表。

// scopeStacks 给已带栈表的查询加上数据范围；alias 是 provision_stack 在查询里的别名。
func scopeStacks(cond *dbx.Cond, alias string, projects []string) {
	if projects == nil {
		return
	}
	cond.And("("+alias+".project_id IS NULL OR "+alias+".project_id = ANY(?::uuid[]))", uuids(projects))
}

// scopeByStack 给带 stack_id 列的子表查询加上数据范围；col 是形如「r.stack_id」的列。
func scopeByStack(cond *dbx.Cond, col string, projects []string) {
	if projects == nil {
		return
	}
	cond.And(col+" IN (SELECT id FROM provision_stack WHERE project_id IS NULL OR project_id = ANY(?::uuid[]))", uuids(projects))
}
