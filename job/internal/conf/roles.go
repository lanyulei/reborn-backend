package conf

import (
	kitroles "github.com/lanyulei/reborn/backend/kit/roles"
)

// 角色名。
const (
	// RoleEngine 执行引擎：执行节点协议、租约清扫、日志清理（需要数据库与主密钥）。
	RoleEngine = "engine"
	// RoleRunner 执行节点：领取任务并运行 Ansible（不连接数据库、不持有主密钥）。
	RoleRunner = "runner"
)

// AllRoles 全部角色（固定顺序，日志用）。
var AllRoles = []string{RoleEngine, RoleRunner}

// Roles 启用的角色集合（kit/roles.Set）。
type Roles = kitroles.Set

// NewRoles 解析角色：环境变量 SERVER_ROLES 优先，其次 server.roles，两者皆空 = 全部角色；
// 未知角色名直接装配失败。
func NewRoles(c *Server) (Roles, error) {
	set, _, err := kitroles.Resolve(c.GetRoles(), AllRoles...)
	if err != nil {
		return nil, err
	}
	return set, nil
}
