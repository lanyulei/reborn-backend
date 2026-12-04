// Package server 构造传输层与后台 worker 的装配：角色门控（SERVER_ROLES）、
// HTTP 服务器、HMAC 鉴权中间件、健康检查与指标端点。
package server

import (
	"log/slog"
	"strings"

	kitroles "github.com/lanyulei/reborn/backend/kit/roles"
	"github.com/lanyulei/reborn/backend/notify/internal/conf"
)

// 角色名（设计 §2.3；relay 保留给 NATS 骨干）。
const (
	RoleAPI         = "api"
	RoleRelay       = "relay"
	RoleRouter      = "router"
	RoleSender      = "sender"
	RoleDlqWorker   = "dlqworker"
	RoleMaintenance = "maintenance"
)

// allRoles 全部角色（固定顺序，日志用）。
var allRoles = []string{RoleAPI, RoleRelay, RoleRouter, RoleSender, RoleDlqWorker, RoleMaintenance}

// Roles 启用的角色集合（kit/roles.Set）。
type Roles = kitroles.Set

// NewRoles 解析角色：环境变量 SERVER_ROLES 优先，其次 server.roles（旧键 pipeline.roles 仍被读取、启动 WARN），
// 全部为空 = 全部角色。未知角色名直接装配失败（此前静默忽略：`SERVER_ROLES=sendr` 会起一个只有 HTTP 的进程，
// 看似健康却不发送）。
func NewRoles(s *conf.Server, c *conf.Pipeline, logger *slog.Logger) (Roles, error) {
	set, explicit, err := kitroles.Resolve(kitroles.Legacy(logger, s.GetRoles(), c.GetRoles(), "pipeline.roles"), allRoles...)
	if err != nil {
		return nil, err
	}
	// 缺省全角色只在 nats 骨干下含 relay（pg 下 relay 为 no-op，不加）。
	if !explicit && !strings.EqualFold(strings.TrimSpace(c.GetBackbone()), "nats") {
		delete(set, RoleRelay)
	}
	return set, nil
}
