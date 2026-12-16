// Package main 组装资源编排执行引擎 / 执行节点：启动流程在 kit/bootstrap.Run（配置、日志、密钥核对、kratos App），
// 这里只给出服务名与 wire 注入（待核对的密钥由 conf.Bootstrap.SharedKeys 声明），不含业务分支。
package main

import (
	"log/slog"

	"github.com/lanyulei/reborn/backend/kit/bootstrap"
	"github.com/lanyulei/reborn/backend/provision/internal/conf"
	"github.com/lanyulei/reborn/backend/provision/internal/server"

	"github.com/go-kratos/kratos/v3/transport"
)

// go build -ldflags "-X main.Name=... -X main.Version=..."
var (
	// Name is the name of the compiled software.
	Name = "provision"
	// Version is the version of the compiled software.
	Version string
)

func main() {
	bootstrap.Run(bootstrap.Options{Name: Name, Version: Version}, func(bc *conf.Bootstrap) (bootstrap.Plan, error) {
		plan := bootstrap.Plan{Servers: func(logger *slog.Logger) ([]transport.Server, func(), error) {
			return wireApp(bc.Server, bc.Data, bc.Engine, bc.Runner, bc.Notify, server.AgentVersion(Version), logger)
		}}
		// 共享密钥核对仅 engine 角色（纯执行节点不连接数据库、不持有主密钥）：不给 DSN 即不连库核对。
		roles, err := conf.NewRoles(bc.GetServer())
		if err != nil {
			return plan, err
		}
		if roles.Has(conf.RoleEngine) {
			plan.DSN = bc.GetData().GetDatabase().GetSource()
		}
		plan.Roles = roles.List(conf.AllRoles()...)
		// 停机总时限随执行节点配置走（排空不中断执行中的运行）；纯引擎取缺省。
		plan.StopTimeout, err = server.StopTimeout(roles, bc.GetRunner())
		return plan, err
	})
}
