// Package main 组装持续交付执行引擎 / 执行节点：启动流程在 kit/bootstrap.Run（配置、日志、密钥核对、kratos App），
// 这里只给出服务名与 wire 注入（待核对的密钥由 conf.Bootstrap.SharedKeys 声明），不含业务分支。
package main

import (
	"log/slog"

	"github.com/lanyulei/reborn/backend/cicd/internal/conf"
	"github.com/lanyulei/reborn/backend/cicd/internal/runner"
	"github.com/lanyulei/reborn/backend/cicd/internal/server"
	"github.com/lanyulei/reborn/backend/kit/bootstrap"

	"github.com/go-kratos/kratos/v3/transport"
)

// go build -ldflags "-X main.Name=... -X main.Version=..."
var (
	// Name is the name of the compiled software.
	Name = "cicd"
	// Version is the version of the compiled software.
	Version string
)

func main() {
	bootstrap.Run(bootstrap.Options{Name: Name, Version: Version}, func(bc *conf.Bootstrap) (bootstrap.Plan, error) {
		plan := bootstrap.Plan{Servers: func(logger *slog.Logger) ([]transport.Server, func(), error) {
			return wireApp(bc.Server, bc.Data, bc.Engine, bc.Runner, bc.Notify, runner.AgentVersion(Version), bc.Bus, logger)
		}}
		// 共享密钥核对仅 engine 角色（纯执行节点不连接数据库、不持有主密钥）：不给 DSN 即不连库核对。
		roles, err := conf.NewRoles(bc.GetServer())
		if err != nil {
			return plan, err
		}
		if roles.Has(conf.RoleEngine) {
			plan.DSN = bc.GetData().GetDatabase().GetSource()
		}
		plan.Roles = roles.List(conf.AllRoles...)
		// 停机总时限随执行节点配置走（drain_timeout + cancel_grace + 收尾）：缺省 30s 会把跑得久的作业在 30s 时硬停止。
		plan.StopTimeout, err = server.StopTimeout(roles, bc.GetRunner(), runner.AgentVersion(Version))
		return plan, err
	})
}
