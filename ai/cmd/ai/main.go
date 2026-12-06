// Package main 组装 AI 数据面：启动流程在 kit/bootstrap.Run（配置、日志、密钥核对、kratos App），
// 这里只给出服务名与 wire 注入（待核对的密钥由 conf.Bootstrap.SharedKeys 声明），不含业务分支。
package main

import (
	"log/slog"

	"github.com/lanyulei/reborn/backend/ai/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/bootstrap"

	"github.com/go-kratos/kratos/v3/transport"
)

// go build -ldflags "-X main.Name=... -X main.Version=..."
var (
	// Name is the name of the compiled software.
	Name = "ai"
	// Version is the version of the compiled software.
	Version string
)

func main() {
	bootstrap.Run(bootstrap.Options{Name: Name, Version: Version}, func(bc *conf.Bootstrap) (bootstrap.Plan, error) {
		return bootstrap.Plan{
			DSN: bc.GetData().GetDatabase().GetSource(),
			Servers: func(logger *slog.Logger) ([]transport.Server, func(), error) {
				return wireApp(bc.Server, bc.Data, bc.Plane, bc.Llm, bc.Complete, bc.Notify, bc.Embedding, bc.Outbound, logger)
			},
		}, nil
	})
}
