//go:build wireinject
// +build wireinject

// The build tag makes sure the stub is not built in the final build.

package main

import (
	"log/slog"

	"github.com/lanyulei/reborn/backend/kit/kitconf"

	"github.com/lanyulei/reborn/backend/cicd/internal/biz"
	"github.com/lanyulei/reborn/backend/cicd/internal/conf"
	"github.com/lanyulei/reborn/backend/cicd/internal/data"
	"github.com/lanyulei/reborn/backend/cicd/internal/runner"
	"github.com/lanyulei/reborn/backend/cicd/internal/server"
	"github.com/lanyulei/reborn/backend/cicd/internal/service"
	"github.com/lanyulei/reborn/backend/cicd/internal/worker"

	"github.com/go-kratos/kratos/v3/transport"
	"github.com/google/wire"
)

// wireApp 装配 kratos 托管的全部 Server（server.NewServers 已按角色门控）。
func wireApp(*conf.Server, *conf.Data, *conf.Engine, *conf.Runner, *conf.Notify, runner.AgentVersion, *kitconf.Bus, *slog.Logger) ([]transport.Server, func(), error) {
	panic(wire.Build(server.ProviderSet, data.ProviderSet, biz.ProviderSet, service.ProviderSet, worker.ProviderSet, wire.Bind(new(worker.OutboxKeeper), new(*data.Data))))
}
