//go:build wireinject
// +build wireinject

// The build tag makes sure the stub is not built in the final build.

package main

import (
	"log/slog"

	"github.com/lanyulei/reborn/backend/kit/kitconf"
	"github.com/lanyulei/reborn/backend/kit/loop"
	"github.com/lanyulei/reborn/backend/kit/netguard"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
	"github.com/lanyulei/reborn/backend/telemetry/internal/conf"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data/adapters"
	"github.com/lanyulei/reborn/backend/telemetry/internal/server"
	"github.com/lanyulei/reborn/backend/telemetry/internal/service"
	"github.com/lanyulei/reborn/backend/telemetry/internal/worker"

	"github.com/go-kratos/kratos/v3/transport"
	"github.com/google/wire"
)

// wireApp 装配 kratos 托管的全部 Server（server.NewServers 已按角色门控）。
func wireApp(*conf.Server, *conf.Data, *conf.Notify, *kitconf.Outbound, *slog.Logger) ([]transport.Server, func(), error) {
	panic(wire.Build(
		server.ProviderSet, wire.Bind(new(loop.Recorder), new(*server.Metrics)), wire.Bind(new(biz.Observer), new(*server.Metrics)),
		data.ProviderSet, adapters.ProviderSet, netguard.Provide,
		biz.ProviderSet, wire.Bind(new(service.Queries), new(*biz.QueryUsecase)), wire.Bind(new(worker.HealthProber), new(*biz.HealthUsecase)),
		service.ProviderSet, worker.ProviderSet,
	))
}
