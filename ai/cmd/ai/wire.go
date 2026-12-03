//go:build wireinject
// +build wireinject

// The build tag makes sure the stub is not built in the final build.

package main

import (
	"log/slog"

	"github.com/lanyulei/reborn/backend/ai/internal/biz"
	bizagent "github.com/lanyulei/reborn/backend/ai/internal/biz/agent"
	"github.com/lanyulei/reborn/backend/ai/internal/conf"
	"github.com/lanyulei/reborn/backend/ai/internal/data"
	dataagent "github.com/lanyulei/reborn/backend/ai/internal/data/agent"
	dataassistant "github.com/lanyulei/reborn/backend/ai/internal/data/assistant"
	datacore "github.com/lanyulei/reborn/backend/ai/internal/data/core"
	"github.com/lanyulei/reborn/backend/ai/internal/server"
	"github.com/lanyulei/reborn/backend/ai/internal/service"
	"github.com/lanyulei/reborn/backend/ai/internal/worker"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
	"github.com/lanyulei/reborn/backend/kit/loop"

	"github.com/go-kratos/kratos/v3"
	"github.com/google/wire"
)

// wireApp init kratos application.
func wireApp(*conf.Server, *conf.Data, *conf.Plane, *conf.LLM, *conf.Agent, *conf.Complete, *kitconf.Bus, *slog.Logger) (*kratos.App, func(), error) {
	panic(wire.Build(
		server.ProviderSet, wire.Bind(new(loop.Recorder), new(*server.Metrics)), wire.Bind(new(bizagent.Metrics), new(*server.Metrics)),
		data.ProviderSet, dataassistant.ProviderSet, dataagent.ProviderSet, datacore.ProviderSet,
		wire.Bind(new(bizagent.EventGate), new(*data.EventStore)), wire.Bind(new(bizagent.Notifier), new(*data.EventStore)),
		wire.Bind(new(worker.CatalogRefresher), new(*datacore.Client)), wire.Bind(new(worker.OutboxKeeper), new(*data.EventStore)),
		wire.Bind(new(data.CatalogVersioner), new(*datacore.Client)), wire.Bind(new(service.StatusSource), new(*data.Status)),
		biz.ProviderSet, service.ProviderSet, worker.ProviderSet, newApp,
	))
}
