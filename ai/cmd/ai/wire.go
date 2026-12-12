//go:build wireinject
// +build wireinject

// The build tag makes sure the stub is not built in the final build.

package main

import (
	"log/slog"

	"github.com/lanyulei/reborn/backend/ai/internal/biz"
	bizassistant "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	bizcomplete "github.com/lanyulei/reborn/backend/ai/internal/biz/complete"
	"github.com/lanyulei/reborn/backend/ai/internal/biz/runner"
	"github.com/lanyulei/reborn/backend/ai/internal/conf"
	"github.com/lanyulei/reborn/backend/ai/internal/data"
	dataassistant "github.com/lanyulei/reborn/backend/ai/internal/data/assistant"
	datacomplete "github.com/lanyulei/reborn/backend/ai/internal/data/complete"
	datacore "github.com/lanyulei/reborn/backend/ai/internal/data/core"
	datarunner "github.com/lanyulei/reborn/backend/ai/internal/data/runner"
	"github.com/lanyulei/reborn/backend/ai/internal/server"
	"github.com/lanyulei/reborn/backend/ai/internal/service"
	"github.com/lanyulei/reborn/backend/ai/internal/worker"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
	"github.com/lanyulei/reborn/backend/kit/loop"
	"github.com/lanyulei/reborn/backend/kit/netguard"

	"github.com/go-kratos/kratos/v3/transport"
	"github.com/google/wire"
)

// wireApp 装配 kratos 托管的全部 Server（server.NewServers 已按角色门控）。
func wireApp(*conf.Server, *conf.Data, *conf.Plane, *conf.LLM, *conf.Complete, *conf.Notify, *conf.Embedding, *kitconf.Outbound, *slog.Logger) ([]transport.Server, func(), error) {
	panic(wire.Build(
		server.ProviderSet, wire.Bind(new(loop.Recorder), new(*server.Metrics)), wire.Bind(new(bizcomplete.Metrics), new(*server.Metrics)),
		wire.Bind(new(bizassistant.Metrics), new(*server.Metrics)),
		data.ProviderSet, dataassistant.ProviderSet, datarunner.ProviderSet, datacomplete.ProviderSet, datacore.ProviderSet,
		wire.Bind(new(worker.CatalogRefresher), new(*datacore.Client)),
		wire.Bind(new(data.CatalogVersioner), new(*datacore.Client)), wire.Bind(new(service.StatusSource), new(*data.Status)),
		wire.Bind(new(service.MCPDiscoverer), new(*dataassistant.MCPClient)),
		wire.Bind(new(runner.SpecSource), new(*datacore.Client)), wire.Bind(new(worker.AgentRunner), new(*runner.Host)),
		biz.ProviderSet, service.ProviderSet, worker.ProviderSet, netguard.Provide,
	))
}
