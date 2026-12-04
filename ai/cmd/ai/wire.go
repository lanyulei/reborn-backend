//go:build wireinject
// +build wireinject

// The build tag makes sure the stub is not built in the final build.

package main

import (
	"log/slog"

	"github.com/lanyulei/reborn/backend/ai/internal/biz"
	bizcomplete "github.com/lanyulei/reborn/backend/ai/internal/biz/complete"
	"github.com/lanyulei/reborn/backend/ai/internal/conf"
	"github.com/lanyulei/reborn/backend/ai/internal/data"
	dataassistant "github.com/lanyulei/reborn/backend/ai/internal/data/assistant"
	datacomplete "github.com/lanyulei/reborn/backend/ai/internal/data/complete"
	datacore "github.com/lanyulei/reborn/backend/ai/internal/data/core"
	"github.com/lanyulei/reborn/backend/ai/internal/server"
	"github.com/lanyulei/reborn/backend/ai/internal/service"
	"github.com/lanyulei/reborn/backend/ai/internal/worker"
	"github.com/lanyulei/reborn/backend/kit/loop"

	"github.com/go-kratos/kratos/v3"
	"github.com/google/wire"
)

// wireApp init kratos application.
func wireApp(*conf.Server, *conf.Data, *conf.Plane, *conf.LLM, *conf.Complete, *slog.Logger) (*kratos.App, func(), error) {
	panic(wire.Build(
		server.ProviderSet, wire.Bind(new(loop.Recorder), new(*server.Metrics)), wire.Bind(new(bizcomplete.Metrics), new(*server.Metrics)),
		data.ProviderSet, dataassistant.ProviderSet, datacomplete.ProviderSet, datacore.ProviderSet,
		wire.Bind(new(worker.CatalogRefresher), new(*datacore.Client)),
		wire.Bind(new(data.CatalogVersioner), new(*datacore.Client)), wire.Bind(new(service.StatusSource), new(*data.Status)),
		biz.ProviderSet, service.ProviderSet, worker.ProviderSet, newApp,
	))
}
