package biz

import "github.com/google/wire"

// ProviderSet is cmdb 域 biz providers。
var ProviderSet = wire.NewSet(wire.Struct(new(ModelDeps), "*"), NewModelUsecase, wire.Struct(new(CIDeps), "*"), NewCIUsecase, NewRelationUsecase, NewScopeUsecase, NewSyncUsecase, wire.Struct(new(InsightDeps), "*"), NewInsightUsecase, NewEnvUsecase, NewContainerSyncUsecase, NewPlatformSourceUsecase, wire.Bind(new(EnvChecker), new(*EnvUsecase)))
