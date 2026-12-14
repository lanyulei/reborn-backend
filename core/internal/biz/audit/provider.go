package biz

import "github.com/google/wire"

// ProviderSet is audit 域 biz providers。模块清单（Modules）由组合根（internal/biz/audit_modules.go）提供。
var ProviderSet = wire.NewSet(NewEventUsecase)
