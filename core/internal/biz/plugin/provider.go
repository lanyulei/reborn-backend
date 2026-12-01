package biz

import "github.com/google/wire"

// ProviderSet is plugin 域 biz providers。各分组的引用检查器（[]UsageChecker）由组合根
// （internal/biz/biz.go 的 NewPluginUsageCheckers）装配：本域不 import 其他业务域。
var ProviderSet = wire.NewSet(NewBundleUsecase)
