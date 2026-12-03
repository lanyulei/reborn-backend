package aiplane

import "github.com/google/wire"

// ProviderSet is AI 网关域 biz providers。Deps 由 wire.Struct 装配：Plane 来自 internal/pkg/aiplane，system 域的
// 令牌 / 授权 / 账号与 incident / knowledge 的窄接口由组合根（internal/biz/aiplane_adapters.go）适配。
var ProviderSet = wire.NewSet(wire.Struct(new(Deps), "*"), NewPlaneUsecase, NewCompleter, NewAlertConsumer)
