package biz

import "github.com/google/wire"

// ProviderSet is 资源编排域 biz providers。Config 由组合根（internal/biz）从 conf.Provision 构造。
var ProviderSet = wire.NewSet(
	wire.Struct(new(Deps), "*"), NewKernel,
	NewAccountUsecase, NewTemplateUsecase, NewStackUsecase, NewRunUsecase, NewPlanUsecase, NewPermitUsecase,
	NewControlUsecase, NewPendingStateUsecase, NewStateRestoreUsecase, NewRunnerUsecase, NewSettleUsecase, NewLaunchUsecase, NewExpireUsecase,
	NewDriftUsecase, NewCheckUsecase, NewAuditUsecase, NewManagedUsecase,
	NewInventoryUsecase, NewOrphanScanUsecase, NewCIChangeConsumer,
)
