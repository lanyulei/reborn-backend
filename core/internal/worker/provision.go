package worker

import (
	"log/slog"
	"time"

	bizprovision "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	"github.com/lanyulei/reborn/backend/kit/loop"

	"github.com/go-kratos/kratos/v3/transport"
)

const (
	// provisionSettleInterval 落账循环的周期：运行结束到栈状态与计划反映出来最多等这么久；有积压时连续处理。
	provisionSettleInterval = 3 * time.Second
	// provisionLaunchInterval 派发循环的周期：已批准的计划过了冷静期后最多等这么久开始执行。
	provisionLaunchInterval = 5 * time.Second
	// provisionExpireInterval 过期循环的周期（计划与销毁许可的有效期以小时计，不需要更勤）。
	provisionExpireInterval = time.Minute
	// provisionCheckInterval 核对循环的周期：事件请求的核对最多等这么久提交；定时核对的到期判定以小时计。
	provisionCheckInterval = 30 * time.Second
	// provisionAuditInterval 审计事件处理循环的周期：引擎入库的事件最多等这么久得出结论（外部写操作 → 锁定栈）。
	provisionAuditInterval = 15 * time.Second
)

// ProvisionLoops 资源编排域后台循环。
type ProvisionLoops struct {
	loops []*loop.Loop
}

// Servers 以 transport.Server 形式返回各循环，交给 kratos.App 托管。
func (l *ProvisionLoops) Servers() []transport.Server {
	out := make([]transport.Server, 0, len(l.loops))
	for _, lp := range l.loops {
		out = append(out, lp)
	}
	return out
}

// ProvisionUsecases 资源编排域各后台循环背后的用例（wire.Struct 填充）。
type ProvisionUsecases struct {
	Settle *bizprovision.SettleUsecase
	Launch *bizprovision.LaunchUsecase
	Expire *bizprovision.ExpireUsecase
	Check  *bizprovision.CheckUsecase
	Audit  *bizprovision.AuditUsecase
}

// NewProvisionLoops 构造资源编排域后台循环。五个循环都是 kit/workq.Drain 的逐行事务：事务内领取一条并锁住它的
// 栈行（审计事件锁的是事件行；SKIP LOCKED），处理与落账同事务提交——每个副本都跑，不需要选主；同一条被两个实例
// 同时处理的结果由条件更新（settle_time IS NULL、计划 / 许可的状态迁移、栈的「在途运行」位、审计事件的结论）
// 保证与串行一致。
// 没有任何一条循环会自己产生计划或销毁：落账、派发已由人批准的计划、过期之外，核对循环只提交只读核对，
// 审计循环只改平台自己的记录（漂移项、栈的状态与档位）。
func NewProvisionLoops(uc ProvisionUsecases, logger *slog.Logger, rec loop.Recorder) *ProvisionLoops {
	return &ProvisionLoops{loops: []*loop.Loop{
		loop.New("provision-settle", provisionSettleInterval, logger, rec, uc.Settle.Run),
		loop.New("provision-launch", provisionLaunchInterval, logger, rec, uc.Launch.Run),
		loop.New("provision-expire", provisionExpireInterval, logger, rec, uc.Expire.Run),
		loop.New("provision-check", provisionCheckInterval, logger, rec, uc.Check.Run),
		loop.New("provision-audit", provisionAuditInterval, logger, rec, uc.Audit.Run),
	}}
}
