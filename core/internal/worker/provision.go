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

// NewProvisionLoops 构造资源编排域后台循环。三个循环都是 kit/workq.Drain 的逐行事务：事务内领取一条并锁住它的
// 栈行（SKIP LOCKED），处理与落账同事务提交——每个副本都跑，不需要选主；同一条被两个实例同时处理的结果由
// 条件更新（settle_time IS NULL、计划 / 许可的状态迁移、栈的「在途运行」位）保证与串行一致。
// 循环只做落账、派发已由人批准的计划、过期：没有任何一条会自己产生计划或销毁。
func NewProvisionLoops(settle *bizprovision.SettleUsecase, launch *bizprovision.LaunchUsecase, expire *bizprovision.ExpireUsecase,
	logger *slog.Logger, rec loop.Recorder,
) *ProvisionLoops {
	return &ProvisionLoops{loops: []*loop.Loop{
		loop.New("provision-settle", provisionSettleInterval, logger, rec, settle.Run),
		loop.New("provision-launch", provisionLaunchInterval, logger, rec, launch.Run),
		loop.New("provision-expire", provisionExpireInterval, logger, rec, expire.Run),
	}}
}
