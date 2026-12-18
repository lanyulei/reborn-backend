package worker

import (
	"log/slog"
	"time"

	bizprovision "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/events"
	"github.com/lanyulei/reborn/backend/kit/eventbus/natsbus"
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
	// provisionInventoryInterval 登记兜底循环的周期：执行落账到资源清单写进资源管理最多等这么久。
	provisionInventoryInterval = 30 * time.Second
	// provisionOrphanScanInterval 孤儿扫描循环的周期：每个云账号自己的扫描间隔（30 分钟）在领取语句里判定。
	provisionOrphanScanInterval = time.Minute
)

// ProvisionLoops 资源编排域后台循环与事件总线消费者。
type ProvisionLoops struct {
	loops     []*loop.Loop
	consumers []transport.Server
}

// Servers 以 transport.Server 形式返回各循环与消费者，交给 kratos.App 托管。
func (l *ProvisionLoops) Servers() []transport.Server {
	out := make([]transport.Server, 0, len(l.loops)+len(l.consumers))
	for _, lp := range l.loops {
		out = append(out, lp)
	}
	return append(out, l.consumers...)
}

// ProvisionUsecases 资源编排域各后台循环背后的用例（wire.Struct 填充）。
type ProvisionUsecases struct {
	Settle     *bizprovision.SettleUsecase
	Launch     *bizprovision.LaunchUsecase
	Expire     *bizprovision.ExpireUsecase
	Check      *bizprovision.CheckUsecase
	Audit      *bizprovision.AuditUsecase
	Inventory  *bizprovision.InventoryUsecase
	OrphanScan *bizprovision.OrphanScanUsecase
	// Bus 事件总线（nil = 未接入：资源管理里受管资源的属性变化不触发核对，定时核对照常）；CIChange 其消费者。
	Bus      *natsbus.Bus
	CIChange *bizprovision.CIChangeConsumer
}

// NewProvisionLoops 构造资源编排域后台循环。落账、派发、过期、核对、审计、登记兜底六个循环都是 kit/workq.Drain 的
// 逐行事务：事务内领取一条并锁住它的栈行（审计事件锁的是事件行，登记兜底锁的是云账号行；SKIP LOCKED），处理与
// 落账同事务提交——每个副本都跑，不需要选主；同一条被两个实例同时处理的结果由条件更新（settle_time IS NULL、
// 计划 / 许可的状态迁移、栈的「在途运行」位、审计事件的结论）保证与串行一致。孤儿扫描按云账号领取（领取即推进
// 扫描时间，一条语句），登记与清理在各栈的行锁内。
// 没有任何一条循环会自己产生计划或销毁：落账、派发已由人批准的计划、过期之外，核对循环只提交只读核对，
// 审计、登记兜底、孤儿扫描只改平台自己的记录（漂移项、栈的状态与档位、资源管理的登记）。
// 接入总线后另有一个消费者：资源管理的云采集对账改了受管资源的属性时请求一次只读核对（幂等，门闩去重）。
func NewProvisionLoops(uc ProvisionUsecases, logger *slog.Logger, rec loop.Recorder) (*ProvisionLoops, error) {
	l := &ProvisionLoops{loops: []*loop.Loop{
		loop.New("provision-settle", provisionSettleInterval, logger, rec, uc.Settle.Run),
		loop.New("provision-launch", provisionLaunchInterval, logger, rec, uc.Launch.Run),
		loop.New("provision-expire", provisionExpireInterval, logger, rec, uc.Expire.Run),
		loop.New("provision-check", provisionCheckInterval, logger, rec, uc.Check.Run),
		loop.New("provision-audit", provisionAuditInterval, logger, rec, uc.Audit.Run),
		loop.New("provision-inventory", provisionInventoryInterval, logger, rec, uc.Inventory.Run),
		loop.New("provision-orphan-scan", provisionOrphanScanInterval, logger, rec, uc.OrphanScan.Run),
	}}
	// 不保序：事件只是唤醒，请求核对是幂等的。只订阅数据面发的那一路（带云上标识）；core 自己的资源写路径
	// 改不了受管资源由栈声明的内容。
	ciChange, err := subscribe(uc.Bus, natsbus.Subscription{
		Name: bizprovision.CIChangeConsumerName, Filter: []string{eventbus.Subject(events.ProducerCore, events.TopicCmdbCISynced)},
		Handler: uc.CIChange.Handle, AckWait: time.Minute, Batch: 100,
	})
	if err != nil {
		return nil, err
	}
	if ciChange != nil {
		l.consumers = append(l.consumers, ciChange)
	}
	return l, nil
}
