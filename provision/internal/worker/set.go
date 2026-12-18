// Package worker 把 biz 的后台用例包成 kratos 托管的循环（kit/loop）：租约清扫、未采纳状态的采纳、保留期清理。
// 只随 engine 角色运行；角色门控在 server 装配层。
package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/kit/kitconf"
	"github.com/lanyulei/reborn/backend/kit/loop"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"
	"github.com/lanyulei/reborn/backend/provision/internal/conf"

	"github.com/google/wire"
)

// ProviderSet is worker providers.
var ProviderSet = wire.NewSet(NewSet, wire.Struct(new(Usecases), "*"))

// Set engine 角色的全部后台循环。
type Set struct {
	// Engine 租约清扫与未采纳状态的采纳（每个实例都跑，语句幂等）、保留期清理与审计拉取 / 清理（advisory lock 选主）。
	Engine []*loop.Loop
}

// conf.proto 注明的缺省值。
const (
	defaultSweepInterval = 5 * time.Second
	defaultAdoptInterval = 5 * time.Second
	defaultPurgeInterval = time.Hour
	// lockPurge 保留期清理的选主锁键；lockAudit 云操作审计日志拉取的选主锁键；lockAuditPurge 审计事件过期清理的
	// 选主锁键（仅引擎使用）。一个循环一把：loop.Leader 非并发安全，只能由单个循环驱动。
	lockPurge      = "provision:purge"
	lockAudit      = "provision:audit"
	lockAuditPurge = "provision:audit-purge"
)

// Usecases 循环要包的用例（参数超过六个，改收结构体）。
type Usecases struct {
	Runners   *biz.RunnerUsecase
	States    *biz.StateUsecase
	Restores  *biz.RestoreUsecase
	Housekeep *biz.HousekeepUsecase
	Audit     *biz.AuditUsecase
}

// NewSet 构造循环并把 conf 参数（未设置或 ≤0 取缺省值）注入各用例。
//
// 租约清扫与采纳不选主：前者是单语句条件更新 + SKIP LOCKED，后者每份一个事务、SKIP LOCKED 取行并由栈行锁串行化，
// 多实例并发执行结果一致，且任一实例存活即可及时处理。保留期清理是成批删除，选主只为省重复劳动（语句同样幂等）。
//
// 审计日志拉取选主：同一时刻只让一个实例去查云（两家云的审计查询都限速），游标也只由它推进；即使主从切换时
// 两个实例各拉了一次，事件按唯一键去重、游标只进不退，结果不变。审计事件的过期清理有自己的选主锁：
// loop.Leader 非并发安全（持锁标记与专用连接没有互斥保护），两个循环共用一个会在各自的 goroutine 里同时读写它。
//
// 连接数（§8）：每个 Leader 持锁时占一条专用数据库连接（会话级 advisory lock）。三把锁可能落在同一个实例上，
// 一个引擎实例在连接池之外至多多占 3 条（保留期清理、审计拉取、审计清理各一条）；全集群合计恒为 3 条。
func NewSet(c *conf.Engine, uc Usecases, locker loop.Locker, rec loop.Recorder, logger *slog.Logger) *Set {
	runners, states, restores, housekeep := uc.Runners, uc.States, uc.Restores, uc.Housekeep
	if p := c.GetParallelism(); p != 0 && (p < 1 || p > 64) {
		logger.Warn("provision engine: parallelism outside 1-64 is ignored", "value", p)
	}
	runners.WithOptions(biz.RunnerOptions{
		Lease: c.GetLease().AsDuration(), StopGrace: c.GetStopGrace().AsDuration(), Parallelism: c.GetParallelism(),
	})
	// log_retention：未设置取缺省，显式 0s = 永久保留（kitconf.Retention 的口径）。
	// 启动后一个租约之内不清扫：给引擎停机期间仍在跑的节点留出续租的时间（失联的运行不会恢复，宁可晚判）。
	housekeep.WithOptions(biz.HousekeepOptions{
		LogRetention: kitconf.RetentionOr(c.GetLogRetention(), biz.DefaultLogRetention),
		SweepGrace:   runners.Lease(),
	})

	uc.Audit.WithOptions(biz.AuditOptions{Retention: kitconf.RetentionOr(c.GetAuditRetention(), biz.DefaultAuditRetention)})

	purgeLeader := loop.NewLeader(lockPurge, locker, logger)
	auditLeader := loop.NewLeader(lockAudit, locker, logger)
	auditPurgeLeader := loop.NewLeader(lockAuditPurge, locker, logger)
	return &Set{Engine: []*loop.Loop{
		loop.New("lease-sweep", kitconf.Dur(c.GetSweepInterval(), defaultSweepInterval), logger, rec, housekeep.SweepLeases),
		loop.New("pending-adopt", kitconf.Dur(c.GetAdoptInterval(), defaultAdoptInterval), logger, rec, states.AdoptApproved),
		// 状态版本恢复与采纳未采纳状态同一节奏：都是「人批准之后、栈空闲时写一个新的状态版本」。
		loop.New("state-restore", kitconf.Dur(c.GetAdoptInterval(), defaultAdoptInterval), logger, rec, restores.RestoreApproved),
		loop.New("purge", kitconf.Dur(c.GetPurgeInterval(), defaultPurgeInterval), logger, rec, func(ctx context.Context) (int, error) {
			return purgeLeader.Run(ctx, housekeep.Purge)
		}),
		loop.New("audit-pull", kitconf.Dur(c.GetAuditInterval(), biz.DefaultAuditInterval), logger, rec, func(ctx context.Context) (int, error) {
			return auditLeader.Run(ctx, uc.Audit.Pull)
		}),
		loop.New("audit-purge", kitconf.Dur(c.GetPurgeInterval(), defaultPurgeInterval), logger, rec, func(ctx context.Context) (int, error) {
			return auditPurgeLeader.Run(ctx, uc.Audit.Purge)
		}),
	}}
}
