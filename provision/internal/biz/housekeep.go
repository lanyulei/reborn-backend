package biz

import (
	"context"
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/kit/loop"
)

const (
	// LeaseExpiredReason 租约到期时写入 provision_run.error 的原因。
	LeaseExpiredReason = "执行节点失联：租约到期未续，执行可能仍在进行；已停止派发会写状态的运行，请在围栏期过后发起只读核对"
	// DefaultLogRetention 缺省的日志与进度事件保留期（90 天）。
	DefaultLogRetention = 90 * 24 * time.Hour
	// planFileRetention 计划结束之后，它的计划文件再保留多久。
	planFileRetention = 7 * 24 * time.Hour
	// sweepBatch 单轮清扫的运行数上限（清满即连续执行）。
	sweepBatch = 200
	// purgeBatch 单条语句删除的日志块 / 事件数上限；planFileBatch 单条语句删除的计划文件数上限（每份至多 32MiB）。
	purgeBatch    = 2000
	planFileBatch = 50
	// purgeBudget / purgeStatements 一轮清理的时间与语句预算：积压超过它的留给后续轮次（循环在删到东西时立即续跑）。
	purgeBudget     = 20 * time.Second
	purgeStatements = 50
)

// HousekeepOptions 后台清理参数。
type HousekeepOptions struct {
	// LogRetention 日志与进度事件的保留期；0 = 永久保留。
	LogRetention time.Duration
	// SweepGrace 进程启动后多久之内不做租约清扫；0 = 不设。装配时取租约时长：引擎全体停机超过一个租约后
	// 重新启动时，库里所有执行中的租约都已过期，而节点还没来得及重连上报——立刻清扫会把它们全部判为结果未知，
	// 而结果未知的运行不会恢复。等一个租约，仍在跑的节点足以续上。
	SweepGrace time.Duration
	// Clock 取当前时刻（只用于上面的启动宽限，不参与任何到期判定）；nil = time.Now。
	Clock func() time.Time
}

// HousekeepUsecase 后台清理：租约清扫与保留期清理。
type HousekeepUsecase struct {
	sweeps       SweepRepo
	purges       PurgeRepo
	obs          Observer
	log          *slog.Logger
	logRetention time.Duration
	clock        func() time.Time
	sweepFrom    time.Time // 此刻之前不清扫
}

// NewHousekeepUsecase new a HousekeepUsecase（保留期取缺省值，WithOptions 覆盖）。
func NewHousekeepUsecase(sweeps SweepRepo, purges PurgeRepo, obs Observer, logger *slog.Logger) *HousekeepUsecase {
	return &HousekeepUsecase{sweeps: sweeps, purges: purges, obs: obs, log: logger, logRetention: DefaultLogRetention, clock: time.Now}
}

// WithOptions 注入参数（装配阶段调用一次，非并发安全）。
func (uc *HousekeepUsecase) WithOptions(o HousekeepOptions) {
	uc.logRetention = max(o.LogRetention, 0)
	uc.clock = time.Now
	if o.Clock != nil {
		uc.clock = o.Clock
	}
	uc.sweepFrom = time.Time{}
	if o.SweepGrace > 0 {
		uc.sweepFrom = uc.clock().Add(o.SweepGrace)
	}
}

// SweepLeases 把租约到期未续的运行置为结果未知并释放栈锁，返回条数。绝不重新排队或自动重跑：节点可能只是
// 与引擎失联，执行仍在往云上写；重复创建云资源比结果未知更糟。会写状态的运行同时给栈设围栏期（到运行的最迟
// 结束时间为止不再派发会写状态的运行）。
func (uc *HousekeepUsecase) SweepLeases(ctx context.Context) (int, error) {
	if uc.clock().Before(uc.sweepFrom) {
		return 0, nil // 启动宽限期内（见 HousekeepOptions.SweepGrace）
	}
	n, err := uc.sweeps.ExpireLeases(ctx, LeaseExpiredReason, sweepBatch)
	if err != nil {
		return 0, err
	}
	if n > 0 {
		uc.obs.AddRuns(ctx, EventLeaseExpired, n)
		uc.log.WarnContext(ctx, "run leases expired, marked unknown", "count", n)
	}
	return n, nil
}

// Purge 保留期清理：结束超过保留期的运行的日志块与进度事件（保留期为 0 时不删），以及计划结束超过 7 天的
// 计划文件。分批删除，一轮只在预算之内做；有积压时返回的条数大于零，循环随即续跑，不会只删最前面的一批。
// 状态版本不在这里清理。
func (uc *HousekeepUsecase) Purge(ctx context.Context) (int, error) {
	total := 0
	if uc.logRetention > 0 {
		n, err := loop.PurgeBatched(ctx, loop.PurgeOptions{Batch: purgeBatch, MaxStatements: purgeStatements, Budget: purgeBudget},
			func(ctx context.Context) (int, error) { return uc.purges.PurgeLogs(ctx, uc.logRetention, purgeBatch) },
			func(ctx context.Context) (int, error) { return uc.purges.PurgeEvents(ctx, uc.logRetention, purgeBatch) },
		)
		total += n
		if err != nil {
			return total, err
		}
	}
	n, err := loop.PurgeBatched(ctx, loop.PurgeOptions{Batch: planFileBatch, MaxStatements: purgeStatements, Budget: purgeBudget},
		func(ctx context.Context) (int, error) {
			return uc.purges.PurgePlanFiles(ctx, planFileRetention, planFileBatch)
		},
	)
	total += n
	if err != nil {
		return total, err
	}
	if total > 0 {
		uc.log.InfoContext(ctx, "expired run logs, events and plan files purged", "rows", total)
	}
	return total, nil
}
