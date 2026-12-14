// Package worker 把 biz 用例包成 kratos 托管的后台循环（kit/loop）：调度器为选主循环，
// 执行器按并发数生成多条循环（每条一次处理一个任务）。角色门控在 server 装配层。
package worker

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/cmdb/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/instance"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
	"github.com/lanyulei/reborn/backend/kit/loop"
	"github.com/lanyulei/reborn/backend/kit/pluginhost"

	"github.com/google/wire"
)

// ProviderSet is worker providers.
var ProviderSet = wire.NewSet(NewSet)

// Set 全部后台循环。
type Set struct {
	Scheduler   *loop.Loop
	Maintenance *loop.Loop
	Workers     []*loop.Loop
	// Plugins 插件登记表比对循环；未启用插件运行时为 nil。随 worker 角色启动。
	Plugins *loop.Loop
}

// NewSet 构造循环并注入 conf 参数到各用例。属主令牌 = 实例 ID（主机名 + 启动随机串，kit/instance）+ 循环序号。
func NewSet(c *conf.Sync, scheduler *biz.SchedulerUsecase, worker *biz.WorkerUsecase, maintenance *biz.MaintenanceUsecase,
	locker loop.Locker, rec loop.Recorder, logger *slog.Logger, pc *kitconf.Plugin, plugins biz.PluginProvider, pushes biz.PushRepo,
) (*Set, error) {
	sc, wc, mc := c.GetScheduler(), c.GetWorker(), c.GetMaintenance()
	maintenance.WithOptions(biz.MaintenanceOptions{
		PartitionsAhead: kitconf.Num(mc.GetPartitionsAhead(), 2),
		// 保留期：未设置取缺省，显式 0 = 不删除 / 不清理（kitconf.Retention 的口径）。
		HistoryRetention: kitconf.RetentionOr(mc.GetHistoryRetention(), 365*24*time.Hour),
		RunRetention:     kitconf.RetentionOr(mc.GetRunRetention(), biz.DefaultRunRetention),
	})
	scheduler.WithOptions(biz.SchedulerOptions{
		StaleMultiplier: sc.GetStaleMultiplier(), StagingRetention: kitconf.Dur(sc.GetStagingRetention(), 24*time.Hour),
		StaleNotifyCycles: sc.GetStaleNotifyCycles(),
	})
	worker.WithOptions(biz.WorkerOptions{
		Lease: kitconf.Dur(wc.GetLease(), 5*time.Minute), CollectTimeout: kitconf.Dur(wc.GetCollectTimeout(), 10*time.Minute), StagingBatch: kitconf.Num(wc.GetStagingBatch(), 500),
	})
	worker.WithPlugins(plugins)
	worker.WithPushes(pushes)
	prefix := instance.ID(0)

	leader := loop.NewLeader(cmdbcontract.LockScheduler, locker, logger)
	s := &Set{
		Scheduler: loop.New("scheduler", kitconf.Dur(sc.GetPollInterval(), 10*time.Second), logger, rec, func(ctx context.Context) (int, error) {
			return leader.Run(ctx, func(ctx context.Context) (int, error) { return scheduler.TickOnce(ctx, time.Now()) })
		}),
	}
	maintLeader := loop.NewLeader(cmdbcontract.LockMaintenance, locker, logger)
	s.Maintenance = loop.New("maintenance", kitconf.Dur(mc.GetInterval(), time.Hour), logger, rec, func(ctx context.Context) (int, error) {
		return maintLeader.Run(ctx, func(ctx context.Context) (int, error) { return 0, maintenance.RunOnce(ctx, time.Now().UTC()) })
	})
	concurrency := kitconf.Num(wc.GetConcurrency(), 2)
	for i := range concurrency {
		token := fmt.Sprintf("%s-%d", prefix, i)
		s.Workers = append(s.Workers, loop.New(fmt.Sprintf("worker-%d", i), kitconf.Dur(wc.GetPollInterval(), 2*time.Second), logger, rec, func(ctx context.Context) (int, error) {
			return worker.RunOnce(ctx, token)
		}))
	}
	if plugins != nil {
		// 每个实例各自比对（不选主）：插件进程是实例本地的。启动后立即跑第一轮。
		s.Plugins = loop.New("plugin-sync", pluginhost.SyncInterval(pc), logger, rec, plugins.Sync)
	}
	return s, nil
}
