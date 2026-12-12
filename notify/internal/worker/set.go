package worker

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/kit/kitconf"
	"github.com/lanyulei/reborn/backend/kit/loop"
	"github.com/lanyulei/reborn/backend/kit/pluginhost"
	"github.com/lanyulei/reborn/backend/notify/internal/biz"
	"github.com/lanyulei/reborn/backend/notify/internal/conf"

	"github.com/google/wire"
	"google.golang.org/protobuf/types/known/durationpb"
)

// ProviderSet is worker providers.
var ProviderSet = wire.NewSet(NewSet)

// Hooks 指标钩子（server.Metrics 实现；nil 安全）。
type Hooks struct {
	// Recorder 各循环的迭代计数（kit/loop.Recorder）。
	Recorder loop.Recorder
	Observer biz.SendObserver
	// OnBreaker sender 装配后回注熔断只读视图（熔断打开 gauge）。
	OnBreaker func(biz.BreakerView)
}

func (h *Hooks) recorder() loop.Recorder {
	if h == nil {
		return nil
	}
	return h.Recorder
}

// Set 全部后台循环（按角色由 server 层挑选装配）。
type Set struct {
	ConfigRefresher *loop.Loop
	Relay           *loop.Loop // 仅 NATS 骨干（pg 下为 nil）
	Router          *loop.Loop
	Sweeper         *loop.Loop
	Sender          *loop.Loop
	Dlq             *loop.Loop
	Maintenance     *loop.Loop
	// Plugins 渠道插件登记表比对循环；未启用插件运行时为 nil。随 sender 角色启动。
	Plugins *loop.Loop
}

// retention 保留期（kitconf.Retention 的口径）：未设置 = 0（用例取缺省），显式 0 = 不删除（biz.RetainForever）。
func retention(d *durationpb.Duration) time.Duration {
	keep, set := kitconf.Retention(d)
	if set && keep == 0 {
		return biz.RetainForever
	}
	return keep
}

// NewSet 构造循环并注入 conf 参数到各用例；配置快照在此同步完成首次加载
// （失败即装配失败，禁止空配置上线）。
func NewSet(c *conf.Pipeline, cfg *biz.ConfigCache, router *biz.RouterUsecase, sweeper *biz.SweeperUsecase,
	sender *biz.SenderUsecase, dlq *biz.DlqUsecase, maintenance *biz.MaintenanceUsecase, relay *biz.RelayUsecase, locker biz.Locker,
	health biz.ChannelHealthRepo, producerAuth *biz.ProducerAuth, ingress *biz.IngressUsecase, hooks *Hooks, logger *slog.Logger,
	pc *kitconf.Plugin, plugins biz.PluginSyncer, telecom biz.TelecomGuard,
) (*Set, error) {
	sender.WithHealth(health).WithTelecomGuard(telecom)
	if err := cfg.Load(context.Background()); err != nil {
		return nil, fmt.Errorf("initial config load: %w", err)
	}
	rc, sc, dc, mc := c.GetRouter(), c.GetSender(), c.GetDlq(), c.GetMaintenance()
	router.WithOptions(biz.RouterOptions{MaxRouteAttempts: rc.GetMaxRouteAttempts(), MaxAggWindow: kitconf.Dur(rc.GetMaxAggregateWindow(), 5*time.Minute)})
	sender.WithOptions(biz.SenderOptions{
		Lease: kitconf.Dur(sc.GetLease(), 5*time.Minute), SendTimeout: kitconf.Dur(sc.GetSendTimeout(), 3*time.Second),
		MaxSendTimeout: kitconf.Dur(sc.GetMaxSendTimeout(), 10*time.Second),
		RenderTimeout:  kitconf.Dur(sc.GetRenderTimeout(), 100*time.Millisecond), Concurrency: kitconf.Num(sc.GetConcurrency(), 16),
		MaxAttempts: sc.GetMaxAttempts(),
	})
	if hooks != nil && hooks.Observer != nil {
		sender.WithObserver(hooks.Observer)
	}
	if hooks != nil && hooks.OnBreaker != nil {
		hooks.OnBreaker(sender.Breaker())
	}
	rec := hooks.recorder()
	ret := mc.GetRetention()
	// ingress 入参此前从未接线（conf.proto 与 config.yaml 都已公布）：
	//   - pipeline.ingress.clock_skew：HMAC 时间戳允许偏差（防重放窗口）；
	//   - pipeline.maintenance.retention.dedup：按 conf.proto 注释「同时是 ingress 写入的 expire_time」。
	// 两个 With* 都忽略非正值，未配置时保持缺省（5 分钟 / 24 小时）。
	producerAuth.WithClockSkew(kitconf.Dur(c.GetIngress().GetClockSkew(), 5*time.Minute))
	ingress.WithDedupTTL(kitconf.Dur(ret.GetDedup(), 24*time.Hour))
	maintenance.WithPartitionsAhead(kitconf.Num(mc.GetPartitionsAhead(), 2)).WithRetention(biz.Retention{
		Event: retention(ret.GetEvent()), Dispatch: retention(ret.GetDispatch()), DeliveryLog: retention(ret.GetDeliveryLog()),
		Dlq: retention(ret.GetDlq()), Dedup: retention(ret.GetDedup()), AggGroup: retention(ret.GetAggGroup()),
	})

	routerBatch, senderBatch, dlqBatch := kitconf.Num(rc.GetBatchSize(), 500), kitconf.Num(sc.GetBatchSize(), 100), kitconf.Num(dc.GetBatchSize(), 100)
	reapEvery := kitconf.Dur(sc.GetReapInterval(), 30*time.Second)
	var lastReap time.Time

	s := &Set{
		ConfigRefresher: loop.New("config", kitconf.Dur(rc.GetConfigPoll(), 10*time.Second), logger, rec, func(ctx context.Context) (int, error) {
			return 0, cfg.Refresh(ctx)
		}),
		Router: loop.New("router", kitconf.Dur(rc.GetPollInterval(), 200*time.Millisecond), logger, rec, func(ctx context.Context) (int, error) {
			return router.RouteOnce(ctx, routerBatch)
		}),
		Sender: loop.New("sender", kitconf.Dur(sc.GetPollInterval(), 200*time.Millisecond), logger, rec, func(ctx context.Context) (int, error) {
			if time.Since(lastReap) >= reapEvery {
				lastReap = time.Now()
				if n, err := sender.ReapOnce(ctx, senderBatch); err != nil {
					logger.ErrorContext(ctx, "reap expired leases failed", "error", err)
				} else if n > 0 {
					logger.WarnContext(ctx, "expired dispatch leases reaped", "count", n)
				}
			}
			return sender.SendOnce(ctx, senderBatch)
		}),
		Dlq: loop.New("dlq", kitconf.Dur(dc.GetPollInterval(), 5*time.Second), logger, rec, func(ctx context.Context) (int, error) {
			return dlq.ReplayOnce(ctx, dlqBatch)
		}),
	}
	if plugins != nil {
		// 每个实例各自比对（不选主）：插件进程是实例本地的。启动后立即跑第一轮。
		s.Plugins = loop.New("plugin-sync", pluginhost.SyncInterval(pc), logger, rec, plugins.Sync)
	}
	// 选主循环：持锁连接每轮探活（kit/loop.Leader + dbx.TryAdvisoryLock 的探针），连接断即失主并重新竞争。
	sweepLeader := loop.NewLeader(biz.LockSweeper, locker, logger)
	s.Sweeper = loop.New("sweeper", kitconf.Dur(rc.GetSweepInterval(), time.Second), logger, rec, func(ctx context.Context) (int, error) {
		return sweepLeader.Run(ctx, func(ctx context.Context) (int, error) { return sweeper.SweepOnce(ctx, 100) })
	})
	if relay != nil && relay.Enabled() {
		nc := c.GetNats()
		relayBatch := kitconf.Num(nc.GetRelayBatch(), 500)
		s.Relay = loop.New("relay", kitconf.Dur(nc.GetRelayPoll(), 200*time.Millisecond), logger, rec, func(ctx context.Context) (int, error) {
			return relay.RelayOnce(ctx, relayBatch)
		})
	}
	maintLeader := loop.NewLeader(biz.LockMaintenance, locker, logger)
	s.Maintenance = loop.New("maintenance", kitconf.Dur(mc.GetInterval(), time.Hour), logger, rec, func(ctx context.Context) (int, error) {
		return maintLeader.Run(ctx, func(ctx context.Context) (int, error) {
			return 0, maintenance.RunOnce(ctx, time.Now().UTC())
		})
	})
	return s, nil
}
