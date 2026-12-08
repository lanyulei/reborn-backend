// Package worker 把 biz 用例包成 kratos 托管的后台循环（kit/loop）：规划器侧为选主循环
// （任务物化、数据源探活、维护、自监控检测），评估器侧按并发数生成评估循环与记录规则循环、外加一条
// 事件指令循环；心跳循环不分角色。角色门控在 server 装配层。
package worker

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/kit/eventbus/natsbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/pgoutbox"
	"github.com/lanyulei/reborn/backend/kit/netguard"

	"github.com/lanyulei/reborn/backend/kit/kitconf"
	"github.com/lanyulei/reborn/backend/kit/loop"
	"github.com/lanyulei/reborn/backend/kit/monitorcontract"
	"github.com/lanyulei/reborn/backend/monitor/internal/biz"
	"github.com/lanyulei/reborn/backend/monitor/internal/conf"

	"github.com/go-kratos/kratos/v3/transport"
	"github.com/google/wire"
)

// ProviderSet is worker providers.
var ProviderSet = wire.NewSet(NewUsecases, NewSet, wire.Struct(new(BusRelay), "*"))

// Set 全部后台循环，按角色分组；server.NewServers 据此门控。
type Set struct {
	// Planner 规划器角色的循环：任务物化、数据源探活、维护、自监控检测（各自经 advisory lock 选主）。
	Planner []*loop.Loop
	// Evaluators 评估器角色的循环：评估循环与记录规则循环（各自独立领取一批任务）、事件指令循环。
	Evaluators []*loop.Loop
	// Always 不分角色、每个实例都跑的循环：心跳。
	Always []*loop.Loop
	// pools 评估循环与记录规则循环各自的工作池：循环返回时池里可能还有在途任务，停机要等它们（见 Server）。
	pools map[*loop.Loop]*biz.TaskPool
}

// Server 把一条循环交给 kratos 托管时用的 Server：带工作池的循环（评估、记录规则）停机时先停循环（不再领取），
// 再等池里的在途任务跑完或停机期限到——与「在途迭代跑完再退出」同一口径；其余循环原样返回。
func (s *Set) Server(l *loop.Loop) transport.Server {
	if p := s.pools[l]; p != nil {
		return pooled{Loop: l, pool: p}
	}
	return l
}

// pooled 带工作池的循环。
type pooled struct {
	*loop.Loop
	pool *biz.TaskPool
}

// Stop implements transport.Server.
func (p pooled) Stop(ctx context.Context) error {
	err := p.Loop.Stop(ctx)
	p.pool.Drain(ctx)
	return err
}

// conf.proto 注明的缺省值。
const (
	defaultMaterializeInterval = 5 * time.Second
	defaultProbeInterval       = 30 * time.Second
	defaultProbeTimeout        = 5 * time.Second
	defaultPollInterval        = time.Second
	defaultConcurrency         = 4
	defaultBatch               = 10
	defaultLease               = 60 * time.Second
	defaultMaxSeries           = 2000
	defaultQueryTimeoutMax     = 30 * time.Second
	defaultMaintenanceInterval = time.Hour
	defaultPartitionsAhead     = 2
	defaultEvalRecordRetention = 7 * 24 * time.Hour
	defaultAlertRetention      = 180 * 24 * time.Hour
	defaultWatchInterval       = 30 * time.Second
	defaultDatasourceDownAfter = 5 * time.Minute
	defaultRuleFailingAfter    = 10 * time.Minute
	defaultRuleFailingMin      = 3
	defaultInstanceStaleAfter  = time.Hour
	defaultInhibitRefresh      = 5 * time.Second
	defaultInhibitMaxAlerts    = 20000
	defaultMaxCI               = 100000
	defaultCommandInterval     = 2 * time.Second
	defaultCommandBatch        = 100
	defaultMaxActionAlerts     = 20
	defaultRecorderConcurrency = 1
	defaultHeartbeatInterval   = 10 * time.Second
	// probeLockKey 探活循环的选主锁键（派生自契约的 planner 锁键，仅引擎使用）。
	probeLockKey = monitorcontract.LockPlanner + ":probe"
	// leaderBeats 「持有选主锁」在心跳里的有效期 = 这么多个物化周期（物化每轮都标记一次）。
	leaderBeats = 3
)

// Usecases NewSet 装配的全部用例。
type Usecases struct {
	Cache       *biz.ConfigCache
	Inhibits    *biz.InhibitCache
	Stats       *biz.InstanceStats
	Planner     *biz.PlannerUsecase
	Evaluator   *biz.EvaluatorUsecase
	Maintenance *biz.MaintenanceUsecase
	Commands    *biz.CommandUsecase
	Records     *biz.RecordUsecase
	Watch       *biz.WatchUsecase
	Heartbeat   *biz.HeartbeatUsecase
}

// NewUsecases 把用例收成一个参数（wire 逐个注入）。
func NewUsecases(cache *biz.ConfigCache, inhibits *biz.InhibitCache, stats *biz.InstanceStats, planner *biz.PlannerUsecase,
	evaluator *biz.EvaluatorUsecase, maintenance *biz.MaintenanceUsecase, commands *biz.CommandUsecase, records *biz.RecordUsecase,
	watch *biz.WatchUsecase, heartbeat *biz.HeartbeatUsecase,
) *Usecases {
	return &Usecases{
		Cache: cache, Inhibits: inhibits, Stats: stats, Planner: planner, Evaluator: evaluator, Maintenance: maintenance,
		Commands: commands, Records: records, Watch: watch, Heartbeat: heartbeat,
	}
}

// NewSet 构造循环并把 conf 参数（未设置或 ≤0 取缺省值）注入各用例。
// 属主令牌 = 实例 ID（主机名 + 启动时的随机串）+ 循环序号：进程重启后令牌必不相同，旧进程的写回被围栏拒绝。
func NewSet(c *conf.Engine, info biz.InstanceInfo, uc *Usecases, locker loop.Locker, bus BusRelay, rec loop.Recorder, outbound netguard.Policy, logger *slog.Logger) (*Set, error) {
	cache, planner, evaluator, maintenance := uc.Cache, uc.Planner, uc.Evaluator, uc.Maintenance
	pc, ec, mc, rc := c.GetPlanner(), c.GetEvaluator(), c.GetMaintenance(), c.GetRecorder()
	queryTimeoutMax := kitconf.Dur(ec.GetQueryTimeoutMax(), defaultQueryTimeoutMax)
	cache.WithOptions(biz.CacheOptions{
		MaxSeries: kitconf.Num(ec.GetMaxSeries(), defaultMaxSeries), QueryTimeoutMax: queryTimeoutMax, MaxCI: kitconf.Num(ec.GetMaxCi(), defaultMaxCI),
	}).WithOutbound(outbound)
	uc.Inhibits.WithOptions(biz.InhibitOptions{
		Refresh:   kitconf.Dur(ec.GetInhibitRefreshInterval(), defaultInhibitRefresh),
		MaxAlerts: kitconf.Num(ec.GetInhibitMaxAlerts(), defaultInhibitMaxAlerts),
	})
	planner.WithOptions(biz.PlannerOptions{ProbeTimeout: kitconf.Dur(pc.GetProbeTimeout(), defaultProbeTimeout)})
	evalOpts := biz.EvaluatorOptions{
		Batch: kitconf.Num(ec.GetBatch(), defaultBatch), Lease: kitconf.Dur(ec.GetLease(), defaultLease), QueryTimeoutMax: queryTimeoutMax,
		MaxActionAlerts: kitconf.Num(ec.GetMaxActionAlerts(), defaultMaxActionAlerts),
	}
	evaluator.WithOptions(evalOpts)
	recOpts := evalOpts
	recOpts.Batch = kitconf.Num(rc.GetBatch(), defaultBatch)
	uc.Records.WithOptions(recOpts)
	uc.Commands.WithOptions(biz.CommandOptions{Batch: kitconf.Num(ec.GetCommandBatch(), defaultCommandBatch)})
	uc.Watch.WithOptions(biz.WatchOptions{
		DatasourceDownAfter:    kitconf.Dur(pc.GetDatasourceDownAfter(), defaultDatasourceDownAfter),
		RuleFailingAfter:       kitconf.Dur(pc.GetRuleFailingAfter(), defaultRuleFailingAfter),
		RuleFailingMinFailures: kitconf.Num(pc.GetRuleFailingMinFailures(), defaultRuleFailingMin),
		InstanceStaleAfter:     kitconf.Dur(pc.GetInstanceStaleAfter(), defaultInstanceStaleAfter),
	})
	materializeInterval := kitconf.Dur(pc.GetMaterializeInterval(), defaultMaterializeInterval)
	heartbeatInterval := kitconf.Dur(c.GetHeartbeatInterval(), defaultHeartbeatInterval)
	uc.Heartbeat.WithOptions(biz.HeartbeatOptions{LeaderTTL: max(leaderBeats*materializeInterval, 2*heartbeatInterval)})
	// alert_retention：未设置取缺省，显式 0s = 不删除（kitconf.Retention 的口径）。
	maintenance.WithOptions(biz.MaintenanceOptions{
		PartitionsAhead:     kitconf.Num(mc.GetPartitionsAhead(), defaultPartitionsAhead),
		EvalRecordRetention: kitconf.Dur(mc.GetEvalRecordRetention(), defaultEvalRecordRetention),
		AlertRetention:      kitconf.RetentionOr(mc.GetAlertRetention(), defaultAlertRetention),
	})

	prefix := info.ID

	// 任务物化与探活是两条独立节奏的循环（探活受网络超时拖累，不得阻塞物化）。loop.Leader 不可并发
	// 共用，而同一把 advisory lock 在两个连接上互斥，所以探活用派生锁键 planner 锁键 + ":probe"；
	// 两者可能由不同实例担任，语句各自幂等，无妨。
	materializeLeader := loop.NewLeader(monitorcontract.LockPlanner, locker, logger)
	probeLeader := loop.NewLeader(probeLockKey, locker, logger)
	maintenanceLeader := loop.NewLeader(monitorcontract.LockMaintenance, locker, logger)
	watchLeader := loop.NewLeader(monitorcontract.LockEngineWatch, locker, logger)
	s := &Set{Planner: []*loop.Loop{
		loop.New("materialize", materializeInterval, logger, rec, func(ctx context.Context) (int, error) {
			return materializeLeader.Run(ctx, func(ctx context.Context) (int, error) {
				uc.Stats.MarkLeader()
				return planner.Materialize(ctx)
			})
		}),
		loop.New("probe", kitconf.Dur(pc.GetProbeInterval(), defaultProbeInterval), logger, rec, func(ctx context.Context) (int, error) {
			return probeLeader.Run(ctx, planner.Probe)
		}),
		loop.New("maintenance", kitconf.Dur(mc.GetInterval(), defaultMaintenanceInterval), logger, rec, func(ctx context.Context) (int, error) {
			return maintenanceLeader.Run(ctx, func(ctx context.Context) (int, error) { return 0, maintenance.RunOnce(ctx) })
		}),
		loop.New("watch", kitconf.Dur(pc.GetWatchInterval(), defaultWatchInterval), logger, rec, func(ctx context.Context) (int, error) {
			// 恒返回 0：按周期执行，不连续。
			return watchLeader.Run(ctx, func(ctx context.Context) (int, error) {
				_, err := uc.Watch.RunOnce(ctx)
				return 0, err
			})
		}),
	}}
	s.Always = []*loop.Loop{
		// 失败退避压在一个心跳周期之内（kit/loop.WithMaxBackoff 正是为心跳这类循环准备的）：缺省的指数退避
		// 在连续失败后会拉长到心跳周期的数倍，数据库恢复了本实例的心跳行却还要再等，状态页上的在线 / 选主
		// 标记随之短暂失真。成功路径的节奏不变。
		loop.New("heartbeat", heartbeatInterval, logger, rec, func(ctx context.Context) (int, error) {
			return 0, uc.Heartbeat.RunOnce(ctx)
		}).WithMaxBackoff(heartbeatInterval),
	}
	poll := kitconf.Dur(ec.GetPollInterval(), defaultPollInterval)
	for i := range kitconf.Num(ec.GetConcurrency(), defaultConcurrency) {
		pool := evaluator.Pool(fmt.Sprintf("%s-%d", prefix, i))
		s.addPooled(loop.New(fmt.Sprintf("evaluator-%d", i), poll, logger, rec, pool.RunOnce), pool)
	}
	for i := range kitconf.Num(rc.GetConcurrency(), defaultRecorderConcurrency) {
		pool := uc.Records.Pool(fmt.Sprintf("%s-r%d", prefix, i))
		s.addPooled(loop.New(fmt.Sprintf("recorder-%d", i), poll, logger, rec, pool.RunOnce), pool)
	}
	// 事件指令不选主：每个评估器实例一条循环，指令行以 SKIP LOCKED 互斥。
	s.Evaluators = append(s.Evaluators, loop.New("command", kitconf.Dur(ec.GetCommandInterval(), defaultCommandInterval), logger, rec,
		uc.Commands.RunOnce))
	// 事件总线 relay：自监控事件表 → NATS。保序（Ordered：relay 内部选主单实例、按入箱顺序发布，失败就停在那条）：
	// 同一对象的「不可用」「已恢复」必须按写入顺序到达消费者。
	if bus.Bus != nil {
		relay, err := pgoutbox.NewRelay("event-relay", bus.Outbox, bus.Bus, logger, pgoutbox.RelayOptions{Ordered: true, Locker: locker, LockKey: lockEventRelay})
		if err != nil {
			return nil, err
		}
		s.Planner = append(s.Planner, loop.New("event-relay", busRelayInterval, logger, rec, relay))
	}
	return s, nil
}

// addPooled 登记一条带工作池的评估器角色循环。
func (s *Set) addPooled(l *loop.Loop, p *biz.TaskPool) {
	if s.pools == nil {
		s.pools = make(map[*loop.Loop]*biz.TaskPool)
	}
	s.pools[l] = p
	s.Evaluators = append(s.Evaluators, l)
}

// BusRelay 事件总线的 relay 依赖（未接入总线时 Bus 为 nil）。
type BusRelay struct {
	Bus    *natsbus.Bus
	Outbox *pgoutbox.Store
}

const (
	// lockEventRelay relay 的选主锁键。
	lockEventRelay = "monitor:event-relay"
	// busRelayInterval relay 的轮询周期：有积压时连续发布。
	busRelayInterval = time.Second
)
