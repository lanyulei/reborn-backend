// Package worker 把 biz 的后台用例包成 kratos 托管的循环（kit/loop）：租约清扫与日志保留期清理。
// 只随 engine 角色运行；角色门控在 server 装配层。
package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/natsbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/pgoutbox"

	"github.com/lanyulei/reborn/backend/job/internal/biz"
	"github.com/lanyulei/reborn/backend/job/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/loop"

	"github.com/google/wire"
	"google.golang.org/protobuf/types/known/durationpb"
)

// ProviderSet is worker providers.
var ProviderSet = wire.NewSet(NewSet, wire.Struct(new(BusRelay), "*"))

// Set engine 角色的全部后台循环。
type Set struct {
	// Engine 租约清扫（每个实例都跑，语句幂等）与日志清理（advisory lock 选主）。
	Engine []*loop.Loop
}

// conf.proto 注明的缺省值。
const (
	defaultSweepInterval    = 5 * time.Second
	defaultLogPurgeInterval = time.Hour
	// lockLogPurge 日志清理的选主锁键（仅引擎使用）。
	lockLogPurge = "job:log-purge"
)

func dur(d *durationpb.Duration, def time.Duration) time.Duration {
	if d == nil || d.AsDuration() <= 0 {
		return def
	}
	return d.AsDuration()
}

// NewSet 构造循环并把 conf 参数（未设置或 ≤0 取缺省值）注入各用例。
//
// 租约清扫不选主：单语句条件更新 + SKIP LOCKED，多实例并发执行结果一致，且任一实例存活即可
// 及时判定失联。日志清理是成批删除，选主只为省重复劳动（语句同样幂等）。
func NewSet(c *conf.Engine, runners *biz.RunnerUsecase, housekeep *biz.HousekeepUsecase, locker loop.Locker,
	bus BusRelay, rec loop.Recorder, logger *slog.Logger,
) (*Set, error) {
	runners.WithOptions(biz.RunnerOptions{Lease: c.GetLease().AsDuration()})
	// log_retention：未设置取缺省，显式 0s = 永久保留。
	retention := biz.DefaultLogRetention
	if c.GetLogRetention() != nil {
		retention = c.GetLogRetention().AsDuration()
	}
	// 启动后一个租约之内不清扫：给停机期间仍在跑的节点留出续租的时间。
	housekeep.WithOptions(biz.HousekeepOptions{LogRetention: retention, SweepGrace: runners.Lease()})

	purgeLeader := loop.NewLeader(lockLogPurge, locker, logger)
	s := &Set{Engine: []*loop.Loop{
		loop.New("lease-sweep", dur(c.GetSweepInterval(), defaultSweepInterval), logger, rec, housekeep.SweepLeases),
		loop.New("log-purge", dur(c.GetLogPurgeInterval(), defaultLogPurgeInterval), logger, rec, func(ctx context.Context) (int, error) {
			return purgeLeader.Run(ctx, housekeep.PurgeLogs)
		}),
	}}
	// 事件总线 relay：发件箱 → NATS（接入总线时才有；多实例安全，不选主）。发件箱的保留期维护选主跑（恒有）。
	if bus.Bus != nil && bus.Outbox != nil {
		relay, err := pgoutbox.NewRelay("event-relay", bus.Outbox, bus.Bus, logger)
		if err != nil {
			return nil, err
		}
		s.Engine = append(s.Engine, loop.New("event-relay", busRelayInterval, logger, rec, relay))
	}
	if bus.Keeper != nil {
		s.Engine = append(s.Engine, loop.New("event-outbox-housekeep", time.Hour, logger, rec, func(ctx context.Context) (int, error) {
			return purgeLeader.Run(ctx, func(ctx context.Context) (int, error) {
				expired, pruned, err := bus.Keeper.HousekeepOutbox(ctx, eventbus.OutboxPendingTTL, eventbus.OutboxRetention, outboxHousekeepBatch)
				return expired + pruned, err
			})
		}))
	}
	return s, nil
}

// OutboxKeeper 发件箱的保留期维护（data 实现）。
type OutboxKeeper interface {
	HousekeepOutbox(ctx context.Context, pendingTTL, retention time.Duration, limit int) (expired, pruned int, err error)
}

// outboxHousekeepBatch 每轮维护的条数上限。
const outboxHousekeepBatch = 5000

// BusRelay 事件总线的 relay 依赖（未接入总线时两者为 nil）。
type BusRelay struct {
	Bus    *natsbus.Bus
	Outbox *pgoutbox.Store
	Keeper OutboxKeeper
}

// busRelayInterval relay 的轮询周期：有积压时连续发布。
const busRelayInterval = time.Second
