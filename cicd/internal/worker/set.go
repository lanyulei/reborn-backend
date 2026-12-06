// Package worker 把 biz 的后台用例包成 kratos 托管的循环（kit/loop）：租约清扫、缓存 / 制品保留期清理、调试会话清扫与事件 relay。只随 engine 角色运行。
package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/cicd/internal/biz"
	"github.com/lanyulei/reborn/backend/cicd/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/natsbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/pgoutbox"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
	"github.com/lanyulei/reborn/backend/kit/loop"

	"github.com/google/wire"
)

// ProviderSet is worker providers.
var ProviderSet = wire.NewSet(NewSet, wire.Struct(new(BusRelay), "*"))

// Set engine 角色的全部后台循环。
type Set struct {
	Engine []*loop.Loop
}

const (
	defaultSweepInterval = 5 * time.Second
	// lockHousekeep 发件箱维护的选主锁键；lockCacheSweep 缓存保留期清理的选主锁键。
	lockHousekeep        = "cicd:outbox-housekeep"
	lockCacheSweep       = "cicd:cache-sweep"
	lockArtifactSweep    = "cicd:artifact-sweep"
	lockDebugSweep       = "cicd:debug-sweep"
	debugSweepInterval   = 30 * time.Second
	outboxHousekeepBatch = 5000
	busRelayInterval     = time.Second
	cacheSweepInterval   = time.Hour
)

// NewSet 构造循环并把 conf 参数注入各用例。租约清扫不选主（语句幂等）；发件箱维护与缓存清理选主只为省重复劳动。
func NewSet(c *conf.Engine, runners *biz.RunnerUsecase, housekeep *biz.HousekeepUsecase, cache *biz.CacheUsecase, artifacts *biz.ArtifactUsecase, debug *biz.DebugUsecase, locker loop.Locker, bus BusRelay, rec loop.Recorder, logger *slog.Logger) (*Set, error) {
	runners.WithOptions(biz.RunnerOptions{Lease: c.GetLease().AsDuration(), BuiltinImages: c.GetBuiltinImages()})
	housekeep.WithOptions(biz.HousekeepOptions{SweepGrace: runners.Lease()})
	cache.WithOptions(biz.CacheOptions{MaxEntryMiB: c.GetCache().GetMaxEntryMib()})
	leader := loop.NewLeader(lockHousekeep, locker, logger)
	s := &Set{Engine: []*loop.Loop{
		loop.New("cicd-lease-sweep", kitconf.Dur(c.GetSweepInterval(), defaultSweepInterval), logger, rec, housekeep.SweepLeases),
	}}
	if cache.Enabled() {
		cacheLeader := loop.NewLeader(lockCacheSweep, locker, logger)
		s.Engine = append(s.Engine, loop.New("cicd-cache-sweep", cacheSweepInterval, logger, rec, func(ctx context.Context) (int, error) {
			return cacheLeader.Run(ctx, cache.Sweep)
		}))
	}
	if artifacts.Enabled() {
		artifactLeader := loop.NewLeader(lockArtifactSweep, locker, logger)
		s.Engine = append(s.Engine, loop.New("cicd-artifact-sweep", cacheSweepInterval, logger, rec, func(ctx context.Context) (int, error) {
			return artifactLeader.Run(ctx, artifacts.Sweep)
		}))
	}
	debugLeader := loop.NewLeader(lockDebugSweep, locker, logger)
	s.Engine = append(s.Engine, loop.New("cicd-debug-sweep", debugSweepInterval, logger, rec, func(ctx context.Context) (int, error) {
		return debugLeader.Run(ctx, debug.Sweep)
	}))
	if bus.Bus != nil && bus.Outbox != nil {
		relay, err := pgoutbox.NewRelay("cicd-event-relay", bus.Outbox, bus.Bus, logger, pgoutbox.RelayOptions{Ordered: false})
		if err != nil {
			return nil, err
		}
		s.Engine = append(s.Engine, loop.New("cicd-event-relay", busRelayInterval, logger, rec, relay))
	}
	if bus.Keeper != nil {
		s.Engine = append(s.Engine, loop.New("cicd-event-outbox-housekeep", time.Hour, logger, rec, func(ctx context.Context) (int, error) {
			return leader.Run(ctx, func(ctx context.Context) (int, error) {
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

// BusRelay 事件总线的 relay 依赖（未接入总线时 Bus / Outbox 为 nil）。
type BusRelay struct {
	Bus    *natsbus.Bus
	Outbox *pgoutbox.Store
	Keeper OutboxKeeper
}
