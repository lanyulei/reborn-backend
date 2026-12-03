// Package worker 把 biz 用例包成 kratos 托管的后台组件（kit/loop 循环与总线消费者）：
//   - agent-runner：领取任务（SKIP LOCKED，多实例无需选主）并分阶段运行；停机时 drain 等在途任务收尾；
//   - agent-purge：按保留期清理运行记录及其助手会话、终态任务；
//   - catalog-refresh：按版本号刷新 core 的工具目录；
//   - event-relay / event-consumed-prune：发件箱 → 总线、消费门闩清理；
//   - ai-incident-task：消费 core 的故障事件起任务。
//
// 角色门控在 server 装配层（worker 角色才启动这些组件）。
package worker

import (
	"context"
	"log/slog"
	"time"

	bizagent "github.com/lanyulei/reborn/backend/ai/internal/biz/agent"
	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/events"
	"github.com/lanyulei/reborn/backend/kit/eventbus/natsbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/pgoutbox"
	"github.com/lanyulei/reborn/backend/kit/loop"

	"github.com/go-kratos/kratos/v3/transport"
	"github.com/google/wire"
)

// ProviderSet is worker providers.
var ProviderSet = wire.NewSet(NewSet)

// CatalogRefresher 工具目录的刷新（data/core 实现）。
type CatalogRefresher interface {
	Refresh(ctx context.Context) (changed bool, err error)
	RefreshInterval() time.Duration
}

// OutboxKeeper 发件箱与消费门闩的保留期维护（data 实现）。
type OutboxKeeper interface {
	PruneConsumed(ctx context.Context, retentionSeconds float64, limit int) (int, error)
	HousekeepOutbox(ctx context.Context, pendingTTL, retention time.Duration, limit int) (expired, pruned int, err error)
}

// 循环周期。
const (
	agentRunnerInterval = 5 * time.Second
	agentPurgeInterval  = time.Hour
	busRelayInterval    = time.Second
	consumedRetention   = 7 * 24 * time.Hour
	consumedPruneBatch  = 5000
	// catalogInitialWait 启动时首次拉取工具目录的时限（拉不到不阻断启动：循环会继续重试）。
	catalogInitialWait = 5 * time.Second
)

// Set 全部后台组件。
type Set struct {
	servers []transport.Server
}

// Servers 以 transport.Server 形式返回各组件。
func (s *Set) Servers() []transport.Server { return s.servers }

// NewSet 装配后台组件。总线未接入（bus 为 nil）时没有 relay 与消费者。
func NewSet(runner *bizagent.RunnerUsecase, cfg bizagent.Config, core CatalogRefresher, consumer *bizagent.IncidentConsumer,
	bus *natsbus.Bus, outbox *pgoutbox.Store, store OutboxKeeper, logger *slog.Logger, rec loop.Recorder,
) (*Set, error) {
	s := &Set{}
	// 发件箱的保留期维护接没接总线都要跑：没接总线时自监控事件只进不出，全靠它封顶（过期放弃并告警）。
	s.servers = append(s.servers, loop.New("event-outbox-housekeep", time.Hour, logger, rec, func(ctx context.Context) (int, error) {
		expired, pruned, err := store.HousekeepOutbox(ctx, eventbus.OutboxPendingTTL, eventbus.OutboxRetention, consumedPruneBatch)
		if expired > 0 {
			logger.WarnContext(ctx, "runner alerts expired before they could be published: is the event bus configured?", "expired", expired)
		}
		return expired + pruned, err
	}))
	// 工具目录：启动时先拉一次（限时），之后按周期刷新。
	ictx, cancel := context.WithTimeout(context.Background(), catalogInitialWait)
	if _, err := core.Refresh(ictx); err != nil {
		logger.Warn("initial tool catalog fetch failed; will keep retrying", "error", err)
	}
	cancel()
	s.servers = append(s.servers, loop.New("catalog-refresh", core.RefreshInterval(), logger, rec, func(ctx context.Context) (int, error) {
		changed, err := core.Refresh(ctx)
		if changed {
			return 1, err
		}
		return 0, err
	}))
	if cfg.Enabled {
		s.servers = append(s.servers,
			loop.New("agent-runner", agentRunnerInterval, logger, rec, runner.Run),
			loop.New("agent-purge", agentPurgeInterval, logger, rec, func(ctx context.Context) (int, error) { return runner.Purge(ctx) }),
			&runnerDrain{runner: runner, done: make(chan struct{})},
		)
	}
	if bus == nil {
		logger.Warn("event bus not configured: incident-driven agent tasks will not start and runner alerts stay in the outbox")
		return s, nil
	}
	relay, err := pgoutbox.NewRelay("event-relay", outbox, bus, logger)
	if err != nil {
		return nil, err
	}
	s.servers = append(s.servers,
		loop.New("event-relay", busRelayInterval, logger, rec, relay),
		loop.New("event-consumed-prune", time.Hour, logger, rec, func(ctx context.Context) (int, error) {
			return store.PruneConsumed(ctx, consumedRetention.Seconds(), consumedPruneBatch)
		}),
	)
	if cfg.Enabled {
		sub, err := bus.Subscribe(natsbus.Subscription{
			Name:    bizagent.IncidentConsumerName,
			Filter:  []string{eventbus.Subject(events.ProducerCore, events.TopicIncidentOpened), eventbus.Subject(events.ProducerCore, events.TopicIncidentPostmortem)},
			Handler: consumer.Handle, Concurrency: 2,
		})
		if err != nil {
			return nil, err
		}
		s.servers = append(s.servers, sub)
	}
	return s, nil
}

// runnerDrain 停机时等待运行器在途任务收尾（写回运行 / 任务终态、释放故障租约），受 Stop 的 ctx 限时。
type runnerDrain struct {
	runner *bizagent.RunnerUsecase
	done   chan struct{}
}

// Start implements transport.Server：无事可做，阻塞到 Stop。
func (d *runnerDrain) Start(ctx context.Context) error {
	select {
	case <-ctx.Done():
	case <-d.done:
	}
	return nil
}

// Stop implements transport.Server.
func (d *runnerDrain) Stop(ctx context.Context) error {
	close(d.done)
	return d.runner.Wait(ctx)
}
