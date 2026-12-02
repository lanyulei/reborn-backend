package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/kit/eventbus/natsbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/pgoutbox"
	"github.com/lanyulei/reborn/backend/kit/loop"

	"github.com/go-kratos/kratos/v3/transport"
)

// GroupBus 事件总线分组：core 发件箱 → NATS 的 relay，以及消费门闩的保留期清理。未接入总线时分组为空。
const GroupBus = "bus"

const (
	// busRelayInterval relay 的轮询周期：有积压时连续发布，闲时按它轮询。
	busRelayInterval = time.Second
	// consumedRetention 消费门闩保留期（与流的保留期一致）；consumedPruneBatch 每轮删多少。
	consumedRetention  = 7 * 24 * time.Hour
	consumedPruneBatch = 5000
)

// ConsumedPruner 消费门闩的保留期清理（data 层实现）。
type ConsumedPruner interface {
	PruneConsumed(ctx context.Context, retentionSeconds float64, limit int) (int, error)
}

// BusLoops 事件总线分组的循环。
type BusLoops struct {
	loops []*loop.Loop
}

// Servers 以 transport.Server 形式返回各循环。
func (l *BusLoops) Servers() []transport.Server {
	out := make([]transport.Server, 0, len(l.loops))
	for _, lp := range l.loops {
		out = append(out, lp)
	}
	return out
}

// NewBusLoops 构造事件总线分组：bus 为 nil（未接入）时没有循环。
func NewBusLoops(bus *natsbus.Bus, outbox *pgoutbox.Store, pruner ConsumedPruner, logger *slog.Logger, rec loop.Recorder) (*BusLoops, error) {
	if bus == nil {
		return &BusLoops{}, nil
	}
	relay, err := pgoutbox.NewRelay("event-relay", outbox, bus, logger)
	if err != nil {
		return nil, err
	}
	return &BusLoops{loops: []*loop.Loop{
		loop.New("event-relay", busRelayInterval, logger, rec, relay),
		loop.New("event-consumed-prune", time.Hour, logger, rec, func(ctx context.Context) (int, error) {
			return pruner.PruneConsumed(ctx, consumedRetention.Seconds(), consumedPruneBatch)
		}),
	}}, nil
}

// subscribe 在总线上登记一个消费者并作为 transport.Server 返回；bus 为 nil 返回 nil（未接入总线，退回轮询）。
func subscribe(bus *natsbus.Bus, spec natsbus.Subscription) (transport.Server, error) {
	if bus == nil {
		return nil, nil
	}
	return bus.Subscribe(spec)
}
