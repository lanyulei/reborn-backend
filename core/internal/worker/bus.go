package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/natsbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/pgoutbox"
	"github.com/lanyulei/reborn/backend/kit/loop"

	"github.com/go-kratos/kratos/v3/transport"
)

// GroupBus 事件总线分组：core 发件箱 → NATS 的 relay（接入时），以及发件箱与消费门闩的保留期维护（恒有）。
const GroupBus = "bus"

const (
	// busRelayInterval relay 的轮询周期：有积压时连续发布，闲时按它轮询。
	busRelayInterval = time.Second
	// consumedRetention 消费门闩保留期（与流的保留期一致）；consumedPruneBatch 每轮删多少。
	consumedRetention  = 7 * 24 * time.Hour
	consumedPruneBatch = 5000
)

// ConsumedPruner 消费门闩与发件箱的保留期维护（data 层实现）。
type ConsumedPruner interface {
	PruneConsumed(ctx context.Context, retentionSeconds float64, limit int) (int, error)
	HousekeepOutbox(ctx context.Context, pendingTTL, retention time.Duration, limit int) (expired, pruned int, err error)
}

// CmdbRelayStore 资源管理数据面的发件箱（data 层实现）：数据面不连总线，对账写下的事件由 core 代发。
type CmdbRelayStore interface {
	RelayStore() *pgoutbox.Store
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

// NewBusLoops 构造事件总线分组。保留期维护（发件箱 + 门闩）接没接总线都跑：没接总线时业务仍往发件箱写
// （故障事件等总线接入后补发），全靠它封顶——超过 7 天没发出的放弃并告警；relay 只在接入时有。
func NewBusLoops(bus *natsbus.Bus, outbox *pgoutbox.Store, cmdb CmdbRelayStore, pruner ConsumedPruner, logger *slog.Logger, rec loop.Recorder) (*BusLoops, error) {
	l := &BusLoops{loops: []*loop.Loop{
		loop.New("event-outbox-housekeep", time.Hour, logger, rec, func(ctx context.Context) (int, error) {
			expired, pruned, err := pruner.HousekeepOutbox(ctx, eventbus.OutboxPendingTTL, eventbus.OutboxRetention, consumedPruneBatch)
			if expired > 0 {
				logger.WarnContext(ctx, "events expired in the outbox before they could be published: is the event bus configured?", "expired", expired)
			}
			return expired + pruned, err
		}),
		loop.New("event-consumed-prune", time.Hour, logger, rec, func(ctx context.Context) (int, error) {
			return pruner.PruneConsumed(ctx, consumedRetention.Seconds(), consumedPruneBatch)
		}),
	}}
	if bus == nil {
		return l, nil
	}
	// 不保序：core 发出的事件（故障、工单、审批……）每条都自含完整状态且带各自的对象 id，消费者以门闩去重、按事件
	// 内容处理，不依赖同一对象多条事件的先后；多实例并发 relay、失败条目单独退避。
	relay, err := pgoutbox.NewRelay("event-relay", outbox, bus, logger, pgoutbox.RelayOptions{Ordered: false})
	if err != nil {
		return nil, err
	}
	// 资源管理发件箱同样不保序：事件只是唤醒（请求一次只读核对），消费方幂等。
	cmdbRelay, err := pgoutbox.NewRelay("event-relay-cmdb", cmdb.RelayStore(), bus, logger, pgoutbox.RelayOptions{Ordered: false})
	if err != nil {
		return nil, err
	}
	l.loops = append([]*loop.Loop{
		loop.New("event-relay", busRelayInterval, logger, rec, relay),
		loop.New("event-relay-cmdb", busRelayInterval, logger, rec, cmdbRelay),
	}, l.loops...)
	return l, nil
}

// subscribe 在总线上登记一个消费者并作为 transport.Server 返回；bus 为 nil 返回 nil（未接入总线，退回轮询）。
func subscribe(bus *natsbus.Bus, spec natsbus.Subscription) (transport.Server, error) {
	if bus == nil {
		return nil, nil
	}
	return bus.Subscribe(spec)
}
