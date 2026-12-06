package data

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/events"
	"github.com/lanyulei/reborn/backend/kit/eventbus/natsbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/pgoutbox"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"

	"github.com/jackc/pgx/v5"
)

// 事件总线（kit/eventbus）在评估引擎的接入：
//   - 自监控事件表 monitor_engine_event 兼作发件箱：relay 领取待派发行发到 reborn.monitor.engine.event，置为
//     OutboxRelayed；core 的消费者处理后再置终态。引擎的写入语句（去重键、恢复事件以故障事件为前提）一行不改。
//   - 事件动作入队后发一条唤醒事件 reborn.monitor.alert.action（无载荷、尽力而为、本实例内合并）：core 收到即
//     跑一轮动作；丢了也有 30 秒轮询兜底。

// NewBus 按配置连接事件总线；bus.url 为空返回 nil（未接入）。
func NewBus(c *kitconf.Bus, logger *slog.Logger) (*natsbus.Bus, func(), error) {
	if c.GetUrl() == "" {
		logger.Info("event bus not configured; engine events stay on table polling")
		return nil, func() {}, nil
	}
	return natsbus.Connect(context.Background(), natsbus.Options{
		URL: c.GetUrl(), Name: events.ProducerMonitor, User: c.GetUser(), Password: c.GetPassword(), Token: c.GetToken(),
		Replicas: int(c.GetReplicas()), AckWait: c.GetAckWait().AsDuration(), MaxDeliver: int(c.GetMaxDeliver()),
	}, logger)
}

// NewEngineEventOutbox 把 monitor_engine_event 接成 relay 的发件箱：领取待派发（1）、发布成功置已发布到总线（4）。
func NewEngineEventOutbox(d *Data) *pgoutbox.Store {
	return pgoutbox.Custom(d.Pool,
		// 不写 done_time：core 未接入总线时它的轮询循环连带领取状态 4 的行，退避判定看 done_time——留空即可立刻领取。
		// OrderCol = create_time：relay 保序按入箱时间领取（不按 next_time，否则失败放回的旧事件会被新事件越过）。
		dbx.LeaseQueue{Table: "monitor_engine_event", Pending: mc.OutboxPending, DoneCol: "-", OrderCol: "create_time"},
		mc.OutboxRelayed,
		"t.id::text, t.type, t.object_id::text, t.dedup_key, t.detail, t.create_time, t.attempts",
		func(row pgx.CollectableRow) (*pgoutbox.Row, error) {
			var p events.MonitorEngineEvent
			var detail []byte
			var at time.Time
			r := &pgoutbox.Row{}
			if err := row.Scan(&p.ID, &p.Type, &p.ObjectID, &p.DedupKey, &detail, &at, &r.Attempts); err != nil {
				return nil, err
			}
			p.Detail = detail
			payload, err := json.Marshal(&p)
			if err != nil {
				return nil, err
			}
			r.Event = &eventbus.Event{
				ID: p.ID, Producer: events.ProducerMonitor, Topic: events.TopicMonitorEngineEvent, Key: p.ObjectID,
				Time: at, Version: eventbus.SchemaVersion, Payload: payload,
			}
			return r, nil
		})
}

// ActionWaker 事件动作入队后的唤醒：发一条无载荷的事件，尽力而为。同一实例 500ms 内只发一条（一轮评估会给
// 很多事件入队，core 收到一条就会把当时在队里的都处理掉）。bus 为 nil 时什么都不做。
type ActionWaker struct {
	bus *natsbus.Bus
	log *slog.Logger

	mu   sync.Mutex
	last time.Time
}

// wakeCoalesce 合并窗口。
const wakeCoalesce = 500 * time.Millisecond

// NewActionWaker new an ActionWaker.
func NewActionWaker(bus *natsbus.Bus, logger *slog.Logger) *ActionWaker {
	return &ActionWaker{bus: bus, log: logger}
}

// Wake 发唤醒事件（在写入动作的事务提交之后调用）。异步发出：评估循环不等 NATS 的确认，NATS 不可用时也不被
// 拖慢——唤醒丢了有轮询兜底。
func (w *ActionWaker) Wake(ctx context.Context) {
	if w == nil || w.bus == nil {
		return
	}
	w.mu.Lock()
	if time.Since(w.last) < wakeCoalesce {
		w.mu.Unlock()
		return
	}
	w.last = time.Now()
	w.mu.Unlock()
	id, err := idgen.NewID()
	if err != nil {
		return
	}
	ev := &eventbus.Event{ID: id, Producer: events.ProducerMonitor, Topic: events.TopicMonitorAlertAction, Time: time.Now().UTC(), Version: eventbus.SchemaVersion}
	go func() {
		pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), wakePublishTimeout)
		defer cancel()
		if err := w.bus.Publish(pctx, ev); err != nil {
			w.log.DebugContext(pctx, "alert action wake-up not published; core falls back to polling", "error", err)
		}
	}()
}

// wakePublishTimeout 唤醒事件发布的时限（后台协程，不阻塞评估）。
const wakePublishTimeout = 3 * time.Second
