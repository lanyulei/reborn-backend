package worker

import (
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/events"
	"github.com/lanyulei/reborn/backend/kit/eventbus/natsbus"

	bizmonitor "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	"github.com/lanyulei/reborn/backend/kit/loop"

	"github.com/go-kratos/kratos/v3/transport"
)

// monitorNotifyInterval 监控通知派发的轮询周期。派发自身并发安全（发件箱行锁 SKIP LOCKED 领取，
// 与通知事件、通知记录同事务提交），多实例部署无需选主；有积压时连续处理直到取空。
const monitorNotifyInterval = 2 * time.Second

// MonitorLoops 监控告警域后台循环与事件总线消费者。
type MonitorLoops struct {
	loops     []*loop.Loop
	consumers []transport.Server
}

// Servers 以 transport.Server 形式返回各循环与消费者，交给 kratos.App 托管。
func (l *MonitorLoops) Servers() []transport.Server {
	out := make([]transport.Server, 0, len(l.loops)+len(l.consumers))
	for _, lp := range l.loops {
		out = append(out, lp)
	}
	return append(out, l.consumers...)
}

// monitorEngineNotifyInterval 平台自监控事件派发的轮询周期（行锁 SKIP LOCKED 领取，多实例无需选主）。
const monitorEngineNotifyInterval = 5 * time.Second

// monitorPhoneAckInterval 电话按键认领的轮询周期：按键之后几秒内告警显示为已认领（部分索引上的一次小查询）。
const monitorPhoneAckInterval = 3 * time.Second

// monitorSelfMonitorInterval 部署内置自监控数据源确保循环的周期：一条幂等 INSERT（ON CONFLICT DO
// NOTHING），多实例并发安全，无需选主；未配置地址时为空转。
const monitorSelfMonitorInterval = 10 * time.Minute

// MonitorP2Usecases 第二、三期的后台用例：自监控事件派发、CMDB 资源索引同步、工作日历快照、事件动作。
type MonitorP2Usecases struct {
	Engine   *bizmonitor.EngineEventUsecase
	CISync   *bizmonitor.CISyncUsecase
	Calendar *bizmonitor.CalendarSyncUsecase
	Actions  *bizmonitor.ActionUsecase
	// PhoneAck 电话按键认领（语音通知里按键 → 认领告警）。
	PhoneAck *bizmonitor.PhoneAckUsecase
	// SelfMonitor 部署内置自监控数据源的确保（monitor.self_datasource_url 为空时 Run 空转）。
	SelfMonitor *bizmonitor.SelfMonitorUsecase
}

// MonitorBus 监控域接在事件总线上的消费者（bus 为 nil 时不登记，相应链路退回轮询）。
type MonitorBus struct {
	Bus    *natsbus.Bus
	Engine *bizmonitor.EngineEventConsumer
}

// NewMonitorLoops 构造监控告警域后台循环：把评估引擎写入的通知发件箱派发为通知事件，以及第二、三期的
// 自监控事件派发、资源索引同步、工作日历快照与事件动作（见 monitor_p2.go）。接入总线后：
//   - 自监控事件由消费者处理（严格按流顺序：「不可用」先于「已恢复」），轮询循环只兜没有经 relay 的行；
//   - 事件动作由引擎的唤醒事件触发，轮询间隔放大到 30 秒兜底。
func NewMonitorLoops(uc *bizmonitor.DispatchUsecase, p2 MonitorP2Usecases, mb MonitorBus, logger *slog.Logger, rec loop.Recorder) (*MonitorLoops, error) {
	loops := []*loop.Loop{
		loop.New("monitor-notify", monitorNotifyInterval, logger, rec, uc.Run),
		loop.New("monitor-engine-notify", monitorEngineNotifyInterval, logger, rec, p2.Engine.Run),
		loop.New("monitor-self-datasource", monitorSelfMonitorInterval, logger, rec, p2.SelfMonitor.Run),
	}
	if p2.PhoneAck != nil {
		// 电话按键认领：每个副本都跑，无需选主（认领是条件更新，回写处理结果是「未处理才写」）。
		loops = append(loops, loop.New("monitor-phone-ack", monitorPhoneAckInterval, logger, rec, p2.PhoneAck.Run))
	}
	actionInterval := monitorActionInterval
	if mb.Bus != nil {
		actionInterval = monitorActionWokenInterval
	}
	l := &MonitorLoops{loops: append(loops, MonitorP2Loops(p2.CISync, p2.Calendar, p2.Actions, actionInterval, logger, rec)...)}
	engine, err := subscribe(mb.Bus, natsbus.Subscription{
		Name: bizmonitor.EngineEventConsumerName, Filter: []string{eventbus.Subject(events.ProducerMonitor, events.TopicMonitorEngineEvent)},
		Handler: mb.Engine.Handle, Ordered: true, AckWait: time.Minute,
	})
	if err != nil {
		return nil, err
	}
	wake, err := subscribe(mb.Bus, natsbus.Subscription{
		Name: bizmonitor.ActionWakeConsumerName, Filter: []string{eventbus.Subject(events.ProducerMonitor, events.TopicMonitorAlertAction)},
		Handler: p2.Actions.Wake, AckWait: 5 * time.Minute, Batch: 1,
	})
	if err != nil {
		return nil, err
	}
	ciChange, err := subscribe(mb.Bus, natsbus.Subscription{
		Name: bizmonitor.CIChangeConsumerName, Filter: []string{eventbus.Subject(events.ProducerCore, events.TopicCmdbCIChanged)},
		Handler: p2.CISync.OnCIChanged, AckWait: time.Minute, Batch: 100,
	})
	if err != nil {
		return nil, err
	}
	for _, c := range []transport.Server{engine, wake, ciChange} {
		if c != nil {
			l.consumers = append(l.consumers, c)
		}
	}
	return l, nil
}
