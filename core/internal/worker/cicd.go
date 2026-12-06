package worker

import (
	"log/slog"
	"time"

	bizcicd "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/events"
	"github.com/lanyulei/reborn/backend/kit/eventbus/natsbus"
	"github.com/lanyulei/reborn/backend/kit/loop"

	"github.com/go-kratos/kratos/v3/transport"
)

// 持续交付域后台循环的轮询周期。各任务自身并发安全（行锁 SKIP LOCKED / 条件更新 / 租约），多实例无需选主。
const (
	// cicdScheduleInterval 定时触发：Cron 最短间隔 1 分钟，10 秒一轮足够准时。
	cicdScheduleInterval = 10 * time.Second
	// cicdPlatformInterval 平台作业（部署 / 观察 / 等待）出队。
	cicdPlatformInterval = 2 * time.Second
	// cicdNotifyInterval 运行结束处理（版本登记、发布收口、通知、提交状态回写）。接入总线后由引擎事件触发，轮询兜底。
	cicdNotifyInterval = 3 * time.Second
	// cicdAdmitInterval 配额暂缓的运行准入。
	cicdAdmitInterval = 5 * time.Second
	// cicdTimeoutInterval 运行超时扫描。
	cicdTimeoutInterval = 30 * time.Second
	// cicdArchiveInterval 日志归档。
	cicdArchiveInterval = 5 * time.Minute
	// cicdProbeInterval 探针到期检查；cicdDriftInterval 漂移检测。
	cicdProbeInterval = 30 * time.Second
	cicdDriftInterval = 10 * time.Minute
	// cicdTrainInterval 发布单推进（按批创建发布、等本批终态）。
	cicdTrainInterval = 2 * time.Second
)

// CicdInsight 洞察类后台循环的用例（探针、漂移）。
type CicdInsight struct {
	Probe *bizcicd.ProbeUsecase
	Drift *bizcicd.DriftUsecase
}

// CicdLoops 持续交付域后台循环与事件总线消费者。
type CicdLoops struct {
	loops     []*loop.Loop
	consumers []transport.Server
}

// Servers 以 transport.Server 形式返回各循环与消费者，交给 kratos.App 托管。
func (l *CicdLoops) Servers() []transport.Server {
	out := make([]transport.Server, 0, len(l.loops)+len(l.consumers))
	for _, lp := range l.loops {
		out = append(out, lp)
	}
	return append(out, l.consumers...)
}

// CicdBus 持续交付域接在事件总线上的消费者（bus 为 nil 时不登记，运行结束处理退回轮询）。
type CicdBus struct {
	Bus      *natsbus.Bus
	Finished *bizcicd.FinishedConsumer
}

// NewCicdLoops 构造持续交付域后台循环：定时触发、平台作业、运行结束处理、配额准入、超时、归档、清理。
func NewCicdLoops(pipelines *bizcicd.PipelineUsecase, platform *bizcicd.PlatformUsecase, notify *bizcicd.NotifyUsecase, housekeep *bizcicd.HousekeepUsecase,
	cb CicdBus, insight CicdInsight, logger *slog.Logger, rec loop.Recorder, trains *bizcicd.TrainUsecase,
) (*CicdLoops, error) {
	l := &CicdLoops{loops: []*loop.Loop{
		loop.New("cicd-schedule", cicdScheduleInterval, logger, rec, pipelines.RunSchedules),
		loop.New("cicd-platform", cicdPlatformInterval, logger, rec, platform.Run),
		loop.New("cicd-notify", cicdNotifyInterval, logger, rec, notify.Run),
		loop.New("cicd-admit", cicdAdmitInterval, logger, rec, housekeep.Admit),
		loop.New("cicd-timeout", cicdTimeoutInterval, logger, rec, housekeep.Timeouts),
		loop.New("cicd-archive", cicdArchiveInterval, logger, rec, housekeep.Archive),
		loop.New("cicd-purge", time.Hour, logger, rec, housekeep.Purge),
		loop.New("cicd-train", cicdTrainInterval, logger, rec, trains.Run),
		loop.New("cicd-probe", cicdProbeInterval, logger, rec, insight.Probe.Tick),
		loop.New("cicd-drift", cicdDriftInterval, logger, rec, insight.Drift.Tick),
	}}
	finished, err := subscribe(cb.Bus, natsbus.Subscription{
		Name: bizcicd.FinishedConsumerName, Filter: []string{eventbus.Subject(events.ProducerCicd, events.TopicCicdRunFinished)},
		Handler: cb.Finished.Handle, AckWait: time.Minute, Concurrency: 4,
	})
	if err != nil {
		return nil, err
	}
	if finished != nil {
		l.consumers = append(l.consumers, finished)
	}
	return l, nil
}
