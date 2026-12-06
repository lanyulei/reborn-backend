package worker

import (
	"log/slog"
	"time"

	bizagent "github.com/lanyulei/reborn/backend/core/internal/biz/agent"
	"github.com/lanyulei/reborn/backend/kit/loop"

	"github.com/go-kratos/kratos/v3/transport"
)

// 智能体域后台循环的周期。
const (
	// agentScheduleInterval 定时触发器的领取周期（到点到入队最多等这么久）。领取靠行锁 + SKIP LOCKED，多实例无需选主。
	agentScheduleInterval = 30 * time.Second
	// agentPurgeInterval 结束运行的清理周期（保留期见 biz/agent）；幂等，多实例并发只是重复的空删除。
	agentPurgeInterval = time.Hour
	// agentFeedInterval 事件流触发器（告警 / 工单）的拉取周期：事件发生到入队最多等这么久。行锁 + SKIP LOCKED，多实例无需选主。
	agentFeedInterval = 15 * time.Second
	// agentNotifyInterval 运行通知的领取周期（运行状态由数据面直接写库，core 靠这条循环发现）。
	agentNotifyInterval = 15 * time.Second
	// agentFollowupInterval 到点跟进事项的领取周期（跟进的延迟至少 10 分钟，分钟级的精度足够）。
	agentFollowupInterval = time.Minute
	// agentAnchorInterval 结论写回关联对象的周期。
	agentAnchorInterval = 20 * time.Second
)

// AgentLoops 智能体域后台循环（运行本身在 AI 数据面执行；core 只负责按时把运行放进队列、清理过期记录）。
type AgentLoops struct {
	loops []*loop.Loop
}

// Servers 以 transport.Server 形式返回各循环。
func (l *AgentLoops) Servers() []transport.Server {
	out := make([]transport.Server, 0, len(l.loops))
	for _, lp := range l.loops {
		out = append(out, lp)
	}
	return out
}

// AgentLoopDeps 智能体域后台循环的依赖。
type AgentLoopDeps struct {
	Triggers  *bizagent.TriggerUsecase
	Runs      *bizagent.RunUsecase
	Notifier  *bizagent.RunNotifier
	Followups *bizagent.FollowupUsecase
	Anchors   *bizagent.AnchorPoster
	Logger    *slog.Logger
	Recorder  loop.Recorder
}

// NewAgentLoops 构造智能体域后台循环：到期的定时触发器入队运行；事件流触发器（告警 / 工单 / Agent 接力）拉取新事件入队；
// 到点的跟进事项入队运行；运行到了要人知道的状态发通知；成功运行的结论写回关联对象；结束超过保留期的运行清理。
func NewAgentLoops(d AgentLoopDeps) *AgentLoops {
	return &AgentLoops{loops: []*loop.Loop{
		loop.New("agent-schedule", agentScheduleInterval, d.Logger, d.Recorder, d.Triggers.FireSchedules),
		loop.New("agent-feed", agentFeedInterval, d.Logger, d.Recorder, d.Triggers.FireFeeds),
		loop.New("agent-followup", agentFollowupInterval, d.Logger, d.Recorder, d.Followups.FireDue),
		loop.New("agent-notify", agentNotifyInterval, d.Logger, d.Recorder, d.Notifier.Run),
		loop.New("agent-anchor", agentAnchorInterval, d.Logger, d.Recorder, d.Anchors.Run),
		loop.New("agent-purge", agentPurgeInterval, d.Logger, d.Recorder, d.Runs.Purge),
	}}
}
