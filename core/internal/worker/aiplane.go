package worker

import (
	"context"
	"log/slog"
	"time"

	bizaiplane "github.com/lanyulei/reborn/backend/core/internal/biz/aiplane"
	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/events"
	"github.com/lanyulei/reborn/backend/kit/eventbus/natsbus"
	"github.com/lanyulei/reborn/backend/kit/loop"

	"github.com/go-kratos/kratos/v3/transport"
)

// AILoops AI 网关分组：数据面的平台自监控事件（reborn.ai.runner.alert）的消费者——写成通知事件发给管理员角色。
// 未接入总线时分组为空（数据面那边也只记日志）。
type AILoops struct {
	servers []transport.Server
}

// Servers 以 transport.Server 形式返回各组件。
func (l *AILoops) Servers() []transport.Server { return l.servers }

// machineTokenPruneBatch 每轮清理的签发记录条数上限。
const machineTokenPruneBatch = 5000

// NewAILoops 构造 AI 网关分组：机器令牌签发记录的保留期清理（恒有）与自监控事件消费者（接入总线时）。
func NewAILoops(bus *natsbus.Bus, alerts *bizaiplane.AlertConsumer, plane *bizaiplane.PlaneUsecase, logger *slog.Logger, rec loop.Recorder) (*AILoops, error) {
	l := &AILoops{servers: []transport.Server{
		loop.New("machine-token-prune", time.Hour, logger, rec, func(ctx context.Context) (int, error) {
			return plane.PruneMachineTokens(ctx, machineTokenPruneBatch)
		}),
	}}
	sub, err := subscribe(bus, natsbus.Subscription{
		Name:    bizaiplane.AlertConsumerName,
		Filter:  []string{eventbus.Subject(events.ProducerAI, events.TopicAIRunnerAlert)},
		Handler: alerts.Handle,
	})
	if err != nil {
		return nil, err
	}
	if sub != nil {
		l.servers = append(l.servers, sub)
	}
	return l, nil
}
