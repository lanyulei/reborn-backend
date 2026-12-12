// Package worker 把 biz 用例包成 kratos 托管的后台组件（kit/loop 循环）：
//   - datasource-health：每分钟探活全部启用的数据源并写健康状态。多副本下经 PG advisory lock 选主，
//     同一时刻只有一个副本在探（否则副本数越多对后端的探活请求越多）。
//
// 角色门控在 server 装配层（worker 角色才启动这些组件）。
package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/kit/loop"

	"github.com/go-kratos/kratos/v3/transport"
	"github.com/google/wire"
)

// ProviderSet is worker providers.
var ProviderSet = wire.NewSet(NewSet)

// HealthProber 数据源探活（biz.HealthUsecase 实现）：一轮探完全部数据源。
type HealthProber interface {
	Run(ctx context.Context) (int, error)
}

const (
	// healthInterval 探活周期。
	healthInterval = time.Minute
	// healthLeaderKey 探活选主的锁键。
	healthLeaderKey = "telemetry:health"
)

// Set 全部后台组件。
type Set struct {
	servers []transport.Server
}

// Servers 以 transport.Server 形式返回各组件。
func (s *Set) Servers() []transport.Server { return s.servers }

// NewSet 装配后台组件。
func NewSet(health HealthProber, locker loop.Locker, logger *slog.Logger, rec loop.Recorder) *Set {
	leader := loop.NewLeader(healthLeaderKey, locker, logger)
	return &Set{servers: []transport.Server{
		loop.New("datasource-health", healthInterval, logger, rec, func(ctx context.Context) (int, error) {
			return leader.Run(ctx, health.Run)
		}),
	}}
}
