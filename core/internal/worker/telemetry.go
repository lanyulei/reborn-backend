package worker

import (
	"context"
	"log/slog"
	"time"

	biztelemetry "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
	"github.com/lanyulei/reborn/backend/kit/loop"

	"github.com/go-kratos/kratos/v3/transport"
)

const (
	// telemetryAuditInterval 查询审计分区维护的周期：预建未来分区、按保留期删除过期分区。
	telemetryAuditInterval = time.Hour
	// telemetryAuditLock 分区维护的选主锁：建 / 删分区是 DDL，多实例各做一遍只会互相等锁。
	telemetryAuditLock = "telemetry-audit-partition"
)

// TelemetryLoops 日志链路域后台循环。
type TelemetryLoops struct {
	loops []*loop.Loop
}

// Servers 以 transport.Server 形式返回各循环，交给 kratos.App 托管。
func (l *TelemetryLoops) Servers() []transport.Server {
	out := make([]transport.Server, 0, len(l.loops))
	for _, lp := range l.loops {
		out = append(out, lp)
	}
	return out
}

// NewTelemetryLoops 构造日志链路域后台循环：查询审计表的分区维护。数据源探活在数据面（backend/telemetry），不在这里。
func NewTelemetryLoops(audits *biztelemetry.AuditUsecase, locker loop.Locker, logger *slog.Logger, rec loop.Recorder) *TelemetryLoops {
	leader := loop.NewLeader(telemetryAuditLock, locker, logger)
	return &TelemetryLoops{loops: []*loop.Loop{
		// 每轮固定返回 0：删掉分区不代表还有活，等下一个周期。
		loop.New("telemetry-audit-partition", telemetryAuditInterval, logger, rec, func(ctx context.Context) (int, error) {
			return leader.Run(ctx, func(ctx context.Context) (int, error) {
				_, err := audits.Maintain(ctx)
				return 0, err
			})
		}),
	}}
}
