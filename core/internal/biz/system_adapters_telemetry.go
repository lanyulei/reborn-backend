package biz

import (
	"context"

	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	biztelemetry "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
)

// telemetryPlaneProbe 以日志链路数据面客户端实现 bizsystem.TelemetryPlaneProbe
// （system 不能 import telemetry，经组合根以 biz/telemetry.Plane 适配）。
type telemetryPlaneProbe struct {
	plane biztelemetry.Plane
}

// NewTelemetryPlaneProbe 系统状态页的日志链路数据面探测。
func NewTelemetryPlaneProbe(plane biztelemetry.Plane) bizsystem.TelemetryPlaneProbe {
	return telemetryPlaneProbe{plane: plane}
}

// TelemetryPlaneState implements bizsystem.TelemetryPlaneProbe：未配置不发请求；已配置则以 core
// 服务身份调一次能力状态接口（受 ctx 截止时间约束），失败（不可达 / 超时 / 身份校验不过）
// 一律按不可达处理，错误原文不外传。
func (p telemetryPlaneProbe) TelemetryPlaneState(ctx context.Context) bizsystem.TelemetryPlaneState {
	if !p.plane.Configured() {
		return bizsystem.TelemetryPlaneState{}
	}
	if _, err := p.plane.Status(ctx); err != nil {
		return bizsystem.TelemetryPlaneState{Configured: true}
	}
	return bizsystem.TelemetryPlaneState{Configured: true, Reachable: true}
}
