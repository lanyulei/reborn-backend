package testfake

import (
	"context"
	"sync"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/core/migrations"
	"github.com/lanyulei/reborn/backend/kit/heartbeat"
)

// HasPresetPassword implements biz.PresetPasswordReader：语义对齐 data 层（账号不存在为 false；口令只做相等比较）。
func (s *Store) HasPresetPassword(_ context.Context, userID string) (bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	u, ok := s.users[userID]
	return ok && u.Password == biz.PresetAdminPasswordHash, nil
}

// StatusProbe 系统状态用例四路依赖的可编程桩：实现 biz.InfraProbe / biz.StatusFactReader /
// biz.AIPlaneProbe / biz.TelemetryPlaneProbe。
// 零值 = 数据库连通、未接入总线、结构版本一致、没有在线实例、没有任何事实、AI 与日志链路数据面未配置。
type StatusProbe struct {
	mu sync.Mutex
	// PingErr 数据库探活的结果；BusConfigured / BusErr 事件总线；Schema 结构版本（零值按 ok 返回）。
	PingErr       error
	BusConfigured bool
	BusErr        error
	Schema        migrations.Status
	// DBVersion 数据库服务端版本；Instances 在线的服务实例，InstancesErr 非 nil 表示登记表读不出来。
	DBVersion    string
	Instances    []heartbeat.Instance
	InstancesErr error
	// Facts 布尔事实；FactsErr 非 nil 时与 Facts 一并返回（部分失败）。
	Facts    map[string]bool
	FactsErr error
	// AI AI 数据面的状态。
	AI biz.AIPlaneState
	// Telemetry 日志链路数据面的状态。
	Telemetry biz.TelemetryPlaneState
	// Block 非 nil 时各路探测都先等它关闭或 ctx 结束（模拟卡住的依赖）。
	Block chan struct{}
}

func (p *StatusProbe) wait(ctx context.Context) {
	if p.Block == nil {
		return
	}
	select {
	case <-p.Block:
	case <-ctx.Done():
	}
}

// Ping implements biz.InfraProbe.
func (p *StatusProbe) Ping(ctx context.Context) error {
	p.wait(ctx)
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.PingErr != nil {
		return p.PingErr
	}
	return ctx.Err()
}

// BusState implements biz.InfraProbe.
func (p *StatusProbe) BusState() (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.BusConfigured, p.BusErr
}

// SchemaStatus implements biz.InfraProbe.
func (p *StatusProbe) SchemaStatus(context.Context) migrations.Status {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.Schema.State == "" {
		return migrations.Evaluate(migrations.Latest(), false, true)
	}
	return p.Schema
}

// DatabaseVersion implements biz.InfraProbe.
func (p *StatusProbe) DatabaseVersion(context.Context) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.DBVersion
}

// ServiceInstances implements biz.InfraProbe.
func (p *StatusProbe) ServiceInstances(context.Context) ([]heartbeat.Instance, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]heartbeat.Instance(nil), p.Instances...), p.InstancesErr
}

// StatusFacts implements biz.StatusFactReader.
func (p *StatusProbe) StatusFacts(ctx context.Context) (map[string]bool, error) {
	p.wait(ctx)
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := make(map[string]bool, len(p.Facts))
	for k, v := range p.Facts {
		out[k] = v
	}
	return out, p.FactsErr
}

// AIPlaneState implements biz.AIPlaneProbe.
func (p *StatusProbe) AIPlaneState(ctx context.Context) biz.AIPlaneState {
	p.wait(ctx)
	p.mu.Lock()
	defer p.mu.Unlock()
	if ctx.Err() != nil {
		return biz.AIPlaneState{Configured: p.AI.Configured}
	}
	return p.AI
}

// TelemetryPlaneState implements biz.TelemetryPlaneProbe.
func (p *StatusProbe) TelemetryPlaneState(ctx context.Context) biz.TelemetryPlaneState {
	p.wait(ctx)
	p.mu.Lock()
	defer p.mu.Unlock()
	if ctx.Err() != nil {
		return biz.TelemetryPlaneState{Configured: p.Telemetry.Configured}
	}
	return p.Telemetry
}
