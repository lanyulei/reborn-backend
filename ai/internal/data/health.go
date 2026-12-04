package data

import "context"

// Health 探活数据源：数据库连通性。
type Health struct {
	data *Data
}

// NewHealth new a Health.
func NewHealth(d *Data) *Health { return &Health{data: d} }

// Ping 数据库连通性。
func (h *Health) Ping(ctx context.Context) error { return h.data.Ping(ctx) }
