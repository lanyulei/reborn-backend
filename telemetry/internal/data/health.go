package data

import (
	"context"
	"fmt"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"

	"github.com/jackc/pgx/v5"
)

// healthRepo 数据源健康状态：数据面唯一写入的表（telemetry_datasource_health）。
type healthRepo struct {
	data *Data
}

var _ biz.HealthRepo = (*healthRepo)(nil)

// NewHealthRepo new a healthRepo.
func NewHealthRepo(d *Data) *healthRepo { return &healthRepo{data: d} }

// ListProbeIDs implements biz.HealthRepo：启用、未删除、不是外链型的数据源。
func (r *healthRepo) ListProbeIDs(ctx context.Context) ([]string, error) {
	rows, err := r.data.Pool.Query(ctx, `
SELECT id::text FROM telemetry_datasource
WHERE delete_time IS NULL AND enabled AND signal <> $1
ORDER BY id`, tc.SignalLink)
	if err != nil {
		return nil, fmt.Errorf("list telemetry datasources to probe: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("scan telemetry datasources to probe: %w", err)
	}
	return ids, nil
}

// Save implements biz.HealthRepo：upsert，检查时间取数据库时钟。
func (r *healthRepo) Save(ctx context.Context, datasourceID string, status int32, errMsg string, latencyMs int32) error {
	_, err := r.data.Pool.Exec(ctx, `
INSERT INTO telemetry_datasource_health (datasource_id, status, error, latency_ms, check_time)
VALUES ($1, $2, $3, $4, now())
ON CONFLICT (datasource_id) DO UPDATE
SET status = EXCLUDED.status, error = EXCLUDED.error, latency_ms = EXCLUDED.latency_ms, check_time = EXCLUDED.check_time`,
		datasourceID, status, errMsg, latencyMs)
	if err != nil {
		return fmt.Errorf("save telemetry datasource health: %w", err)
	}
	return nil
}
