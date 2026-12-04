package data

import (
	"context"
	"fmt"
)

// ListEnvs implements biz.CIIndexRepo。monitor_ci_index 是 CMDB 资源在监控侧的物化副本（本域的表）。
func (r *ciIndexRepo) ListEnvs(ctx context.Context, limit int) ([]string, error) {
	rows, err := r.data.Pool.Query(ctx,
		"SELECT DISTINCT env FROM monitor_ci_index WHERE valid AND env <> '' ORDER BY env LIMIT $1", limit)
	if err != nil {
		return nil, fmt.Errorf("list monitor ci envs: %w", err)
	}
	defer rows.Close()
	out := make([]string, 0, 8)
	for rows.Next() {
		var env string
		if err := rows.Scan(&env); err != nil {
			return nil, fmt.Errorf("scan monitor ci env: %w", err)
		}
		out = append(out, env)
	}
	return out, rows.Err()
}
