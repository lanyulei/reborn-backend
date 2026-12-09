package data

import (
	"context"
	"fmt"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/heartbeat"

	"github.com/jackc/pgx/v5"
)

// 系统状态页用的两项只读事实：数据库服务端版本，以及在线的服务实例（kit/heartbeat 登记在
// system_service_instance 里的心跳）。与 /healthz 的探活同属 HealthProbe：都是「基础设施现在什么样」。
// 多实例：只读、无共享状态。

// maxServiceInstances 一次最多取回的在线实例数（防御：正常部署是个位数到几十个）。
const maxServiceInstances = 500

// ServiceInstances 心跳在存活窗口内的全部实例，按服务名、启动时间排序。表不存在（迁移未执行）或查询失败返回错误，
// 调用方按「未知」处理。
func (p *HealthProbe) ServiceInstances(ctx context.Context) ([]heartbeat.Instance, error) {
	rows, err := p.data.Pool.Query(ctx,
		`SELECT service, version, roles FROM system_service_instance
		 WHERE heartbeat_time > now() - make_interval(secs => $1::float8)
		 ORDER BY service, start_time, id LIMIT $2`, heartbeat.AliveWindow.Seconds(), maxServiceInstances)
	if err != nil {
		return nil, fmt.Errorf("list service instances: %w", err)
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (heartbeat.Instance, error) {
		var (
			it    heartbeat.Instance
			roles string
		)
		if err := row.Scan(&it.Service, &it.Version, &roles); err != nil {
			return it, err
		}
		if roles != "" {
			it.Roles = strings.Split(roles, ",")
		}
		return it, nil
	})
	if err != nil {
		return nil, fmt.Errorf("list service instances: %w", err)
	}
	return items, nil
}

// DatabaseVersion 数据库服务端版本，形如 "PostgreSQL 18.0"；读不到返回空串。server_version 在发行版的包里
// 带有构建后缀（"18.0 (Debian 18.0-1.pgdg13+3)"），只取第一段。
func (p *HealthProbe) DatabaseVersion(ctx context.Context) string {
	var raw string
	if err := p.data.Pool.QueryRow(ctx, `SELECT current_setting('server_version')`).Scan(&raw); err != nil {
		return ""
	}
	version, _, _ := strings.Cut(strings.TrimSpace(raw), " ")
	if version == "" {
		return ""
	}
	return "PostgreSQL " + version
}
