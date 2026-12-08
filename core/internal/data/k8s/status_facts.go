package data

import (
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
)

// StatusFacts 容器平台域向系统状态页自报的布尔事实（组合根 internal/data/statusfacts 汇总）。
type StatusFacts struct {
	Facts []basedata.StatusFact
}

// NewStatusFacts 容器平台域的两项：
//   - 至少登记了一个集群（引导清单）；
//   - 数据面有存活的实例（k8s_instance 的心跳在存活窗口内，与定位实例的 instanceResolver 同一口径）。
func NewStatusFacts() StatusFacts {
	return StatusFacts{Facts: []basedata.StatusFact{
		{
			Key: "k8s_cluster_added",
			SQL: `SELECT EXISTS (SELECT 1 FROM k8s_cluster WHERE delete_time IS NULL)`,
		},
		{
			Key:  "k8s_plane_live",
			SQL:  `SELECT EXISTS (SELECT 1 FROM k8s_instance WHERE heartbeat_time > now() - make_interval(secs => $1::float8))`,
			Args: []any{instanceLiveSeconds},
		},
	}}
}
