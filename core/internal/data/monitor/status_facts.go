package data

import (
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
)

// StatusFacts 监控域向系统状态页自报的布尔事实（组合根 internal/data/statusfacts 汇总）。
type StatusFacts struct {
	Facts []basedata.StatusFact
}

// NewStatusFacts 监控域的两项：
//   - 至少登记了一个数据源（引导清单）；
//   - 评估引擎有存活的实例（monitor_engine_instance 的心跳在存活窗口内，与「引擎状态」页同一口径）。
func NewStatusFacts() StatusFacts {
	return StatusFacts{Facts: []basedata.StatusFact{
		{
			Key: "monitor_datasource_added",
			SQL: `SELECT EXISTS (SELECT 1 FROM monitor_datasource WHERE delete_time IS NULL)`,
		},
		{
			Key:  "monitor_engine_live",
			SQL:  `SELECT EXISTS (SELECT 1 FROM monitor_engine_instance WHERE last_seen >= now() - make_interval(secs => $1::float8))`,
			Args: []any{biz.EngineAliveWindow.Seconds()},
		},
	}}
}
