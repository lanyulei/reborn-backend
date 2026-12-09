package data

import (
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
)

// StatusFacts 持续交付域向系统状态页自报的布尔事实（组合根 internal/data/statusfacts 汇总）。
type StatusFacts struct {
	Facts []basedata.StatusFact
}

// NewStatusFacts 持续交付域的两项：登记过启用的执行节点、其中有在线的（心跳在在线窗口内，与执行节点页同一口径）。
func NewStatusFacts() StatusFacts {
	return StatusFacts{Facts: []basedata.StatusFact{
		{
			Key: "cicd_runner_registered",
			SQL: `SELECT EXISTS (SELECT 1 FROM cicd_runner WHERE delete_time IS NULL AND enabled)`,
		},
		{
			Key:  "cicd_runner_live",
			SQL:  `SELECT EXISTS (SELECT 1 FROM cicd_runner WHERE delete_time IS NULL AND enabled AND last_seen > now() - make_interval(secs => $1::float8))`,
			Args: []any{biz.RunnerOnlineWindow.Seconds()},
		},
	}}
}
