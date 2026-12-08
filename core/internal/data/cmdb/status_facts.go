package data

import (
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
)

// StatusFacts CMDB 域向系统状态页自报的布尔事实（组合根 internal/data/statusfacts 汇总）。
type StatusFacts struct {
	Facts []basedata.StatusFact
}

// NewStatusFacts 引导清单里属于 CMDB 的一项：登记过资源同步源，或已经有资源（手工录入 / 导入的也算）。
func NewStatusFacts() StatusFacts {
	return StatusFacts{Facts: []basedata.StatusFact{{
		Key: "cmdb_populated",
		SQL: `SELECT EXISTS (SELECT 1 FROM cmdb_sync_source WHERE delete_time IS NULL)
		          OR EXISTS (SELECT 1 FROM cmdb_ci WHERE delete_time IS NULL)`,
	}}}
}
