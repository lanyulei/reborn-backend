package data

import (
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
)

// StatusFacts 值班域向系统状态页自报的布尔事实（组合根 internal/data/statusfacts 汇总）。
type StatusFacts struct {
	Facts []basedata.StatusFact
}

// NewStatusFacts 引导清单里属于值班域的一项：至少建了一张值班表。
func NewStatusFacts() StatusFacts {
	return StatusFacts{Facts: []basedata.StatusFact{{
		Key: "oncall_schedule_created",
		SQL: `SELECT EXISTS (SELECT 1 FROM oncall_schedule WHERE delete_time IS NULL)`,
	}}}
}
