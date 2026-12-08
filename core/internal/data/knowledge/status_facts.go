package data

import (
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
)

// StatusFacts 知识库域向系统状态页自报的布尔事实（组合根 internal/data/statusfacts 汇总）。
type StatusFacts struct {
	Facts []basedata.StatusFact
}

// NewStatusFacts 知识库域的一项：数据库装了 pgvector 扩展（没装时向量检索关闭、只走全文，与启动探测同一口径）。
func NewStatusFacts() StatusFacts {
	return StatusFacts{Facts: []basedata.StatusFact{{
		Key: "pgvector_installed",
		SQL: `SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'vector')`,
	}}}
}
