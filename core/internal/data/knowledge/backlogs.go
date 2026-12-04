package data

import (
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/knowledge"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
)

// Backlogs 知识库域出队循环的积压自报：导入任务（knowledge-ingest）与索引任务（knowledge-index）。
type Backlogs struct {
	Sources []basedata.BacklogSource
}

// NewBacklogs 收集本域的积压自报（组合根 internal/data/backlogs 汇总）。
func NewBacklogs(ingest *ingestRepo, index *indexRepo) Backlogs {
	return Backlogs{Sources: []basedata.BacklogSource{ingest.Backlog(), index.Backlog()}}
}

// Backlog 导入任务表的积压自报（排队中的；已领取执行中的不算）。
func (r *ingestRepo) Backlog() basedata.BacklogSource {
	return basedata.Backlog{Name: "knowledge-ingest", SQL: fmt.Sprintf("SELECT count(*), min(create_time) FROM knowledge_ingest_job WHERE status = %d", biz.JobQueued)}
}

// Backlog 索引任务表的积压自报。
func (r *indexRepo) Backlog() basedata.BacklogSource {
	return basedata.Backlog{Name: "knowledge-index", SQL: fmt.Sprintf("SELECT count(*), min(create_time) FROM knowledge_index_job WHERE status = %d", biz.IndexPending)}
}
