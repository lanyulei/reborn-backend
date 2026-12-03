package data

import (
	"context"
	"fmt"
)

// 后台循环的积压观测：每个队列型的表各报两个数——待处理条数、最老一条等了多久。正常时都接近 0；
// worker 没起来、循环卡住、或处理不过来时上涨。只读，一条语句（各队列按自己的部分索引取待处理行），
// 由 /metrics 抓取时现查。队列名与 internal/worker 里的循环名一致，便于和 core_loop_runs_total 对照。
//
// 流程作业（workflow_job）另有更细的指标（core_workflow_jobs_*），不在此列。
const loopBacklogsSQL = `
SELECT 'ticket-action', count(*), COALESCE(EXTRACT(EPOCH FROM now() - min(create_time)), 0) FROM ticket_action WHERE status = 1
UNION ALL SELECT 'incident-action', count(*), COALESCE(EXTRACT(EPOCH FROM now() - min(create_time)), 0) FROM incident_action WHERE status = 1
UNION ALL SELECT 'incident-webhook', count(*), COALESCE(EXTRACT(EPOCH FROM now() - min(create_time)), 0) FROM incident_outbox WHERE status = 1
UNION ALL SELECT 'monitor-action', count(*), COALESCE(EXTRACT(EPOCH FROM now() - min(create_time)), 0) FROM monitor_alert_action WHERE status = 1 AND kind <> 3
UNION ALL SELECT 'monitor-action-ai', count(*), COALESCE(EXTRACT(EPOCH FROM now() - min(create_time)), 0) FROM monitor_alert_action WHERE status = 1 AND kind = 3
UNION ALL SELECT 'monitor-notify', count(*), COALESCE(EXTRACT(EPOCH FROM now() - min(create_time)), 0) FROM monitor_notify_outbox WHERE status = 1
UNION ALL SELECT 'monitor-engine-notify', count(*), COALESCE(EXTRACT(EPOCH FROM now() - min(create_time)), 0) FROM monitor_engine_event WHERE status = 1
UNION ALL SELECT 'knowledge-ingest', count(*), COALESCE(EXTRACT(EPOCH FROM now() - min(create_time)), 0) FROM knowledge_ingest_job WHERE status = 1
UNION ALL SELECT 'knowledge-index', count(*), COALESCE(EXTRACT(EPOCH FROM now() - min(create_time)), 0) FROM knowledge_index_job WHERE status = 1
UNION ALL SELECT 'job-signal', count(*), COALESCE(EXTRACT(EPOCH FROM now() - min(create_time)), 0) FROM job_trigger_fire WHERE signal_state = 1
UNION ALL SELECT 'event-relay', count(*), COALESCE(EXTRACT(EPOCH FROM now() - min(event_time)), 0) FROM system_event_outbox WHERE status = 1`

// BacklogStatsRepo 后台循环积压的数据源。它是 server.BacklogStats 的实现，在组合根 wire.Bind；本包不得
// import server（depguard），接口是否满足由 wire 生成时校验。
type BacklogStatsRepo struct {
	db Queryer
}

// NewBacklogStatsRepo new a BacklogStatsRepo.
func NewBacklogStatsRepo(data *Data) *BacklogStatsRepo { return &BacklogStatsRepo{db: data.Pool} }

// LoopBacklogs 各队列的待处理条数与最老一条的等待秒数（队列名 → 值）。失败返回错误，由调用方决定是否上报。
func (r *BacklogStatsRepo) LoopBacklogs(ctx context.Context) (counts map[string]int64, oldestSeconds map[string]float64, err error) {
	rows, err := r.db.Query(ctx, loopBacklogsSQL)
	if err != nil {
		return nil, nil, fmt.Errorf("loop backlogs: %w", err)
	}
	defer rows.Close()
	counts, oldestSeconds = map[string]int64{}, map[string]float64{}
	for rows.Next() {
		var name string
		var n int64
		var oldest float64
		if err := rows.Scan(&name, &n, &oldest); err != nil {
			return nil, nil, fmt.Errorf("scan loop backlog: %w", err)
		}
		counts[name], oldestSeconds[name] = n, oldest
	}
	return counts, oldestSeconds, rows.Err()
}
