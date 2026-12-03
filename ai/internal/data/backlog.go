package data

import (
	"context"
)

// Backlog 后台循环的积压观测（/metrics 抓取时现查，只读一条语句）：队列名与 worker 里的循环名一致。
type Backlog struct {
	data *Data
}

// NewBacklog new a Backlog.
func NewBacklog(d *Data) *Backlog { return &Backlog{data: d} }

const backlogSQL = `
SELECT 'agent-runner', count(*), COALESCE(EXTRACT(EPOCH FROM now() - min(queued_time)), 0) FROM agent_task WHERE status = 'queued'
UNION ALL SELECT 'event-relay', count(*), COALESCE(EXTRACT(EPOCH FROM now() - min(event_time)), 0) FROM agent_event_outbox WHERE status = 1`

// Backlogs 队列名 → 待处理条数与最早一条已等待的秒数。
func (b *Backlog) Backlogs(ctx context.Context) (map[string]int64, map[string]float64, error) {
	rows, err := b.data.Pool.Query(ctx, backlogSQL)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	counts, ages := map[string]int64{}, map[string]float64{}
	for rows.Next() {
		var name string
		var n int64
		var age float64
		if err := rows.Scan(&name, &n, &age); err != nil {
			return nil, nil, err
		}
		counts[name], ages[name] = n, age
	}
	return counts, ages, rows.Err()
}
