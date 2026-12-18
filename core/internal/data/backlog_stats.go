package data

import (
	"context"
	"fmt"
	"strings"
)

// 后台循环的积压观测：每个队列型的表各报两个数——待处理条数、最老一条等了多久。正常时都接近 0；
// worker 没起来、循环卡住、或处理不过来时上涨。只读，一条语句（各队列按自己的部分索引取待处理行），
// 由 /metrics 抓取时现查。队列名与 internal/worker 里的循环名一致，便于和 core_loop_runs_total 对照。
//
// 各队列的待处理条件由拥有那张表的仓储自报（BacklogSource），本包只负责把它们拼成一条 UNION ALL 并扫描结果；
// 组合根（internal/data/backlogs）收集各域的来源。新加一个出队循环时在所属域的 Backlogs 里加一条，
// TestIntegration_LoopBacklogs 会核对清单里的每个队列都查得出来。
//
// 流程作业（workflow_job）另有更细的指标（core_workflow_jobs_*），不在此列。

// BacklogSource 一个出队循环的积压自报。
type BacklogSource interface {
	// Queue 队列名（与 internal/worker 里的循环名一致，即指标 core_loop_backlog{loop} 的取值）。
	Queue() string
	// BacklogSQL 两列、一行的语句：`SELECT count(*), min(等待起点) FROM … WHERE 待处理条件`——第一列为待处理条数
	// （bigint），第二列为最早一条开始等待的时刻（timestamptz，没有待处理行时为 NULL）。不带参数。
	BacklogSQL() string
}

// Backlog 最简单的 BacklogSource：队列名 + 语句（kit/dbx.LeaseQueue.BacklogSQL 可直接生成语句）。
type Backlog struct {
	Name string
	SQL  string
}

// Queue implements BacklogSource.
func (b Backlog) Queue() string { return b.Name }

// BacklogSQL implements BacklogSource.
func (b Backlog) BacklogSQL() string { return b.SQL }

// CoreOutboxBacklog 事件总线 relay（event-relay 循环）的积压：core 发件箱里待发送的事件。
var CoreOutboxBacklog = Backlog{Name: "event-relay", SQL: "SELECT count(*), min(event_time) FROM " + coreOutboxTable + " WHERE status = 1"}

// CmdbOutboxBacklog 代发资源管理发件箱的 relay（event-relay-cmdb 循环）的积压。
var CmdbOutboxBacklog = Backlog{Name: "event-relay-cmdb", SQL: "SELECT count(*), min(event_time) FROM " + cmdbOutboxTable + " WHERE status = 1"}

// BacklogStatsRepo 后台循环积压的数据源。它是 server.BacklogStats 的实现，在组合根 wire.Bind；本包不得
// import server（depguard），接口是否满足由 wire 生成时校验。
type BacklogStatsRepo struct {
	db  Queryer
	sql string
}

// NewBacklogStatsRepo 由各队列的自报拼出积压查询；队列名重复是装配错误。
func NewBacklogStatsRepo(data *Data, sources []BacklogSource) (*BacklogStatsRepo, error) {
	sql, err := BacklogsSQL(sources)
	if err != nil {
		return nil, err
	}
	return &BacklogStatsRepo{db: data.Pool, sql: sql}, nil
}

// BacklogsSQL 把各队列的自报拼成一条 UNION ALL：每段三列——队列名、待处理条数、最早一条已等待的秒数（空队列为 0）。
func BacklogsSQL(sources []BacklogSource) (string, error) {
	if len(sources) == 0 {
		return "", fmt.Errorf("loop backlogs: no queue registered")
	}
	seen := make(map[string]struct{}, len(sources))
	parts := make([]string, 0, len(sources))
	for _, s := range sources {
		name := s.Queue()
		if name == "" || strings.ContainsAny(name, "'\\") {
			return "", fmt.Errorf("loop backlogs: invalid queue name %q", name)
		}
		if _, dup := seen[name]; dup {
			return "", fmt.Errorf("loop backlogs: queue %q registered twice", name)
		}
		seen[name] = struct{}{}
		parts = append(parts, fmt.Sprintf("SELECT '%s', s.n, COALESCE(EXTRACT(EPOCH FROM now() - s.oldest), 0) FROM (%s) AS s(n, oldest)", name, s.BacklogSQL()))
	}
	return strings.Join(parts, "\nUNION ALL "), nil
}

// LoopBacklogs 各队列的待处理条数与最老一条的等待秒数（队列名 → 值）。失败返回错误，由调用方决定是否上报。
func (r *BacklogStatsRepo) LoopBacklogs(ctx context.Context) (counts map[string]int64, oldestSeconds map[string]float64, err error) {
	rows, err := r.db.Query(ctx, r.sql)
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
