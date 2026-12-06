package data

import (
	"context"
	"fmt"
	"strconv"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

var (
	_ biz.ProbeRepo      = (*insightRepo)(nil)
	_ biz.ChangeFeedRepo = (*insightRepo)(nil)
)

// insightRepo 洞察类只读查询：探针成功率、给 monitor 的变更事件源。
type insightRepo struct {
	data *basedata.Data
}

// NewInsightRepo new an insightRepo.
func NewInsightRepo(data *basedata.Data) *insightRepo { return &insightRepo{data: data} }

// PipelineRuns implements biz.ProbeRepo.
func (r *insightRepo) PipelineRuns(ctx context.Context, pipelineID string, since time.Time) (total, succeeded int64, err error) {
	if err := r.data.Pool.QueryRow(ctx,
		// 分母只算成功 + 失败：取消 / 结果未知不是探针结论，算进去会把成功率压低。
		"SELECT count(*) FILTER (WHERE status IN ("+sqlRunSucceeded+", "+strconv.Itoa(int(cc.RunFailed))+")), count(*) FILTER (WHERE status = "+sqlRunSucceeded+") FROM cicd_run WHERE pipeline_id = $1 AND create_time >= $2",
		pipelineID, since).Scan(&total, &succeeded); err != nil {
		return 0, 0, fmt.Errorf("count cicd probe runs: %w", err)
	}
	return total, succeeded, nil
}

// ReleasesInWindow implements biz.ChangeFeedRepo.
func (r *insightRepo) ReleasesInWindow(ctx context.Context, from, to time.Time, limit int) ([]*biz.Release, error) {
	rows, err := r.data.Pool.Query(ctx,
		"SELECT "+releaseColumns+" FROM cicd_release r WHERE r.create_time >= $1 AND r.create_time < $2 ORDER BY r.create_time DESC LIMIT $3", from, to, limit)
	if err != nil {
		return nil, fmt.Errorf("list cicd releases in window: %w", err)
	}
	defer rows.Close()
	var items []*biz.Release
	for rows.Next() {
		rel, err := scanRelease(rows.Scan)
		if err != nil {
			return nil, err
		}
		items = append(items, rel)
	}
	return items, rows.Err()
}

// overviewP2 总览的 P2 指标：近 1 小时 runner 作业排队等待（平均 / P95）、近 24 小时 infra 失败占比、近 7 天发布成功率、策略拦截数。
func (r *statsRepo) overviewP2(ctx context.Context, o *biz.Overview) error {
	var avg, p95 *float64
	if err := r.data.Pool.QueryRow(ctx,
		`SELECT avg(EXTRACT(EPOCH FROM start_time - create_time)), percentile_cont(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM start_time - create_time))
		 FROM cicd_run_job WHERE kind = $1 AND start_time > now() - interval '1 hour'`, cc.JobKindRunner).Scan(&avg, &p95); err != nil {
		return fmt.Errorf("cicd overview queue wait: %w", err)
	}
	if avg != nil {
		o.AvgQueueWaitSeconds1h = *avg
	}
	if p95 != nil {
		o.QueueWaitP95Seconds1h = *p95
	}
	var finished, infra, rels, relsOK int64
	if err := r.data.Pool.QueryRow(ctx,
		`SELECT (SELECT count(*) FROM cicd_run_job WHERE kind = $1 AND finish_time > now() - interval '24 hours' AND status >= 5),
		        (SELECT count(*) FROM cicd_run_job WHERE kind = $1 AND finish_time > now() - interval '24 hours' AND status = 6 AND failure_class = $2),
		        (SELECT count(*) FROM cicd_release WHERE create_time > now() - interval '7 days' AND status >= 4),
		        (SELECT count(*) FROM cicd_release WHERE create_time > now() - interval '7 days' AND status = 4),
		        (SELECT count(*) FROM cicd_policy_hit WHERE create_time > now() - interval '24 hours' AND result = $3)`,
		cc.JobKindRunner, cc.FailureInfra, cc.PolicyHitBlocked).Scan(&finished, &infra, &rels, &relsOK, &o.PolicyBlocks24h); err != nil {
		return fmt.Errorf("cicd overview rates: %w", err)
	}
	if finished > 0 {
		o.InfraFailureRate24h = float64(infra) / float64(finished)
	}
	if rels > 0 {
		o.ReleaseSuccessRate7d = float64(relsOK) / float64(rels)
	}
	return nil
}
