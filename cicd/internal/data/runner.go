package data

import (
	"context"
	"errors"
	"fmt"

	"github.com/lanyulei/reborn/backend/cicd/internal/biz"

	"github.com/jackc/pgx/v5"
)

var _ biz.RunnerRepo = (*runnerRepo)(nil)

// runnerRepo 执行节点的只读访问与心跳列回写。
type runnerRepo struct {
	data *Data
}

// NewRunnerRepo new a runnerRepo.
func NewRunnerRepo(data *Data) *runnerRepo { return &runnerRepo{data: data} }

// Find implements biz.RunnerRepo.
func (r *runnerRepo) Find(ctx context.Context, id string) (*biz.Runner, error) {
	var out biz.Runner
	var project *string
	err := r.data.Pool.QueryRow(ctx,
		"SELECT id::text, zone, labels, project_id::text, enabled, maintenance, executor, token_hash FROM cicd_runner WHERE id = $1 AND delete_time IS NULL", id).
		Scan(&out.ID, &out.Zone, &out.Labels, &project, &out.Enabled, &out.Maintenance, &out.Executor, &out.TokenHash)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, biz.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("find cicd runner: %w", err)
	}
	if project != nil {
		out.ProjectID = *project
	}
	return &out, nil
}

// Heartbeat implements biz.RunnerRepo。标签不接受节点自报：标签决定节点能领哪些作业（连同凭据），
// 由管理面登记节点时指定；节点自己改标签就等于自己给自己授权。
func (r *runnerRepo) Heartbeat(ctx context.Context, id string, hb biz.Heartbeat) (enabled, maintenance bool, err error) {
	err = r.data.Pool.QueryRow(ctx,
		`UPDATE cicd_runner SET agent_version = $2, hostname = $3, executor = $4, capacity = $5, running = $6, last_seen = now()
		 WHERE id = $1 AND delete_time IS NULL RETURNING enabled, maintenance`,
		id, hb.AgentVersion, hb.Hostname, hb.Executor, hb.Capacity, hb.Running).Scan(&enabled, &maintenance)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, false, biz.ErrNotFound
	}
	if err != nil {
		return false, false, fmt.Errorf("write cicd runner heartbeat: %w", err)
	}
	return enabled, maintenance, nil
}
