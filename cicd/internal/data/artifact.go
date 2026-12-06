package data

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/lanyulei/reborn/backend/cicd/internal/biz"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"

	"github.com/jackc/pgx/v5"
)

var _ biz.ArtifactRepo = (*artifactRepo)(nil)

// artifactRepo 运行制品的元数据表。
type artifactRepo struct {
	data *Data
}

// NewArtifactRepo new an artifactRepo.
func NewArtifactRepo(data *Data) *artifactRepo { return &artifactRepo{data: data} }

// Scope implements biz.ArtifactRepo：一条语句完成令牌围栏（与 cacheRepo.Project 同一口径）并取作业所属项目、运行与作业名。
func (r *artifactRepo) Scope(ctx context.Context, jobID, runnerID, leaseToken string) (projectID, runID, jobName string, err error) {
	err = r.data.Pool.QueryRow(ctx,
		`SELECT j.project_id::text, j.run_id::text, j.name FROM cicd_run_job j
		 WHERE j.id = $1 AND j.runner_id = $2 AND j.lease_token = $3 AND j.lease_token <> '' AND j.status = `+sqlRunning,
		jobID, runnerID, leaseToken).Scan(&projectID, &runID, &jobName)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", "", "", biz.ErrLeaseLost
	}
	if err != nil {
		return "", "", "", fmt.Errorf("resolve artifact scope: %w", err)
	}
	return projectID, runID, jobName, nil
}

// Lookup implements biz.ArtifactRepo.
func (r *artifactRepo) Lookup(ctx context.Context, runID, name string) (*biz.Artifact, error) {
	a := biz.Artifact{RunID: runID, Name: name}
	err := r.data.Pool.QueryRow(ctx,
		"SELECT project_id::text, job_id::text, job_name, bytes, sha256, entries, create_time, expire_time FROM cicd_artifact WHERE run_id = $1 AND name = $2",
		runID, name).Scan(&a.ProjectID, &a.JobID, &a.JobName, &a.Bytes, &a.Sha256, &a.Entries, &a.CreateTime, &a.ExpireTime)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, biz.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("lookup artifact: %w", err)
	}
	return &a, nil
}

// Others implements biz.ArtifactRepo.
func (r *artifactRepo) Others(ctx context.Context, runID, name string) (int, error) {
	var n int
	if err := r.data.Pool.QueryRow(ctx, "SELECT count(*) FROM cicd_artifact WHERE run_id = $1 AND name <> $2", runID, name).Scan(&n); err != nil {
		return 0, fmt.Errorf("count artifacts: %w", err)
	}
	return n, nil
}

// Reserve implements biz.ArtifactRepo：运行级咨询锁（pg_advisory_xact_lock(hashtext(run_id))）串行化同一运行的登记，
// 数量上限在锁内按「不含本名的其它制品」计，同名覆盖不占新额度。
func (r *artifactRepo) Reserve(ctx context.Context, a *biz.Artifact, retention time.Duration) error {
	return pgx.BeginFunc(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtext($1::text))", a.RunID); err != nil {
			return fmt.Errorf("lock artifact run: %w", err)
		}
		var others int
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM cicd_artifact WHERE run_id = $1 AND name <> $2", a.RunID, a.Name).Scan(&others); err != nil {
			return fmt.Errorf("count artifacts: %w", err)
		}
		if others >= cc.MaxArtifactsPerRun {
			return fmt.Errorf("%w: a run may have at most %d artifacts", biz.ErrArtifactQuota, cc.MaxArtifactsPerRun)
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO cicd_artifact (run_id, project_id, name, job_id, job_name, bytes, sha256, entries, expire_time)
			 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, now() + make_interval(secs => $9::float8))
			 ON CONFLICT (run_id, name) DO UPDATE SET job_id = EXCLUDED.job_id, job_name = EXCLUDED.job_name, bytes = EXCLUDED.bytes,
			   sha256 = EXCLUDED.sha256, entries = EXCLUDED.entries, create_time = now(), expire_time = EXCLUDED.expire_time`,
			a.RunID, a.ProjectID, a.Name, a.JobID, a.JobName, a.Bytes, a.Sha256, a.Entries, retention.Seconds()); err != nil {
			return fmt.Errorf("upsert artifact: %w", err)
		}
		return nil
	})
}

// Expired implements biz.ArtifactRepo.
func (r *artifactRepo) Expired(ctx context.Context, limit int) ([]biz.Artifact, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT run_id::text, project_id::text, name, job_id::text, job_name, bytes, sha256, entries, create_time, expire_time
		 FROM cicd_artifact WHERE expire_time <= now() ORDER BY expire_time LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("list expired artifacts: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (biz.Artifact, error) {
		var a biz.Artifact
		err := row.Scan(&a.RunID, &a.ProjectID, &a.Name, &a.JobID, &a.JobName, &a.Bytes, &a.Sha256, &a.Entries, &a.CreateTime, &a.ExpireTime)
		return a, err
	})
	if err != nil {
		return nil, fmt.Errorf("list expired artifacts: %w", err)
	}
	return out, nil
}

// Postpone implements biz.ArtifactRepo.
func (r *artifactRepo) Postpone(ctx context.Context, runID, name string, d time.Duration) error {
	if _, err := r.data.Pool.Exec(ctx, "UPDATE cicd_artifact SET expire_time = now() + make_interval(secs => $3::float8) WHERE run_id = $1 AND name = $2", runID, name, d.Seconds()); err != nil {
		return fmt.Errorf("postpone artifact: %w", err)
	}
	return nil
}

// Delete implements biz.ArtifactRepo.
func (r *artifactRepo) Delete(ctx context.Context, runID, name string) error {
	if _, err := r.data.Pool.Exec(ctx, "DELETE FROM cicd_artifact WHERE run_id = $1 AND name = $2", runID, name); err != nil {
		return fmt.Errorf("delete artifact: %w", err)
	}
	return nil
}
