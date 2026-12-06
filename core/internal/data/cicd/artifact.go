package data

import (
	"context"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"

	"github.com/jackc/pgx/v5"
)

var _ biz.ArtifactRepo = (*artifactRepo)(nil)

// artifactRepo 运行制品元数据（cicd_artifact，引擎写、core 只读；运行删除时级联）。
type artifactRepo struct {
	data *basedata.Data
}

// NewArtifactRepo new an artifactRepo.
func NewArtifactRepo(data *basedata.Data) *artifactRepo { return &artifactRepo{data: data} }

// ListByRun implements biz.ArtifactRepo.
func (r *artifactRepo) ListByRun(ctx context.Context, runID string) ([]*biz.Artifact, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT run_id::text, name, job_id::text, job_name, bytes, entries, sha256, create_time, expire_time
		 FROM cicd_artifact WHERE run_id = $1 ORDER BY name`, runID)
	if err != nil {
		return nil, fmt.Errorf("list cicd artifacts: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*biz.Artifact, error) {
		var a biz.Artifact
		err := row.Scan(&a.RunID, &a.Name, &a.JobID, &a.JobName, &a.Bytes, &a.Entries, &a.Sha256, &a.CreateTime, &a.ExpireTime)
		return &a, err
	})
	if err != nil {
		return nil, fmt.Errorf("list cicd artifacts: %w", err)
	}
	return out, nil
}
