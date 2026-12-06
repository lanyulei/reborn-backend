package data

import (
	"context"
	"errors"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
)

var _ biz.ForkRepo = (*forkRepo)(nil)

// forkRepo 派生仓库合并请求的放行记录。
type forkRepo struct {
	data *basedata.Data
}

// NewForkRepo new a forkRepo.
func NewForkRepo(data *basedata.Data) *forkRepo { return &forkRepo{data: data} }

const forkColumns = `f.id::text, f.project_id::text, f.app_id::text, f.delivery_id::text, f.mr_iid, f.mr_title, f.source_branch, f.target_branch, f.author, f.sha, f.url,
	f.status, COALESCE(f.decided_by::text, ''), f.decided_time, f.run_ids, f.create_time`

func scanFork(scan func(dest ...any) error) (*biz.ForkRequest, error) {
	var r biz.ForkRequest
	if err := scan(&r.ID, &r.ProjectID, &r.AppID, &r.DeliveryID, &r.MRIID, &r.MRTitle, &r.SourceBranch, &r.TargetBranch, &r.Author, &r.SHA, &r.URL,
		&r.Status, &r.DecidedBy, &r.DecidedTime, &r.RunIDs, &r.CreateTime); err != nil {
		return nil, err
	}
	if r.RunIDs == nil {
		r.RunIDs = []string{}
	}
	return &r, nil
}

// CreateTx implements biz.ForkRepo：冲突时不改已有行，只取回其 ID。
func (r *forkRepo) CreateTx(ctx context.Context, tx biz.Tx, req *biz.ForkRequest) (bool, error) {
	ptx, err := pgxTx(tx)
	if err != nil {
		return false, err
	}
	var id string
	var inserted bool
	var status int32
	// 已存在时回填已有记录的 ID 与状态（已拒绝 / 已放行的同一提交不会再登记一条）。
	err = ptx.QueryRow(ctx,
		`INSERT INTO cicd_fork_request (id, project_id, app_id, delivery_id, mr_iid, mr_title, source_branch, target_branch, author, sha, url, status)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
		 ON CONFLICT ON CONSTRAINT uk_cicd_fork_request DO UPDATE SET id = cicd_fork_request.id
		 RETURNING id::text, (xmax = 0), status`,
		req.ID, req.ProjectID, req.AppID, req.DeliveryID, req.MRIID, req.MRTitle, req.SourceBranch, req.TargetBranch, req.Author, req.SHA, req.URL, req.Status).Scan(&id, &inserted, &status)
	if err != nil {
		return false, fmt.Errorf("insert cicd fork request: %w", err)
	}
	req.ID, req.Status = id, status
	return inserted, nil
}

// List implements biz.ForkRepo.
func (r *forkRepo) List(ctx context.Context, filter biz.ForkFilter, page, pageSize int64) ([]*biz.ForkRequest, int64, error) {
	cond := dbx.Where().UUIDs("f.project_id", filter.ProjectIDs)
	if filter.ProjectID != "" {
		cond.And("f.project_id = ?", filter.ProjectID)
	}
	if filter.AppID != "" {
		cond.And("f.app_id = ?", filter.AppID)
	}
	if filter.Status != nil {
		cond.And("f.status = ?", *filter.Status)
	}
	items := make([]*biz.ForkRequest, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "cicd fork requests", Select: forkColumns, From: "cicd_fork_request f", Where: cond, Sort: dbx.Sort{"": "f.create_time DESC, f.id DESC"},
		Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			it, err := scanFork(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, it)
			return nil
		},
	})
	return items, total, err
}

// Get implements biz.ForkRepo.
func (r *forkRepo) Get(ctx context.Context, id string) (*biz.ForkRequest, error) {
	it, err := scanFork(r.data.Pool.QueryRow(ctx, "SELECT "+forkColumns+" FROM cicd_fork_request f WHERE f.id = $1", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrForkNotFound, "get cicd fork request")
	}
	return it, nil
}

// Decide implements biz.ForkRepo.
func (r *forkRepo) Decide(ctx context.Context, id string, status int32, actor string, runIDs []string) error {
	tag, err := r.data.Pool.Exec(ctx,
		"UPDATE cicd_fork_request SET status = $2, decided_by = $3, decided_time = now(), run_ids = $4 WHERE id = $1 AND status = 1",
		id, status, dbx.NilIfEmpty(actor), strs(runIDs))
	if err != nil {
		return fmt.Errorf("decide cicd fork request: %w", err)
	}
	if tag.RowsAffected() == 0 {
		var exists bool
		if err := r.data.Pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM cicd_fork_request WHERE id = $1)", id).Scan(&exists); err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("check cicd fork request: %w", err)
		}
		if !exists {
			return biz.ErrForkNotFound
		}
		return biz.ErrForkDecided
	}
	return nil
}

// Pending implements biz.ForkRepo.
func (r *forkRepo) Pending(ctx context.Context, projectIDs []string, limit int) ([]*biz.ForkRequest, error) {
	where, args := dbx.Where().UUIDs("f.project_id", projectIDs).Raw("f.status = 1").Build()
	args = append(args, limit)
	rows, err := r.data.Pool.Query(ctx, "SELECT "+forkColumns+" FROM cicd_fork_request f WHERE "+where+" ORDER BY f.create_time DESC LIMIT $"+fmt.Sprint(len(args)), args...)
	if err != nil {
		return nil, fmt.Errorf("list pending cicd fork requests: %w", err)
	}
	defer rows.Close()
	var items []*biz.ForkRequest
	for rows.Next() {
		it, err := scanFork(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan cicd fork request: %w", err)
		}
		items = append(items, it)
	}
	return items, rows.Err()
}
