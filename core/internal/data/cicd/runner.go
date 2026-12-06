package data

import (
	"context"
	"fmt"
	"strconv"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
)

var _ biz.RunnerRepo = (*runnerRepo)(nil)

type runnerRepo struct {
	data *basedata.Data
}

// NewRunnerRepo new a runnerRepo.
func NewRunnerRepo(data *basedata.Data) *runnerRepo { return &runnerRepo{data: data} }

// runnerColumns 执行节点查询列序；在线判定窗口是常量，直接拼进语句（分页的 count 语句不带查询列，不能靠预绑定参数）。
// 令牌摘要不读出。
var runnerColumns = `r.id::text, r.name, r.zone, r.labels, r.executor, COALESCE(r.project_id::text, ''), r.enabled, r.maintenance, r.description,
	COALESCE(r.last_seen > now() - make_interval(secs => ` + strconv.Itoa(int(biz.RunnerOnlineWindow.Seconds())) + `), false), r.last_seen, r.agent_version, r.hostname, r.capacity, r.running,
	r.version, r.create_time, r.update_time`

func scanRunner(scan func(dest ...any) error) (*biz.Runner, error) {
	var r biz.Runner
	if err := scan(&r.ID, &r.Name, &r.Zone, &r.Labels, &r.Executor, &r.ProjectID, &r.Enabled, &r.Maintenance, &r.Description,
		&r.Online, &r.LastSeen, &r.AgentVersion, &r.Hostname, &r.Capacity, &r.Running, &r.Version, &r.CreateTime, &r.UpdateTime); err != nil {
		return nil, err
	}
	return &r, nil
}

// List implements biz.RunnerRepo.
func (r *runnerRepo) List(ctx context.Context, filter biz.RunnerFilter, page, pageSize int64) ([]*biz.Runner, int64, error) {
	cond := dbx.Where().Alive("r").Keyword([]string{"r.name", "r.zone", "r.hostname"}, filter.Keyword)
	if filter.ProjectID != "" {
		cond.And("(r.project_id = ? OR r.project_id IS NULL)", filter.ProjectID)
	}
	items := make([]*biz.Runner, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "cicd runners", Select: runnerColumns, From: "cicd_runner r", Where: cond, Sort: dbx.Sort{"": "r.create_time DESC, r.id DESC"},
		Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			item, err := scanRunner(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, item)
			return nil
		},
	})
	return items, total, err
}

// Get implements biz.RunnerRepo.
func (r *runnerRepo) Get(ctx context.Context, id string) (*biz.Runner, error) {
	item, err := scanRunner(r.data.Pool.QueryRow(ctx,
		"SELECT "+runnerColumns+" FROM cicd_runner r WHERE r.id = $1 AND r.delete_time IS NULL", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrRunnerNotFound, "get cicd runner")
	}
	return item, nil
}

// Zones implements biz.RunnerRepo.
func (r *runnerRepo) Zones(ctx context.Context) ([]string, error) {
	rows, err := r.data.Pool.Query(ctx, "SELECT DISTINCT zone FROM cicd_runner WHERE delete_time IS NULL AND zone <> '' ORDER BY zone LIMIT $1", maxOptions)
	if err != nil {
		return nil, fmt.Errorf("list cicd runner zones: %w", err)
	}
	defer rows.Close()
	var zones []string
	for rows.Next() {
		var z string
		if err := rows.Scan(&z); err != nil {
			return nil, fmt.Errorf("scan cicd runner zone: %w", err)
		}
		zones = append(zones, z)
	}
	return zones, rows.Err()
}

// Create implements biz.RunnerRepo.
func (r *runnerRepo) Create(ctx context.Context, item *biz.Runner, tokenHash []byte, actor string) error {
	_, err := r.data.Pool.Exec(ctx,
		`INSERT INTO cicd_runner (id, name, zone, labels, project_id, enabled, maintenance, token_hash, description, create_user, update_user)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $10)`,
		item.ID, item.Name, item.Zone, strs(item.Labels), dbx.NilIfEmpty(item.ProjectID), item.Enabled, item.Maintenance, tokenHash, item.Description, dbx.NilIfEmpty(actor))
	if err != nil {
		if dbx.IsUniqueViolation(err, "uk_cicd_runner_name") {
			return biz.ErrRunnerExists
		}
		return fmt.Errorf("insert cicd runner: %w", err)
	}
	return nil
}

// Update implements biz.RunnerRepo（心跳列归引擎，不在此写）。
func (r *runnerRepo) Update(ctx context.Context, item *biz.Runner, expectVersion int32, actor string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if err := lockVersion(ctx, tx, "cicd_runner", item.ID, expectVersion, biz.ErrRunnerNotFound); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`UPDATE cicd_runner SET name = $2, zone = $3, labels = $4, project_id = $5, enabled = $6, maintenance = $7, description = $8,
			   version = version + 1, update_time = now(), update_user = $9 WHERE id = $1`,
			item.ID, item.Name, item.Zone, strs(item.Labels), dbx.NilIfEmpty(item.ProjectID), item.Enabled, item.Maintenance, item.Description, dbx.NilIfEmpty(actor)); err != nil {
			if dbx.IsUniqueViolation(err, "uk_cicd_runner_name") {
				return biz.ErrRunnerExists
			}
			return fmt.Errorf("update cicd runner: %w", err)
		}
		return nil
	})
}

// SetToken implements biz.RunnerRepo.
func (r *runnerRepo) SetToken(ctx context.Context, id string, tokenHash []byte, actor string) error {
	tag, err := r.data.Pool.Exec(ctx,
		"UPDATE cicd_runner SET token_hash = $2, version = version + 1, update_time = now(), update_user = $3 WHERE id = $1 AND delete_time IS NULL", id, tokenHash, dbx.NilIfEmpty(actor))
	if err != nil {
		return fmt.Errorf("reset cicd runner token: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrRunnerNotFound
	}
	return nil
}

// Delete implements biz.RunnerRepo（软删并以空字节覆盖令牌摘要）。
func (r *runnerRepo) Delete(ctx context.Context, id, actor string) error {
	tag, err := r.data.Pool.Exec(ctx,
		"UPDATE cicd_runner SET delete_time = now(), delete_user = $2, token_hash = ''::bytea, version = version + 1 WHERE id = $1 AND delete_time IS NULL", id, dbx.NilIfEmpty(actor))
	if err != nil {
		return fmt.Errorf("delete cicd runner: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrRunnerNotFound
	}
	return nil
}

// Names implements biz.RunnerRepo.
func (r *runnerRepo) Names(ctx context.Context, ids []string) (map[string]string, error) {
	if len(ids) == 0 {
		return map[string]string{}, nil
	}
	rows, err := r.data.Pool.Query(ctx, "SELECT id::text, name FROM cicd_runner WHERE id = ANY($1::uuid[])", ids)
	if err != nil {
		return nil, fmt.Errorf("list cicd runner names: %w", err)
	}
	return collectNames(rows, "cicd runner name")
}

// Summary implements biz.RunnerRepo.
func (r *runnerRepo) Summary(ctx context.Context) (total, online, capacity int32, err error) {
	err = r.data.Pool.QueryRow(ctx,
		`SELECT count(*), count(*) FILTER (WHERE last_seen > now() - make_interval(secs => $1) AND enabled),
		        COALESCE(sum(capacity) FILTER (WHERE last_seen > now() - make_interval(secs => $1) AND enabled), 0)
		 FROM cicd_runner WHERE delete_time IS NULL`, biz.RunnerOnlineWindow.Seconds()).Scan(&total, &online, &capacity)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("summarize cicd runners: %w", err)
	}
	return total, online, capacity, nil
}
