package data

import (
	"context"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

var _ biz.RunnerRepo = (*runnerRepo)(nil)

// runnerColumns 执行节点查询列序；$1 恒为在线判定窗口的秒数。令牌摘要不读出。
// dup: 与 data/job 的执行节点仓储形状相近——两个域各有自己的节点表与列（§4.5「复用的边界」），不共用仓储。
const runnerColumns = `id::text, name, description, enabled,
	COALESCE(last_seen > now() - make_interval(secs => $1), false), last_seen, agent_version, hostname, capacity, running,
	draining, contract, version, create_time, update_time`

func scanRunner(scan func(dest ...any) error) (*biz.Runner, error) {
	var r biz.Runner
	if err := scan(&r.ID, &r.Name, &r.Description, &r.Enabled, &r.Online, &r.LastSeen, &r.AgentVersion, &r.Hostname,
		&r.Capacity, &r.Running, &r.Draining, &r.Contract, &r.Version, &r.CreateTime, &r.UpdateTime); err != nil {
		return nil, err
	}
	return &r, nil
}

type runnerRepo struct {
	data *basedata.Data
}

// NewRunnerRepo new a runnerRepo.
func NewRunnerRepo(data *basedata.Data) *runnerRepo { return &runnerRepo{data: data} }

// List implements biz.RunnerRepo.
func (r *runnerRepo) List(ctx context.Context, keyword string, page, pageSize int64) ([]*biz.Runner, int64, error) {
	db := queryer(ctx, r.data)
	where, args := dbx.Where().Alive().Keyword([]string{"name", "description", "hostname"}, keyword).Build()
	var total int64
	if err := db.QueryRow(ctx, "SELECT count(*) FROM provision_runner WHERE "+where, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count provision runners: %w", err)
	}
	items := make([]*biz.Runner, 0, pageSize)
	if total == 0 {
		return items, 0, nil
	}
	// 列清单里的 $1 是在线窗口：条件的占位符从 $2 起重新编号。
	cond := dbx.WhereArgs(biz.RunnerOnlineWindow.Seconds()).Alive().Keyword([]string{"name", "description", "hostname"}, keyword)
	limit, offset := cond.Add(pageSize), cond.Add((page-1)*pageSize)
	where, _ = cond.Build()
	rows, err := db.Query(ctx, "SELECT "+runnerColumns+" FROM provision_runner WHERE "+where+
		" ORDER BY create_time DESC, id DESC LIMIT "+limit+" OFFSET "+offset, cond.Args()...)
	if err != nil {
		return nil, 0, fmt.Errorf("list provision runners: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		item, err := scanRunner(rows.Scan)
		if err != nil {
			return nil, 0, fmt.Errorf("scan provision runner: %w", err)
		}
		items = append(items, item)
	}
	return items, total, rows.Err()
}

// Get implements biz.RunnerRepo.
func (r *runnerRepo) Get(ctx context.Context, id string) (*biz.Runner, error) {
	item, err := scanRunner(queryer(ctx, r.data).QueryRow(ctx,
		"SELECT "+runnerColumns+" FROM provision_runner WHERE id = $2 AND delete_time IS NULL",
		biz.RunnerOnlineWindow.Seconds(), id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrNotFound, "get provision runner")
	}
	return item, nil
}

func runnerWriteErr(err error, what string) error {
	if dbx.IsUniqueViolation(err, "uk_provision_runner_name") {
		return biz.ErrNameExists
	}
	return fmt.Errorf("%s provision runner: %w", what, err)
}

// Create implements biz.RunnerRepo.
func (r *runnerRepo) Create(ctx context.Context, tx txrun.Tx, item *biz.Runner, tokenHash []byte, actor string) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO provision_runner (id, name, description, token_hash, enabled, create_user, update_user)
		 VALUES ($1, $2, $3, $4, $5, $6, $6)`,
		item.ID, item.Name, item.Description, tokenHash, item.Enabled, dbx.NilIfEmpty(actor))
	if err != nil {
		return runnerWriteErr(err, "insert")
	}
	return nil
}

// Update implements biz.RunnerRepo。心跳列归执行引擎，不在此写。
func (r *runnerRepo) Update(ctx context.Context, tx txrun.Tx, item *biz.Runner, expectVersion int32, actor string) error {
	if err := lockVersion(ctx, tx, "provision_runner", item.ID, expectVersion); err != nil {
		return err
	}
	_, err := tx.Exec(ctx,
		`UPDATE provision_runner SET name = $2, description = $3, enabled = $4,
		   version = version + 1, update_time = now(), update_user = $5
		 WHERE id = $1`,
		item.ID, item.Name, item.Description, item.Enabled, dbx.NilIfEmpty(actor))
	if err != nil {
		return runnerWriteErr(err, "update")
	}
	return nil
}

// Delete implements biz.RunnerRepo。软删同时以空字节覆盖令牌摘要：任何密钥的 SHA-256 都是 32 字节，空摘要永远对不上。
func (r *runnerRepo) Delete(ctx context.Context, tx txrun.Tx, id, actor string) error {
	n, err := tx.Exec(ctx,
		`UPDATE provision_runner SET delete_time = now(), delete_user = $2, token_hash = ''::bytea, version = version + 1
		 WHERE id = $1 AND delete_time IS NULL`, id, dbx.NilIfEmpty(actor))
	if err != nil {
		return fmt.Errorf("delete provision runner: %w", err)
	}
	if n == 0 {
		return biz.ErrNotFound
	}
	return nil
}

// SetToken implements biz.RunnerRepo.
func (r *runnerRepo) SetToken(ctx context.Context, tx txrun.Tx, id string, tokenHash []byte, actor string) error {
	n, err := tx.Exec(ctx,
		`UPDATE provision_runner SET token_hash = $2, version = version + 1, update_time = now(), update_user = $3
		 WHERE id = $1 AND delete_time IS NULL`, id, tokenHash, dbx.NilIfEmpty(actor))
	if err != nil {
		return fmt.Errorf("reset provision runner token: %w", err)
	}
	if n == 0 {
		return biz.ErrNotFound
	}
	return nil
}

// Summary implements biz.RunnerRepo。在线窗口与列表页同一口径（最近 45 秒内有心跳）。
func (r *runnerRepo) Summary(ctx context.Context) (biz.RunnerSummary, error) {
	var out biz.RunnerSummary
	err := queryer(ctx, r.data).QueryRow(ctx,
		`SELECT count(*), count(*) FILTER (WHERE last_seen > now() - make_interval(secs => $1::float8))
		   FROM provision_runner WHERE delete_time IS NULL AND enabled`, biz.RunnerOnlineWindow.Seconds(),
	).Scan(&out.Registered, &out.Online)
	if err != nil {
		return biz.RunnerSummary{}, fmt.Errorf("summarize provision runners: %w", err)
	}
	return out, nil
}
