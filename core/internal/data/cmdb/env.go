package data

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
)

var (
	_ biz.EnvRepo       = (*envRepo)(nil)
	_ biz.TagVocabulary = (*ciRepo)(nil)
)

// ---- 环境字典 ----

// envSelectColumns 环境查询列序（含使用计数子查询：未删除的资源 / 采集源 / 容器集群）。
const envSelectColumns = `e.code, e.name, e.sort, e.enabled,
	(SELECT count(*) FROM cmdb_ci c WHERE c.env = e.code AND c.delete_time IS NULL),
	(SELECT count(*) FROM cmdb_sync_source s WHERE s.env = e.code AND s.delete_time IS NULL),
	(SELECT count(*) FROM k8s_cluster k WHERE k.env = e.code AND k.delete_time IS NULL),
	e.create_time, e.update_time`

func scanEnv(scan func(dest ...any) error) (*biz.Env, error) {
	var e biz.Env
	if err := scan(&e.Code, &e.Name, &e.Sort, &e.Enabled, &e.CICount, &e.SourceCount, &e.ClusterCount, &e.CreateTime, &e.UpdateTime); err != nil {
		return nil, err
	}
	return &e, nil
}

type envRepo struct {
	data *basedata.Data
}

// NewEnvRepo new an envRepo.
func NewEnvRepo(data *basedata.Data) *envRepo { return &envRepo{data: data} }

// List implements biz.EnvRepo.
func (r *envRepo) List(ctx context.Context) ([]*biz.Env, error) {
	rows, err := r.data.Pool.Query(ctx, "SELECT "+envSelectColumns+" FROM cmdb_env e ORDER BY e.sort, e.code")
	if err != nil {
		return nil, fmt.Errorf("list cmdb envs: %w", err)
	}
	defer rows.Close()
	items := make([]*biz.Env, 0, 8)
	for rows.Next() {
		e, err := scanEnv(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan cmdb env: %w", err)
		}
		items = append(items, e)
	}
	return items, rows.Err()
}

// Get implements biz.EnvRepo.
func (r *envRepo) Get(ctx context.Context, code string) (*biz.Env, error) {
	row := r.data.Pool.QueryRow(ctx, "SELECT "+envSelectColumns+" FROM cmdb_env e WHERE e.code = $1", code)
	e, err := scanEnv(row.Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrEnvNotFound, "get cmdb env")
	}
	return e, nil
}

// Create implements biz.EnvRepo.
func (r *envRepo) Create(ctx context.Context, e *biz.Env) error {
	_, err := r.data.Pool.Exec(ctx,
		`INSERT INTO cmdb_env (code, name, sort, enabled, create_time, update_time) VALUES ($1, $2, $3, $4, $5, $6)`,
		e.Code, e.Name, e.Sort, e.Enabled, e.CreateTime, e.UpdateTime)
	if err != nil {
		if dbx.IsUniqueViolation(err, "cmdb_env_pkey") {
			return biz.ErrEnvCodeExists
		}
		return fmt.Errorf("insert cmdb env: %w", err)
	}
	return nil
}

// Update implements biz.EnvRepo.
func (r *envRepo) Update(ctx context.Context, code string, upd biz.EnvUpdate) error {
	sets := make([]string, 0, 3)
	args := make([]any, 0, 4)
	if upd.Name != nil {
		args = append(args, *upd.Name)
		sets = append(sets, "name = $"+strconv.Itoa(len(args)))
	}
	if upd.Sort != nil {
		args = append(args, *upd.Sort)
		sets = append(sets, "sort = $"+strconv.Itoa(len(args)))
	}
	if upd.Enabled != nil {
		args = append(args, *upd.Enabled)
		sets = append(sets, "enabled = $"+strconv.Itoa(len(args)))
	}
	if len(sets) == 0 {
		return nil
	}
	args = append(args, code)
	tag, err := r.data.Pool.Exec(ctx, "UPDATE cmdb_env SET "+strings.Join(sets, ", ")+
		", update_time = now() WHERE code = $"+strconv.Itoa(len(args)), args...)
	if err != nil {
		return fmt.Errorf("update cmdb env: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrEnvNotFound
	}
	return nil
}

// Delete implements biz.EnvRepo（仍被使用的校验在 biz，这里以条件删除兜底并发写入）。
func (r *envRepo) Delete(ctx context.Context, code string) error {
	tag, err := r.data.Pool.Exec(ctx,
		`DELETE FROM cmdb_env e WHERE e.code = $1
		   AND NOT EXISTS (SELECT 1 FROM cmdb_ci c WHERE c.env = e.code AND c.delete_time IS NULL)
		   AND NOT EXISTS (SELECT 1 FROM cmdb_sync_source s WHERE s.env = e.code AND s.delete_time IS NULL)
		   AND NOT EXISTS (SELECT 1 FROM k8s_cluster k WHERE k.env = e.code AND k.delete_time IS NULL)`, code)
	if err != nil {
		return fmt.Errorf("delete cmdb env: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrEnvInUse
	}
	return nil
}

// ---- 标签词表 ----

// TagSuggestions implements biz.TagVocabulary：展开未删除资源的 tags 数组按出现次数聚合。
func (r *ciRepo) TagSuggestions(ctx context.Context, modelCode, keyword string, limit int) ([]string, error) {
	cond := dbx.Where().And("c.delete_time IS NULL")
	if modelCode != "" {
		cond.And("c.model_code = ?", modelCode)
	}
	if keyword != "" {
		cond.And("t.tag LIKE ?", dbx.LikePrefix(keyword))
	}
	where, args := cond.Build()
	args = append(args, limit)
	rows, err := r.data.Pool.Query(ctx,
		`SELECT t.tag FROM cmdb_ci c, unnest(c.tags) AS t(tag) WHERE `+where+
			` GROUP BY t.tag ORDER BY count(*) DESC, t.tag LIMIT $`+strconv.Itoa(len(args)), args...)
	if err != nil {
		return nil, fmt.Errorf("list cmdb tag suggestions: %w", err)
	}
	defer rows.Close()
	tags := make([]string, 0, limit)
	for rows.Next() {
		var tag string
		if err := rows.Scan(&tag); err != nil {
			return nil, fmt.Errorf("scan cmdb tag suggestion: %w", err)
		}
		tags = append(tags, tag)
	}
	return tags, rows.Err()
}
