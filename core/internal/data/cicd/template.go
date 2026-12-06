package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/idgen"

	"github.com/jackc/pgx/v5"
)

var _ biz.TemplateRepo = (*templateRepo)(nil)

// templateRepo 模板版本（cicd_template）。
type templateRepo struct {
	data *basedata.Data
}

// NewTemplateRepo new a templateRepo.
func NewTemplateRepo(data *basedata.Data) *templateRepo { return &templateRepo{data: data} }

const templateColumns = `t.id::text, t.key, t.version, t.name, t.description, t.languages, t.params, t.yaml, t.status, t.canary_projects::text[],
	COALESCE(t.self_test_run_id::text, ''), t.self_test_status, t.note, COALESCE(t.create_user::text, ''), COALESCE(t.update_user::text, ''), t.create_time, t.update_time`

func scanTemplate(scan func(dest ...any) error) (*biz.TemplateVersion, error) {
	var v biz.TemplateVersion
	var params []byte
	if err := scan(&v.ID, &v.Key, &v.Version, &v.Name, &v.Description, &v.Languages, &params, &v.YAML, &v.Status, &v.CanaryProjects,
		&v.SelfTestRunID, &v.SelfTestStatus, &v.Note, &v.CreateUser, &v.UpdateUser, &v.CreateTime, &v.UpdateTime); err != nil {
		return nil, err
	}
	if len(params) > 0 {
		if err := json.Unmarshal(params, &v.Params); err != nil {
			return nil, fmt.Errorf("decode cicd template params: %w", err)
		}
	}
	return &v, nil
}

func (r *templateRepo) list(ctx context.Context, query string, args ...any) ([]*biz.TemplateVersion, error) {
	rows, err := r.data.Pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list cicd templates: %w", err)
	}
	defer rows.Close()
	var items []*biz.TemplateVersion
	for rows.Next() {
		v, err := scanTemplate(rows.Scan)
		if err != nil {
			return nil, err
		}
		items = append(items, v)
	}
	return items, rows.Err()
}

// List implements biz.TemplateRepo.
func (r *templateRepo) List(ctx context.Context, key string) ([]*biz.TemplateVersion, error) {
	where, args := dbx.Where().And("t.key = ?", key).Build()
	if key == "" {
		where, args = "TRUE", nil
	}
	return r.list(ctx, "SELECT "+templateColumns+" FROM cicd_template t WHERE "+where+" ORDER BY t.key, t.version DESC", args...)
}

// Get implements biz.TemplateRepo.
func (r *templateRepo) Get(ctx context.Context, id string) (*biz.TemplateVersion, error) {
	v, err := scanTemplate(r.data.Pool.QueryRow(ctx, "SELECT "+templateColumns+" FROM cicd_template t WHERE t.id = $1", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrTemplateNotFound, "get cicd template")
	}
	return v, nil
}

// ByRef implements biz.TemplateRepo.
func (r *templateRepo) ByRef(ctx context.Context, key string, version int32) (*biz.TemplateVersion, error) {
	v, err := scanTemplate(r.data.Pool.QueryRow(ctx, "SELECT "+templateColumns+" FROM cicd_template t WHERE t.key = $1 AND t.version = $2", key, version).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrTemplateNotFound, "get cicd template by ref")
	}
	return v, nil
}

// Create implements biz.TemplateRepo：版本号 = 同 key 最大版本 + 1（并发冲突时重试一次）。
func (r *templateRepo) Create(ctx context.Context, v *biz.TemplateVersion, actor string) error {
	if v.ID == "" {
		id, err := idgen.NewID()
		if err != nil {
			return err
		}
		v.ID = id
	}
	params, err := jsonArray(v.Params)
	if err != nil {
		return err
	}
	for attempt := 0; attempt < 2; attempt++ {
		err = r.data.Pool.QueryRow(ctx,
			`INSERT INTO cicd_template (id, key, version, name, description, languages, params, yaml, status, note, create_user, update_user)
			 VALUES ($1, $2::varchar, (SELECT COALESCE(max(version), 0) + 1 FROM cicd_template WHERE key = $2::varchar), $3, $4, $5, $6, $7, $8, $9, $10, $10)
			 RETURNING version`,
			v.ID, v.Key, v.Name, v.Description, strs(v.Languages), params, v.YAML, v.Status, v.Note, dbx.NilIfEmpty(actor)).Scan(&v.Version)
		if err == nil {
			return nil
		}
		if !dbx.IsUniqueViolation(err, "uk_cicd_template") {
			return fmt.Errorf("insert cicd template: %w", err)
		}
	}
	return fmt.Errorf("insert cicd template: %w", err)
}

// Update implements biz.TemplateRepo.
func (r *templateRepo) Update(ctx context.Context, v *biz.TemplateVersion, actor string) error {
	params, err := jsonArray(v.Params)
	if err != nil {
		return err
	}
	tag, err := r.data.Pool.Exec(ctx,
		`UPDATE cicd_template SET name = $2, description = $3, languages = $4, params = $5, yaml = $6, note = $7, update_user = $8, update_time = now()
		 WHERE id = $1 AND status = 'draft'`,
		v.ID, v.Name, v.Description, strs(v.Languages), params, v.YAML, v.Note, dbx.NilIfEmpty(actor))
	if err != nil {
		return fmt.Errorf("update cicd template: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrTemplateState
	}
	return nil
}

// LockKeyTx implements biz.TemplateRepo：同 key 的状态变更在事务内串行（advisory 锁，事务结束自动释放）。
func (r *templateRepo) LockKeyTx(ctx context.Context, tx biz.Tx, key string) error {
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtext('cicd_template:' || $1::text))", key); err != nil {
		return fmt.Errorf("lock cicd template key: %w", err)
	}
	return nil
}

// SetStatusTx implements biz.TemplateRepo：CAS——现状态须等于 expect，否则 ErrTemplateState（并发发布 / 撤回只有一个成功）。
func (r *templateRepo) SetStatusTx(ctx context.Context, tx biz.Tx, id, expect, status string, canary []string, note, actor string) error {
	n, err := tx.Exec(ctx,
		`UPDATE cicd_template SET status = $3, canary_projects = $4::uuid[], note = $5, update_user = $6, update_time = now() WHERE id = $1 AND status = $2::text`,
		id, expect, status, strs(canary), note, dbx.NilIfEmpty(actor))
	if err != nil {
		return fmt.Errorf("set cicd template status: %w", err)
	}
	if n == 0 {
		return biz.ErrTemplateState
	}
	return nil
}

// SupersedeReleasedTx implements biz.TemplateRepo.
func (r *templateRepo) SupersedeReleasedTx(ctx context.Context, tx biz.Tx, key, exceptID, note, actor string) (int, error) {
	n, err := tx.Exec(ctx,
		`UPDATE cicd_template SET status = 'withdrawn', note = $3, update_user = $4, update_time = now() WHERE key = $1 AND status = 'released' AND id <> $2`,
		key, exceptID, note, dbx.NilIfEmpty(actor))
	if err != nil {
		return 0, fmt.Errorf("supersede cicd template: %w", err)
	}
	return int(n), nil
}

// SetSelfTest implements biz.TemplateRepo.
func (r *templateRepo) SetSelfTest(ctx context.Context, id, runID string, status int32) error {
	if _, err := r.data.Pool.Exec(ctx, "UPDATE cicd_template SET self_test_run_id = $2, self_test_status = $3 WHERE id = $1", id, dbx.NilIfEmpty(runID), status); err != nil {
		return fmt.Errorf("set cicd template self-test: %w", err)
	}
	return nil
}

// Visible implements biz.TemplateRepo.
func (r *templateRepo) Visible(ctx context.Context, projectIDs []string, all bool) ([]*biz.TemplateVersion, error) {
	if all {
		return r.list(ctx, "SELECT "+templateColumns+" FROM cicd_template t WHERE t.status IN ('released', 'canary') ORDER BY t.key, t.version DESC")
	}
	return r.list(ctx,
		"SELECT "+templateColumns+" FROM cicd_template t WHERE t.status = 'released' OR (t.status = 'canary' AND t.canary_projects && $1::uuid[]) ORDER BY t.key, t.version DESC",
		strs(projectIDs))
}

// LatestReleased implements biz.TemplateRepo.
func (r *templateRepo) LatestReleased(ctx context.Context) (map[string]*biz.TemplateVersion, error) {
	items, err := r.list(ctx, "SELECT DISTINCT ON (t.key) "+templateColumns+" FROM cicd_template t WHERE t.status = 'released' ORDER BY t.key, t.version DESC")
	if err != nil {
		return nil, err
	}
	out := make(map[string]*biz.TemplateVersion, len(items))
	for _, v := range items {
		out[v.Key] = v
	}
	return out, nil
}

// Usage implements biz.TemplateRepo.
func (r *templateRepo) Usage(ctx context.Context, refs []string) (map[string]int64, error) {
	out := map[string]int64{}
	if len(refs) == 0 {
		return out, nil
	}
	rows, err := r.data.Pool.Query(ctx, "SELECT template_ref, count(*) FROM cicd_pipeline WHERE template_ref = ANY($1) AND delete_time IS NULL GROUP BY template_ref", refs)
	if err != nil {
		return nil, fmt.Errorf("count cicd template usage: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var ref string
		var n int64
		if err := rows.Scan(&ref, &n); err != nil {
			return nil, err
		}
		out[ref] = n
	}
	return out, rows.Err()
}

var (
	_ = errors.Is
	_ pgx.Rows
)
