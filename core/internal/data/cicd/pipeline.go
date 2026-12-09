package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/lanyulei/reborn/backend/kit/idgen"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
)

var _ biz.PipelineRepo = (*pipelineRepo)(nil)

type pipelineRepo struct {
	data *basedata.Data
}

// NewPipelineRepo new a pipelineRepo.
func NewPipelineRepo(data *basedata.Data) *pipelineRepo { return &pipelineRepo{data: data} }

const pipelineColumns = `l.id::text, l.project_id::text, COALESCE(l.app_id::text, ''), l.name, l.source, l.repo_path, l.yaml, l.spec, l.lint_error, l.variables,
	l.group_name, l.tags, l.owner::text, l.enabled, l.is_main, l.is_release, l.token_hash IS NOT NULL, COALESCE(l.token_owner::text, ''), COALESCE(l.badge_token, ''), l.next_time, l.description,
	l.version, l.create_time, l.update_time, l.template_ref, l.template_params`

func scanPipeline(scan func(dest ...any) error) (*biz.Pipeline, error) {
	var p biz.Pipeline
	var spec, vars, tparams []byte
	if err := scan(&p.ID, &p.ProjectID, &p.AppID, &p.Name, &p.Source, &p.RepoPath, &p.YAML, &spec, &p.LintError, &vars,
		&p.GroupName, &p.Tags, &p.Owner, &p.Enabled, &p.IsMain, &p.IsRelease, &p.HasToken, &p.TokenOwner, &p.BadgeToken, &p.NextTime, &p.Description,
		&p.Version, &p.CreateTime, &p.UpdateTime, &p.TemplateRef, &tparams); err != nil {
		return nil, err
	}
	if p.TemplateRef != "" {
		p.TemplateParams = decodeMap(tparams)
	}
	if len(spec) > 0 && string(spec) != "null" {
		var s cc.Spec
		if err := json.Unmarshal(spec, &s); err != nil {
			return nil, fmt.Errorf("decode cicd pipeline spec: %w", err)
		}
		p.Spec = &s
	}
	p.Variables = decodeMap(vars)
	return &p, nil
}

func pipelineCond(filter biz.PipelineFilter) *dbx.Cond {
	cond := dbx.Where().Alive("l").UUIDs("l.project_id", filter.ProjectIDs).Keyword([]string{"l.name", "l.description"}, filter.Keyword)
	if filter.ProjectID != "" {
		cond.And("l.project_id = ?", filter.ProjectID)
	}
	if filter.AppID != "" {
		cond.And("l.app_id = ?", filter.AppID)
	}
	if filter.GroupName != "" {
		cond.And("l.group_name = ?", filter.GroupName)
	}
	if filter.Tag != "" {
		cond.And("? = ANY(l.tags)", filter.Tag)
	}
	if filter.FavoriteOf != "" {
		cond.And("EXISTS (SELECT 1 FROM cicd_pipeline_favorite f WHERE f.pipeline_id = l.id AND f.user_id = ?)", filter.FavoriteOf)
	}
	if !filter.IncludeRelease {
		cond.Raw("NOT l.is_release")
	}
	return cond
}

// List implements biz.PipelineRepo.
func (r *pipelineRepo) List(ctx context.Context, filter biz.PipelineFilter, page, pageSize int64) ([]*biz.Pipeline, int64, error) {
	items := make([]*biz.Pipeline, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "cicd pipelines", Select: pipelineColumns, From: "cicd_pipeline l", Where: pipelineCond(filter),
		Sort: dbx.Sort{"": "l.create_time DESC, l.id DESC"}, Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			p, err := scanPipeline(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, p)
			return nil
		},
	})
	return items, total, err
}

// Groups implements biz.PipelineRepo.
func (r *pipelineRepo) Groups(ctx context.Context, filter biz.PipelineFilter) ([]string, error) {
	filter.GroupName, filter.Keyword, filter.Tag = "", "", ""
	where, args := pipelineCond(filter).Build()
	rows, err := r.data.Pool.Query(ctx, "SELECT DISTINCT l.group_name FROM cicd_pipeline l WHERE "+where+" AND l.group_name <> '' ORDER BY l.group_name LIMIT 200", args...)
	if err != nil {
		return nil, fmt.Errorf("list cicd pipeline groups: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var g string
		if err := rows.Scan(&g); err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	return out, rows.Err()
}

// Get implements biz.PipelineRepo.
func (r *pipelineRepo) Get(ctx context.Context, id string) (*biz.Pipeline, error) {
	p, err := scanPipeline(r.data.Pool.QueryRow(ctx, "SELECT "+pipelineColumns+" FROM cicd_pipeline l WHERE l.id = $1 AND l.delete_time IS NULL", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrPipelineNotFound, "get cicd pipeline")
	}
	return p, nil
}

// GetTx implements biz.PipelineRepo.
func (r *pipelineRepo) GetTx(ctx context.Context, tx biz.Tx, id string) (*biz.Pipeline, error) {
	p, err := scanPipeline(tx.QueryRow(ctx, "SELECT "+pipelineColumns+" FROM cicd_pipeline l WHERE l.id = $1 AND l.delete_time IS NULL", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrPipelineNotFound, "get cicd pipeline")
	}
	return p, nil
}

// ByApp implements biz.PipelineRepo.
func (r *pipelineRepo) ByApp(ctx context.Context, appID string) ([]*biz.Pipeline, error) {
	rows, err := r.data.Pool.Query(ctx, "SELECT "+pipelineColumns+" FROM cicd_pipeline l WHERE l.app_id = $1 AND l.enabled AND l.delete_time IS NULL ORDER BY l.is_main DESC, l.create_time", appID)
	if err != nil {
		return nil, fmt.Errorf("list cicd pipelines by app: %w", err)
	}
	defer rows.Close()
	var items []*biz.Pipeline
	for rows.Next() {
		p, err := scanPipeline(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan cicd pipeline: %w", err)
		}
		items = append(items, p)
	}
	return items, rows.Err()
}

// Create implements biz.PipelineRepo.
func (r *pipelineRepo) Create(ctx context.Context, p *biz.Pipeline, actor string) error {
	spec, vars, err := encodePipeline(p)
	if err != nil {
		return err
	}
	tparams, err := jsonObject(p.TemplateParams)
	if err != nil {
		return err
	}
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if p.IsMain && p.AppID != "" {
			if _, err := tx.Exec(ctx, "UPDATE cicd_pipeline SET is_main = false WHERE app_id = $1 AND is_main AND delete_time IS NULL", p.AppID); err != nil {
				return fmt.Errorf("clear cicd main pipeline: %w", err)
			}
		}
		_, err := tx.Exec(ctx,
			`INSERT INTO cicd_pipeline (id, project_id, app_id, name, source, repo_path, yaml, spec, lint_error, variables, group_name, tags, owner, enabled, is_main, is_release,
			   next_time, description, badge_token, create_user, update_user, template_ref, template_params)
			 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $20, $21, $22)`,
			p.ID, p.ProjectID, dbx.NilIfEmpty(p.AppID), p.Name, p.Source, p.RepoPath, p.YAML, spec, p.LintError, vars, p.GroupName, strs(p.Tags), p.Owner,
			p.Enabled, p.IsMain, p.IsRelease, p.NextTime, p.Description, dbx.NilIfEmpty(p.BadgeToken), dbx.NilIfEmpty(actor), p.TemplateRef, tparams)
		if err != nil {
			if dbx.IsUniqueViolation(err, "uk_cicd_pipeline_name", "uk_cicd_pipeline_release") {
				return biz.ErrPipelineExists
			}
			if dbx.IsForeignKeyViolation(err) {
				return fmt.Errorf("%w: project or application does not exist", biz.ErrPipelineInvalid)
			}
			return fmt.Errorf("insert cicd pipeline: %w", err)
		}
		if p.YAML != "" {
			return insertRevision(ctx, tx, p.ID, 1, p.YAML, spec, actor)
		}
		return nil
	})
}

// revisionKeep 每条流水线保留的历史版本数。
const revisionKeep = 50

// insertRevision 记一条定义历史并裁掉最旧的（超出 revisionKeep 的部分）。
func insertRevision(ctx context.Context, tx pgx.Tx, pipelineID string, version int32, yamlText string, spec any, actor string) error {
	id, err := idgen.NewID()
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO cicd_pipeline_revision (id, pipeline_id, version, yaml, spec, actor) VALUES ($1, $2, $3, $4, $5, $6)
		 ON CONFLICT (pipeline_id, version) DO UPDATE SET yaml = EXCLUDED.yaml, spec = EXCLUDED.spec, actor = EXCLUDED.actor, create_time = now()`,
		id, pipelineID, version, yamlText, spec, dbx.NilIfEmpty(actor)); err != nil {
		return fmt.Errorf("insert cicd pipeline revision: %w", err)
	}
	if _, err := tx.Exec(ctx,
		`DELETE FROM cicd_pipeline_revision WHERE pipeline_id = $1 AND id IN (
		   SELECT id FROM cicd_pipeline_revision WHERE pipeline_id = $1 ORDER BY version DESC OFFSET $2)`, pipelineID, revisionKeep); err != nil {
		return fmt.Errorf("prune cicd pipeline revisions: %w", err)
	}
	return nil
}

func encodePipeline(p *biz.Pipeline) (spec any, vars []byte, err error) {
	if p.Spec != nil {
		raw, err := json.Marshal(p.Spec)
		if err != nil {
			return nil, nil, err
		}
		spec = raw
	}
	vars, err = jsonObject(p.Variables)
	return spec, vars, err
}

// Update implements biz.PipelineRepo.
func (r *pipelineRepo) Update(ctx context.Context, p *biz.Pipeline, expectVersion int32, actor string) error {
	spec, vars, err := encodePipeline(p)
	if err != nil {
		return err
	}
	tparams, err := jsonObject(p.TemplateParams)
	if err != nil {
		return err
	}
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if err := lockVersion(ctx, tx, "cicd_pipeline", p.ID, expectVersion, biz.ErrPipelineNotFound); err != nil {
			return err
		}
		if p.IsMain && p.AppID != "" {
			if _, err := tx.Exec(ctx, "UPDATE cicd_pipeline SET is_main = false WHERE app_id = $1 AND is_main AND id <> $2 AND delete_time IS NULL", p.AppID, p.ID); err != nil {
				return fmt.Errorf("clear cicd main pipeline: %w", err)
			}
		}
		var oldYAML string
		if err := tx.QueryRow(ctx, "SELECT yaml FROM cicd_pipeline WHERE id = $1", p.ID).Scan(&oldYAML); err != nil {
			return fmt.Errorf("read cicd pipeline yaml: %w", err)
		}
		var newVersion int32
		err := tx.QueryRow(ctx,
			`UPDATE cicd_pipeline SET app_id = $2, name = $3, source = $4, repo_path = $5, yaml = $6, spec = $7, lint_error = $8, variables = $9, group_name = $10,
			   tags = $11, owner = $12, enabled = $13, is_main = $14, next_time = $15, description = $16, badge_token = $18, template_ref = $19, template_params = $20,
			   version = version + 1, update_time = now(), update_user = $17
			 WHERE id = $1 RETURNING version`,
			p.ID, dbx.NilIfEmpty(p.AppID), p.Name, p.Source, p.RepoPath, p.YAML, spec, p.LintError, vars, p.GroupName, strs(p.Tags), p.Owner,
			p.Enabled, p.IsMain, p.NextTime, p.Description, dbx.NilIfEmpty(actor), dbx.NilIfEmpty(p.BadgeToken), p.TemplateRef, tparams).Scan(&newVersion)
		if err != nil {
			if dbx.IsUniqueViolation(err, "uk_cicd_pipeline_name") {
				return biz.ErrPipelineExists
			}
			return fmt.Errorf("update cicd pipeline: %w", err)
		}
		if p.YAML != "" && p.YAML != oldYAML {
			return insertRevision(ctx, tx, p.ID, newVersion, p.YAML, spec, actor)
		}
		return nil
	})
}

// Badge implements biz.PipelineRepo.
func (r *pipelineRepo) Badge(ctx context.Context, id string) (string, string, error) {
	var token *string
	var name string
	err := r.data.Pool.QueryRow(ctx, "SELECT badge_token, name FROM cicd_pipeline WHERE id = $1 AND delete_time IS NULL", id).Scan(&token, &name)
	if err != nil {
		return "", "", dbx.OrNotFoundf(err, biz.ErrPipelineNotFound, "read cicd pipeline badge")
	}
	if token == nil {
		return "", name, nil
	}
	return *token, name, nil
}

// LatestRunStatus implements biz.PipelineRepo（走 idx_cicd_run_pipeline）。
func (r *pipelineRepo) LatestRunStatus(ctx context.Context, id, branch string) (int32, bool, error) {
	var status int32
	err := r.data.Pool.QueryRow(ctx,
		`SELECT status FROM cicd_run WHERE pipeline_id = $1 AND trigger <> $3 AND ($2 = '' OR event->>'branch' = $2) ORDER BY create_time DESC LIMIT 1`,
		id, branch, cc.TriggerRelease).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("read cicd latest run: %w", err)
	}
	return status, true, nil
}

const revisionColumns = `v.id::text, v.pipeline_id::text, v.version, COALESCE(v.actor::text, ''), v.create_time`

// Revisions implements biz.PipelineRepo（不带 YAML）。
func (r *pipelineRepo) Revisions(ctx context.Context, pipelineID string, page, pageSize int64) ([]*biz.PipelineRevision, int64, error) {
	cond := dbx.Where().And("v.pipeline_id = ?", pipelineID)
	items := make([]*biz.PipelineRevision, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "cicd pipeline revisions", Select: revisionColumns, From: "cicd_pipeline_revision v", Where: cond, Sort: dbx.Sort{"": "v.version DESC"},
		Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			var v biz.PipelineRevision
			if err := rows.Scan(&v.ID, &v.PipelineID, &v.Version, &v.Actor, &v.CreateTime); err != nil {
				return err
			}
			items = append(items, &v)
			return nil
		},
	})
	if err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

// Revision implements biz.PipelineRepo（含 YAML 与规格）。
func (r *pipelineRepo) Revision(ctx context.Context, pipelineID, revisionID string) (*biz.PipelineRevision, error) {
	var v biz.PipelineRevision
	var spec []byte
	err := r.data.Pool.QueryRow(ctx, "SELECT "+revisionColumns+", v.yaml, v.spec FROM cicd_pipeline_revision v WHERE v.id = $1 AND v.pipeline_id = $2", revisionID, pipelineID).
		Scan(&v.ID, &v.PipelineID, &v.Version, &v.Actor, &v.CreateTime, &v.YAML, &spec)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrPipelineNotFound, "read cicd pipeline revision")
	}
	if len(spec) > 0 && string(spec) != "null" {
		var s cc.Spec
		if err := json.Unmarshal(spec, &s); err == nil {
			v.Spec = &s
		}
	}
	return &v, nil
}

// SetLint implements biz.PipelineRepo.
func (r *pipelineRepo) SetLint(ctx context.Context, id, lintError string) error {
	if len([]rune(lintError)) > 512 {
		lintError = string([]rune(lintError)[:512])
	}
	if _, err := r.data.Pool.Exec(ctx, "UPDATE cicd_pipeline SET lint_error = $2 WHERE id = $1", id, lintError); err != nil {
		return fmt.Errorf("set cicd pipeline lint: %w", err)
	}
	return nil
}

// SetNextTime implements biz.PipelineRepo.
func (r *pipelineRepo) SetNextTime(ctx context.Context, id string, next *time.Time) error {
	if _, err := r.data.Pool.Exec(ctx, "UPDATE cicd_pipeline SET next_time = $2 WHERE id = $1", id, next); err != nil {
		return fmt.Errorf("set cicd pipeline next time: %w", err)
	}
	return nil
}

// RenewDue implements biz.PipelineRepo.
func (r *pipelineRepo) RenewDue(ctx context.Context, id string, claimed time.Time, lease time.Duration) (time.Time, bool, error) {
	var next time.Time
	err := r.data.Pool.QueryRow(ctx,
		"UPDATE cicd_pipeline SET next_time = now() + make_interval(secs => $3::float8) WHERE id = $1 AND next_time = $2 RETURNING next_time",
		id, claimed, lease.Seconds()).Scan(&next)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, fmt.Errorf("renew cicd pipeline schedule lease: %w", err)
	}
	return next, true, nil
}

// Due implements biz.PipelineRepo：到期的定时流水线，领取时把 next_time 推后一个租约（防止多实例重复触发；调用方
// 触发后重新计算写回）。不置 NULL：进程在写回之前崩溃时，置 NULL 会让这条定时永久静默，推后只会在租约到期后再触发一次。
func (r *pipelineRepo) Due(ctx context.Context, limit int, lease time.Duration) ([]*biz.Pipeline, error) {
	rows, err := r.data.Pool.Query(ctx,
		`UPDATE cicd_pipeline l SET next_time = now() + make_interval(secs => $2::float8)
		 WHERE l.id IN (SELECT id FROM cicd_pipeline WHERE enabled AND delete_time IS NULL AND next_time IS NOT NULL AND next_time <= now()
		                ORDER BY next_time LIMIT $1 FOR UPDATE SKIP LOCKED)
		 RETURNING `+pipelineColumns, limit, lease.Seconds())
	if err != nil {
		return nil, fmt.Errorf("claim due cicd pipelines: %w", err)
	}
	defer rows.Close()
	var items []*biz.Pipeline
	for rows.Next() {
		p, err := scanPipeline(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan due cicd pipeline: %w", err)
		}
		items = append(items, p)
	}
	return items, rows.Err()
}

// Delete implements biz.PipelineRepo：软删并取消未结束的运行。
func (r *pipelineRepo) Delete(ctx context.Context, id, actor string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, "UPDATE cicd_pipeline SET delete_time = now(), delete_user = $2, enabled = false, version = version + 1 WHERE id = $1 AND delete_time IS NULL", id, dbx.NilIfEmpty(actor))
		if err != nil {
			return fmt.Errorf("delete cicd pipeline: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return biz.ErrPipelineNotFound
		}
		rows, err := tx.Query(ctx, "SELECT id::text FROM cicd_run WHERE pipeline_id = $1 AND status IN ("+cc.SQLActiveRunStatuses+")", id)
		if err != nil {
			return fmt.Errorf("cancel cicd pipeline runs: %w", err)
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return fmt.Errorf("cancel cicd pipeline runs: %w", err)
		}
		return cancelRunsTx(ctx, tx, ids, actor, "流水线已删除")
	})
}

// NextNumberTx implements biz.PipelineRepo.
func (r *pipelineRepo) NextNumberTx(ctx context.Context, tx biz.Tx, id string) (int64, error) {
	var n int64
	if err := tx.QueryRow(ctx, "UPDATE cicd_pipeline SET run_counter = run_counter + 1 WHERE id = $1 RETURNING run_counter", id).Scan(&n); err != nil {
		return 0, dbx.OrNotFoundf(err, biz.ErrPipelineNotFound, "next cicd run number")
	}
	return n, nil
}

// Favorite implements biz.PipelineRepo.
func (r *pipelineRepo) Favorite(ctx context.Context, userID, pipelineID string, on bool) error {
	var err error
	if on {
		_, err = r.data.Pool.Exec(ctx, "INSERT INTO cicd_pipeline_favorite (user_id, pipeline_id) VALUES ($1, $2) ON CONFLICT DO NOTHING", userID, pipelineID)
	} else {
		_, err = r.data.Pool.Exec(ctx, "DELETE FROM cicd_pipeline_favorite WHERE user_id = $1 AND pipeline_id = $2", userID, pipelineID)
	}
	if err != nil {
		return fmt.Errorf("set cicd pipeline favorite: %w", err)
	}
	return nil
}

// Favorites implements biz.PipelineRepo.
func (r *pipelineRepo) Favorites(ctx context.Context, userID string) ([]string, error) {
	rows, err := r.data.Pool.Query(ctx, "SELECT pipeline_id::text FROM cicd_pipeline_favorite WHERE user_id = $1", userID)
	if err != nil {
		return nil, fmt.Errorf("list cicd favorites: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// Token implements biz.PipelineRepo.
func (r *pipelineRepo) Token(ctx context.Context, id string) ([]byte, string, error) {
	var hash []byte
	var owner *string
	err := r.data.Pool.QueryRow(ctx, "SELECT token_hash, token_owner::text FROM cicd_pipeline WHERE id = $1 AND delete_time IS NULL", id).Scan(&hash, &owner)
	if err != nil {
		return nil, "", dbx.OrNotFoundf(err, biz.ErrPipelineNotFound, "read cicd pipeline token")
	}
	if owner == nil {
		return hash, "", nil
	}
	return hash, *owner, nil
}

// SetToken implements biz.PipelineRepo.
func (r *pipelineRepo) SetToken(ctx context.Context, id string, hash []byte, owner, actor string) error {
	tag, err := r.data.Pool.Exec(ctx, "UPDATE cicd_pipeline SET token_hash = $2, token_owner = $3, update_time = now(), update_user = $4 WHERE id = $1 AND delete_time IS NULL",
		id, hash, owner, dbx.NilIfEmpty(actor))
	if err != nil {
		return fmt.Errorf("set cicd pipeline token: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrPipelineNotFound
	}
	return nil
}

// Recent implements biz.PipelineRepo.
func (r *pipelineRepo) Recent(ctx context.Context, ids []string, n int) (map[string][]*biz.RunBrief, error) {
	out := map[string][]*biz.RunBrief{}
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := r.data.Pool.Query(ctx,
		`SELECT p.id::text, t.id::text, t.number, t.status, COALESCE(t.event->>'branch', ''), COALESCE(t.event->>'sha', ''), t.create_time, t.finish_time
		 FROM unnest($1::uuid[]) AS p(id)
		 CROSS JOIN LATERAL (SELECT r.id, r.number, r.status, r.event, r.create_time, r.finish_time FROM cicd_run r WHERE r.pipeline_id = p.id ORDER BY r.create_time DESC LIMIT $2) t
		 ORDER BY p.id, t.create_time DESC`, ids, n)
	if err != nil {
		return nil, fmt.Errorf("list cicd recent runs: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var pid string
		var b biz.RunBrief
		if err := rows.Scan(&pid, &b.ID, &b.Number, &b.Status, &b.Branch, &b.SHA, &b.CreateTime, &b.FinishTime); err != nil {
			return nil, fmt.Errorf("scan cicd recent run: %w", err)
		}
		out[pid] = append(out[pid], &b)
	}
	return out, rows.Err()
}

// Stats implements biz.PipelineRepo.
func (r *pipelineRepo) Stats(ctx context.Context, id string, since time.Time) (*biz.PipelineStats, error) {
	var s biz.PipelineStats
	var p50, p95, queue *float64
	err := r.data.Pool.QueryRow(ctx,
		`SELECT count(*) FILTER (WHERE status >= 4), count(*) FILTER (WHERE status = 4), count(*) FILTER (WHERE status IN (5, 7)),
		        percentile_cont(0.5) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM finish_time - start_time)) FILTER (WHERE status = 4 AND start_time IS NOT NULL),
		        percentile_cont(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM finish_time - start_time)) FILTER (WHERE status = 4 AND start_time IS NOT NULL),
		        avg(EXTRACT(EPOCH FROM start_time - create_time)) FILTER (WHERE start_time IS NOT NULL)
		 FROM cicd_run WHERE pipeline_id = $1 AND create_time >= $2`, id, since).Scan(&s.Total, &s.Succeeded, &s.Failed, &p50, &p95, &queue)
	if err != nil {
		return nil, fmt.Errorf("cicd pipeline stats: %w", err)
	}
	if p50 != nil {
		s.P50Seconds = int64(*p50)
	}
	if p95 != nil {
		s.P95Seconds = int64(*p95)
	}
	if queue != nil {
		s.AvgQueueSeconds = int64(*queue)
	}
	return &s, nil
}

// ReleasePipeline implements biz.PipelineRepo.
func (r *pipelineRepo) ReleasePipeline(ctx context.Context, tx biz.Tx, projectID string) (*biz.Pipeline, error) {
	p, err := scanPipeline(tx.QueryRow(ctx, "SELECT "+pipelineColumns+" FROM cicd_pipeline l WHERE l.project_id = $1 AND l.is_release AND l.delete_time IS NULL", projectID).Scan)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get cicd release pipeline: %w", err)
	}
	return p, nil
}

// CountByProject implements biz.PipelineRepo.
func (r *pipelineRepo) CountByProject(ctx context.Context, projectID string) (int, error) {
	var n int
	if err := r.data.Pool.QueryRow(ctx, "SELECT count(*) FROM cicd_pipeline WHERE project_id = $1 AND delete_time IS NULL AND NOT is_release", projectID).Scan(&n); err != nil {
		return 0, fmt.Errorf("count cicd pipelines: %w", err)
	}
	return n, nil
}
