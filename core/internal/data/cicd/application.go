package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
)

var (
	_ biz.ApplicationRepo = (*applicationRepo)(nil)
	_ biz.AppEnvRepo      = (*appEnvRepo)(nil)
	_ biz.VersionRepo     = (*versionRepo)(nil)
)

// ---------------------------------------------------------------------------
// 应用
// ---------------------------------------------------------------------------

type applicationRepo struct {
	data *basedata.Data
}

// NewApplicationRepo new an applicationRepo.
func NewApplicationRepo(data *basedata.Data) *applicationRepo { return &applicationRepo{data: data} }

const appColumns = `a.id::text, a.project_id::text, p.name, p.code, a.name, a.kind, a.scm_source_id::text, a.repo, a.repo_url, a.default_branch, a.subdir,
	a.owner::text, COALESCE(a.cmdb_ci_id::text, ''), COALESCE(a.registry_id::text, ''), a.image_repo, a.variables, a.webhook_state, a.enabled, a.description,
	COALESCE((SELECT l.id::text FROM cicd_pipeline l WHERE l.app_id = a.id AND l.is_main AND l.delete_time IS NULL LIMIT 1), ''),
	a.version, a.create_time, a.update_time, to_jsonb(a) -> 'protected_tags'`

const appFrom = "cicd_application a JOIN cicd_project p ON p.id = a.project_id"

func scanApp(scan func(dest ...any) error) (*biz.Application, error) {
	var a biz.Application
	var vars, tags []byte
	if err := scan(&a.ID, &a.ProjectID, &a.ProjectName, &a.ProjectCode, &a.Name, &a.Kind, &a.ScmSourceID, &a.Repo, &a.RepoURL, &a.DefaultBranch, &a.Subdir,
		&a.Owner, &a.CmdbCIID, &a.RegistryID, &a.ImageRepo, &vars, &a.WebhookState, &a.Enabled, &a.Description, &a.MainPipelineID,
		&a.Version, &a.CreateTime, &a.UpdateTime, &tags); err != nil {
		return nil, err
	}
	a.Variables = decodeMap(vars)
	// protected_tags 经 to_jsonb(行) 取：库结构落后于程序（列还没加）时是 NULL = 未配置，读路径不因此报错。
	a.ProtectedTags, _ = cc.DecodeProtectedTags(tags)
	return &a, nil
}

// List implements biz.ApplicationRepo.
func (r *applicationRepo) List(ctx context.Context, filter biz.ApplicationFilter, page, pageSize int64) ([]*biz.Application, int64, error) {
	cond := dbx.Where().Alive("a").UUIDs("a.project_id", filter.ProjectIDs).Keyword([]string{"a.name", "a.repo", "a.description"}, filter.Keyword)
	if filter.ProjectID != "" {
		cond.And("a.project_id = ?", filter.ProjectID)
	}
	if filter.Owner != "" {
		cond.And("a.owner = ?", filter.Owner)
	}
	items := make([]*biz.Application, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "cicd applications", Select: appColumns, From: appFrom, CountFrom: "cicd_application a", Where: cond,
		Sort: dbx.Sort{"": "a.create_time DESC, a.id DESC"}, Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			a, err := scanApp(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, a)
			return nil
		},
	})
	if err != nil {
		return nil, 0, err
	}
	if err := r.fillLastRuns(ctx, items); err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

// fillLastRuns 各应用主流水线最近一次运行。
func (r *applicationRepo) fillLastRuns(ctx context.Context, items []*biz.Application) error {
	ids := make([]string, 0, len(items))
	for _, a := range items {
		if a.MainPipelineID != "" {
			ids = append(ids, a.MainPipelineID)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	rows, err := r.data.Pool.Query(ctx,
		`SELECT p.id::text, t.id::text, t.number, t.status, t.event->>'branch', t.event->>'sha', t.create_time, t.finish_time
		 FROM unnest($1::uuid[]) AS p(id)
		 CROSS JOIN LATERAL (SELECT r.id, r.number, r.status, r.event, r.create_time, r.finish_time FROM cicd_run r WHERE r.pipeline_id = p.id ORDER BY r.create_time DESC LIMIT 1) t`, ids)
	if err != nil {
		return fmt.Errorf("list cicd last runs: %w", err)
	}
	defer rows.Close()
	last := map[string]*biz.RunBrief{}
	for rows.Next() {
		var pid string
		var b biz.RunBrief
		var branch, sha *string
		if err := rows.Scan(&pid, &b.ID, &b.Number, &b.Status, &branch, &sha, &b.CreateTime, &b.FinishTime); err != nil {
			return fmt.Errorf("scan cicd last run: %w", err)
		}
		if branch != nil {
			b.Branch = *branch
		}
		if sha != nil {
			b.SHA = *sha
		}
		last[pid] = &b
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, a := range items {
		a.LastRun = last[a.MainPipelineID]
	}
	return nil
}

// Get implements biz.ApplicationRepo.
func (r *applicationRepo) Get(ctx context.Context, id string) (*biz.Application, error) {
	a, err := scanApp(r.data.Pool.QueryRow(ctx, "SELECT "+appColumns+" FROM "+appFrom+" WHERE a.id = $1 AND a.delete_time IS NULL", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrAppNotFound, "get cicd application")
	}
	_ = r.fillLastRuns(ctx, []*biz.Application{a})
	return a, nil
}

// GetTx implements biz.ApplicationRepo.
func (r *applicationRepo) GetTx(ctx context.Context, tx biz.Tx, id string) (*biz.Application, error) {
	a, err := scanApp(tx.QueryRow(ctx, "SELECT "+appColumns+" FROM "+appFrom+" WHERE a.id = $1 AND a.delete_time IS NULL", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrAppNotFound, "get cicd application")
	}
	return a, nil
}

// ByRepo implements biz.ApplicationRepo.
func (r *applicationRepo) ByRepo(ctx context.Context, sourceID, repo string) ([]*biz.Application, error) {
	rows, err := r.data.Pool.Query(ctx, "SELECT "+appColumns+" FROM "+appFrom+" WHERE a.scm_source_id = $1 AND lower(a.repo) = lower($2) AND a.delete_time IS NULL ORDER BY a.name", sourceID, repo)
	if err != nil {
		return nil, fmt.Errorf("list cicd applications by repo: %w", err)
	}
	defer rows.Close()
	var items []*biz.Application
	for rows.Next() {
		a, err := scanApp(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan cicd application: %w", err)
		}
		items = append(items, a)
	}
	return items, rows.Err()
}

// SetProtectedTags implements biz.ApplicationRepo.
func (r *applicationRepo) SetProtectedTags(ctx context.Context, id string, tags *[]string, actor string) error {
	var value any
	if tags != nil {
		value = dbx.TextArray(*tags)
	}
	tag, err := r.data.Pool.Exec(ctx,
		`UPDATE cicd_application SET protected_tags = $2::text[], version = version + 1, update_time = now(), update_user = $3
		 WHERE id = $1 AND delete_time IS NULL`, id, value, dbx.NilIfEmpty(actor))
	if err != nil {
		return fmt.Errorf("set cicd application protected tags: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrAppNotFound
	}
	return nil
}

// Create implements biz.ApplicationRepo.
func (r *applicationRepo) Create(ctx context.Context, a *biz.Application, actor string) error {
	vars, err := jsonObject(a.Variables)
	if err != nil {
		return err
	}
	_, err = r.data.Pool.Exec(ctx,
		`INSERT INTO cicd_application (id, project_id, name, kind, scm_source_id, repo, repo_url, default_branch, subdir, owner, cmdb_ci_id, registry_id, image_repo,
		   variables, webhook_state, enabled, description, create_user, update_user)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $18)`,
		a.ID, a.ProjectID, a.Name, a.Kind, a.ScmSourceID, a.Repo, a.RepoURL, a.DefaultBranch, a.Subdir, a.Owner, dbx.NilIfEmpty(a.CmdbCIID), dbx.NilIfEmpty(a.RegistryID), a.ImageRepo,
		vars, a.WebhookState, a.Enabled, a.Description, dbx.NilIfEmpty(actor))
	if err != nil {
		if dbx.IsUniqueViolation(err, "uk_cicd_application_name") {
			return biz.ErrAppExists
		}
		if dbx.IsForeignKeyViolation(err) {
			return fmt.Errorf("%w: project, scm source or registry does not exist", biz.ErrAppInvalid)
		}
		return fmt.Errorf("insert cicd application: %w", err)
	}
	return nil
}

// Update implements biz.ApplicationRepo.
func (r *applicationRepo) Update(ctx context.Context, a *biz.Application, expectVersion int32, actor string) error {
	vars, err := jsonObject(a.Variables)
	if err != nil {
		return err
	}
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if err := lockVersion(ctx, tx, "cicd_application", a.ID, expectVersion, biz.ErrAppNotFound); err != nil {
			return err
		}
		_, err := tx.Exec(ctx,
			`UPDATE cicd_application SET name = $2, kind = $3, default_branch = $4, subdir = $5, owner = $6, cmdb_ci_id = $7, registry_id = $8, image_repo = $9,
			   variables = $10, enabled = $11, description = $12, version = version + 1, update_time = now(), update_user = $13 WHERE id = $1`,
			a.ID, a.Name, a.Kind, a.DefaultBranch, a.Subdir, a.Owner, dbx.NilIfEmpty(a.CmdbCIID), dbx.NilIfEmpty(a.RegistryID), a.ImageRepo,
			vars, a.Enabled, a.Description, dbx.NilIfEmpty(actor))
		if err != nil {
			if dbx.IsUniqueViolation(err, "uk_cicd_application_name") {
				return biz.ErrAppExists
			}
			if dbx.IsForeignKeyViolation(err) {
				return fmt.Errorf("%w: registry does not exist", biz.ErrAppInvalid)
			}
			return fmt.Errorf("update cicd application: %w", err)
		}
		return nil
	})
}

// SetWebhookState implements biz.ApplicationRepo.
func (r *applicationRepo) SetWebhookState(ctx context.Context, id, state string) error {
	if _, err := r.data.Pool.Exec(ctx, "UPDATE cicd_application SET webhook_state = $2, update_time = now() WHERE id = $1", id, state); err != nil {
		return fmt.Errorf("set cicd application webhook state: %w", err)
	}
	return nil
}

// SetMainPipeline implements biz.ApplicationRepo（主流水线由 cicd_pipeline.is_main 表达；这里保留接口以便事务内切换）。
func (r *applicationRepo) SetMainPipeline(ctx context.Context, tx biz.Tx, id, pipelineID string) error {
	if _, err := tx.Exec(ctx, "UPDATE cicd_pipeline SET is_main = (id = $2) WHERE app_id = $1 AND delete_time IS NULL", id, pipelineID); err != nil {
		return fmt.Errorf("set cicd main pipeline: %w", err)
	}
	return nil
}

// Delete implements biz.ApplicationRepo：软删应用，流水线一并软删，未结束的运行登记取消，绑定删除。
func (r *applicationRepo) Delete(ctx context.Context, id, actor string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, "UPDATE cicd_application SET delete_time = now(), delete_user = $2, version = version + 1 WHERE id = $1 AND delete_time IS NULL", id, dbx.NilIfEmpty(actor))
		if err != nil {
			return fmt.Errorf("delete cicd application: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return biz.ErrAppNotFound
		}
		if _, err := tx.Exec(ctx, "UPDATE cicd_pipeline SET delete_time = now(), delete_user = $2, enabled = false WHERE app_id = $1 AND delete_time IS NULL", id, dbx.NilIfEmpty(actor)); err != nil {
			return fmt.Errorf("delete cicd application pipelines: %w", err)
		}
		rows, err := tx.Query(ctx, "SELECT id::text FROM cicd_run WHERE app_id = $1 AND status IN ("+cc.SQLActiveRunStatuses+")", id)
		if err != nil {
			return fmt.Errorf("cancel cicd application runs: %w", err)
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return fmt.Errorf("cancel cicd application runs: %w", err)
		}
		if err := cancelRunsTx(ctx, tx, ids, actor, "应用已删除"); err != nil {
			return err
		}
		// 进行中的发布（含待审批）一并取消：应用没了，审批通过后也无从执行。
		if _, err := tx.Exec(ctx, "UPDATE cicd_release SET status = $2, error = '应用已删除', finish_time = now() WHERE app_id = $1 AND status IN ("+cc.SQLActiveReleaseStatuses+")", id, cc.ReleaseCancelled); err != nil {
			return fmt.Errorf("cancel cicd application releases: %w", err)
		}
		if _, err := tx.Exec(ctx, "DELETE FROM cicd_app_env WHERE app_id = $1", id); err != nil {
			return fmt.Errorf("delete cicd application bindings: %w", err)
		}
		return nil
	})
}

// Names implements biz.ApplicationRepo.
func (r *applicationRepo) Names(ctx context.Context, ids []string) (map[string]string, error) {
	if len(ids) == 0 {
		return map[string]string{}, nil
	}
	rows, err := r.data.Pool.Query(ctx, "SELECT id::text, name FROM cicd_application WHERE id = ANY($1::uuid[])", ids)
	if err != nil {
		return nil, fmt.Errorf("list cicd application names: %w", err)
	}
	return collectNames(rows, "cicd application name")
}

// ---------------------------------------------------------------------------
// 应用环境绑定
// ---------------------------------------------------------------------------

type appEnvRepo struct {
	data *basedata.Data
}

// NewAppEnvRepo new an appEnvRepo.
func NewAppEnvRepo(data *basedata.Data) *appEnvRepo { return &appEnvRepo{data: data} }

const appEnvColumns = `app_id::text, env_id::text, method, config, variables, COALESCE(current_release_id::text, ''), pending_config, COALESCE(update_user::text, ''), update_time`

func scanAppEnv(scan func(dest ...any) error) (*biz.AppEnv, error) {
	var b biz.AppEnv
	var cfg, vars []byte
	if err := scan(&b.AppID, &b.EnvID, &b.Method, &cfg, &vars, &b.CurrentReleaseID, &b.PendingConfig, &b.UpdateUser, &b.UpdateTime); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(cfg, &b.Config); err != nil {
		return nil, fmt.Errorf("decode cicd app env config: %w", err)
	}
	b.Variables = decodeMap(vars)
	return &b, nil
}

// List implements biz.AppEnvRepo.
func (r *appEnvRepo) List(ctx context.Context, appID string) ([]*biz.AppEnv, error) {
	rows, err := r.data.Pool.Query(ctx, "SELECT "+appEnvColumns+" FROM cicd_app_env WHERE app_id = $1", appID)
	if err != nil {
		return nil, fmt.Errorf("list cicd app envs: %w", err)
	}
	defer rows.Close()
	var items []*biz.AppEnv
	for rows.Next() {
		b, err := scanAppEnv(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan cicd app env: %w", err)
		}
		items = append(items, b)
	}
	return items, rows.Err()
}

// Get implements biz.AppEnvRepo.
func (r *appEnvRepo) Get(ctx context.Context, appID, envID string) (*biz.AppEnv, error) {
	b, err := scanAppEnv(r.data.Pool.QueryRow(ctx, "SELECT "+appEnvColumns+" FROM cicd_app_env WHERE app_id = $1 AND env_id = $2", appID, envID).Scan)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get cicd app env: %w", err)
	}
	return b, nil
}

// GetTx implements biz.AppEnvRepo.
func (r *appEnvRepo) GetTx(ctx context.Context, tx biz.Tx, appID, envID string) (*biz.AppEnv, error) {
	b, err := scanAppEnv(tx.QueryRow(ctx, "SELECT "+appEnvColumns+" FROM cicd_app_env WHERE app_id = $1 AND env_id = $2", appID, envID).Scan)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get cicd app env: %w", err)
	}
	return b, nil
}

// Put implements biz.AppEnvRepo.
func (r *appEnvRepo) Put(ctx context.Context, b *biz.AppEnv, actor string) error {
	cfg, err := jsonObject(b.Config)
	if err != nil {
		return err
	}
	vars, err := jsonObject(b.Variables)
	if err != nil {
		return err
	}
	_, err = r.data.Pool.Exec(ctx,
		`INSERT INTO cicd_app_env (app_id, env_id, method, config, variables, pending_config, update_user)
		 VALUES ($1, $2, $3, $4, $5, $6, $7)
		 ON CONFLICT (app_id, env_id) DO UPDATE SET method = EXCLUDED.method, config = EXCLUDED.config, variables = EXCLUDED.variables,
		   pending_config = EXCLUDED.pending_config, update_user = EXCLUDED.update_user, update_time = now()`,
		b.AppID, b.EnvID, b.Method, cfg, vars, b.PendingConfig, dbx.NilIfEmpty(actor))
	if err != nil {
		if dbx.IsForeignKeyViolation(err) {
			return fmt.Errorf("%w: application or environment does not exist", biz.ErrAppEnvInvalid)
		}
		return fmt.Errorf("put cicd app env: %w", err)
	}
	return nil
}

// Delete implements biz.AppEnvRepo.
func (r *appEnvRepo) Delete(ctx context.Context, appID, envID string) error {
	if _, err := r.data.Pool.Exec(ctx, "DELETE FROM cicd_app_env WHERE app_id = $1 AND env_id = $2", appID, envID); err != nil {
		return fmt.Errorf("delete cicd app env: %w", err)
	}
	return nil
}

// SetCurrentTx implements biz.AppEnvRepo.
func (r *appEnvRepo) SetCurrentTx(ctx context.Context, tx biz.Tx, appID, envID, releaseID string) error {
	if _, err := tx.Exec(ctx, "UPDATE cicd_app_env SET current_release_id = $3, pending_config = false, update_time = now() WHERE app_id = $1 AND env_id = $2", appID, envID, releaseID); err != nil {
		return fmt.Errorf("set cicd app env current release: %w", err)
	}
	return nil
}

// CountByEnv implements biz.AppEnvRepo.
func (r *appEnvRepo) CountByEnv(ctx context.Context, envID string) (int, error) {
	var n int
	if err := r.data.Pool.QueryRow(ctx, "SELECT count(*) FROM cicd_app_env WHERE env_id = $1", envID).Scan(&n); err != nil {
		return 0, fmt.Errorf("count cicd app envs: %w", err)
	}
	return n, nil
}

// ---------------------------------------------------------------------------
// 版本
// ---------------------------------------------------------------------------

type versionRepo struct {
	data *basedata.Data
}

// NewVersionRepo new a versionRepo.
func NewVersionRepo(data *basedata.Data) *versionRepo { return &versionRepo{data: data} }

const versionColumns = `v.id::text, v.project_id::text, v.app_id::text, v.name, v.kind, v.image, v.digest, v.commit_sha, v.ref, COALESCE(v.run_id::text, ''),
	COALESCE((SELECT r.number FROM cicd_run r WHERE r.id = v.run_id), 0), v.reports, v.create_time, v.attestation`

func scanVersion(scan func(dest ...any) error) (*biz.Version, error) {
	var v biz.Version
	var reports, attestation []byte
	if err := scan(&v.ID, &v.ProjectID, &v.AppID, &v.Name, &v.Kind, &v.Image, &v.Digest, &v.CommitSHA, &v.Ref, &v.RunID, &v.RunNumber, &reports, &v.CreateTime, &attestation); err != nil {
		return nil, err
	}
	v.Attestation = decodeAttestation(attestation)
	if len(reports) > 0 && string(reports) != "null" {
		var rep cc.Reports
		if err := json.Unmarshal(reports, &rep); err == nil {
			v.Reports = &rep
		}
	}
	return &v, nil
}

// List implements biz.VersionRepo.
func (r *versionRepo) List(ctx context.Context, appID string, page, pageSize int64) ([]*biz.Version, int64, error) {
	items := make([]*biz.Version, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "cicd versions", Select: versionColumns, From: "cicd_version v", Where: dbx.Where().And("v.app_id = ?", appID),
		Sort: dbx.Sort{"": "v.create_time DESC, v.id DESC"}, Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			v, err := scanVersion(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, v)
			return nil
		},
	})
	return items, total, err
}

// Get implements biz.VersionRepo.
// 经 QueryerFrom：ctx 携带事务句柄（txrun.NewContext）时复用该事务的连接，不带句柄时行为不变。
func (r *versionRepo) Get(ctx context.Context, id string) (*biz.Version, error) {
	v, err := scanVersion(basedata.QueryerFrom(ctx, r.data.Pool).QueryRow(ctx, "SELECT "+versionColumns+" FROM cicd_version v WHERE v.id = $1", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrVersionNotFound, "get cicd version")
	}
	return v, nil
}

// GetTx implements biz.VersionRepo.
func (r *versionRepo) GetTx(ctx context.Context, tx biz.Tx, id string) (*biz.Version, error) {
	v, err := scanVersion(tx.QueryRow(ctx, "SELECT "+versionColumns+" FROM cicd_version v WHERE v.id = $1", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrVersionNotFound, "get cicd version")
	}
	return v, nil
}

// CreateTx implements biz.VersionRepo（幂等：同名版本返回已有的 ID）。
func (r *versionRepo) CreateTx(ctx context.Context, tx biz.Tx, v *biz.Version) (string, bool, error) {
	var reports any
	if v.Reports != nil {
		raw, err := json.Marshal(v.Reports)
		if err != nil {
			return "", false, err
		}
		reports = raw
	}
	n, err := tx.Exec(ctx,
		`INSERT INTO cicd_version (id, project_id, app_id, name, kind, image, digest, commit_sha, ref, run_id, reports, commit_time)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) ON CONFLICT (app_id, name) DO NOTHING`,
		v.ID, v.ProjectID, v.AppID, v.Name, v.Kind, v.Image, v.Digest, v.CommitSHA, v.Ref, dbx.NilIfEmpty(v.RunID), reports, v.CommitTime)
	if err != nil {
		return "", false, fmt.Errorf("insert cicd version: %w", err)
	}
	if n == 1 {
		return v.ID, true, nil
	}
	var id, digest string
	if err := tx.QueryRow(ctx, "SELECT id::text, digest FROM cicd_version WHERE app_id = $1 AND name = $2", v.AppID, v.Name).Scan(&id, &digest); err != nil {
		return "", false, fmt.Errorf("find cicd version: %w", err)
	}
	if v.Digest != "" && digest != "" && digest != v.Digest {
		// 同名版本指向了不同的镜像（标签被移动 / 同一提交重建）：版本名必须不可变，拒绝静默复用旧镜像。
		return "", false, fmt.Errorf("%w: version %s", biz.ErrVersionDigestMismatch, v.Name)
	}
	return id, false, nil
}

// Envs implements biz.VersionRepo.
func (r *versionRepo) Envs(ctx context.Context, ids []string) (map[string][]string, error) {
	out := map[string][]string{}
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := r.data.Pool.Query(ctx,
		`SELECT DISTINCT r.version_id::text, e.name, e.position FROM cicd_release r JOIN cicd_environment e ON e.id = r.env_id
		 WHERE r.version_id = ANY($1::uuid[]) AND r.status = $2 ORDER BY 1, 3`, ids, cc.ReleaseSucceeded)
	if err != nil {
		return nil, fmt.Errorf("list cicd version envs: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, name string
		var pos int32
		if err := rows.Scan(&id, &name, &pos); err != nil {
			return nil, fmt.Errorf("scan cicd version env: %w", err)
		}
		out[id] = append(out[id], name)
	}
	return out, rows.Err()
}

// Names implements biz.VersionRepo.
func (r *versionRepo) Names(ctx context.Context, ids []string) (map[string]string, error) {
	if len(ids) == 0 {
		return map[string]string{}, nil
	}
	rows, err := r.data.Pool.Query(ctx, "SELECT id::text, name FROM cicd_version WHERE id = ANY($1::uuid[])", ids)
	if err != nil {
		return nil, fmt.Errorf("list cicd version names: %w", err)
	}
	return collectNames(rows, "cicd version name")
}

// DeployedTo implements biz.VersionRepo.
func (r *versionRepo) DeployedTo(ctx context.Context, versionID, envID string) (bool, error) {
	var ok bool
	if err := r.data.Pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM cicd_release WHERE version_id = $1 AND env_id = $2 AND status = $3)", versionID, envID, cc.ReleaseSucceeded).Scan(&ok); err != nil {
		return false, fmt.Errorf("check cicd version deployed: %w", err)
	}
	return ok, nil
}

// ByCI implements biz.ApplicationRepo.
func (r *applicationRepo) ByCI(ctx context.Context, ciIDs []string) (map[string]string, error) {
	out := map[string]string{}
	if len(ciIDs) == 0 {
		return out, nil
	}
	rows, err := r.data.Pool.Query(ctx, "SELECT id::text, cmdb_ci_id::text FROM cicd_application WHERE cmdb_ci_id = ANY($1::uuid[]) AND delete_time IS NULL", ciIDs)
	if err != nil {
		return nil, fmt.Errorf("list cicd applications by ci: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, ci string
		if err := rows.Scan(&id, &ci); err != nil {
			return nil, err
		}
		out[id] = ci
	}
	return out, rows.Err()
}
