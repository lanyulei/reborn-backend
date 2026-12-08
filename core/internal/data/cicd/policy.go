package data

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
)

var (
	_ biz.PolicyRepo    = (*policyRepo)(nil)
	_ biz.ExemptionRepo = (*exemptionRepo)(nil)
	_ biz.PolicyHitRepo = (*policyHitRepo)(nil)
)

// ---------------------------------------------------------------------------
// 策略
// ---------------------------------------------------------------------------

type policyRepo struct {
	data *basedata.Data
}

// NewPolicyRepo new a policyRepo.
func NewPolicyRepo(data *basedata.Data) *policyRepo { return &policyRepo{data: data} }

const policyColumns = `p.id::text, p.name, p.kind, p.scope, COALESCE(p.project_id::text, ''), p.env_class, p.params, p.mode, p.enabled, p.description,
	p.version, p.create_time, p.update_time, COALESCE(p.update_user::text, '')`

func scanPolicy(scan func(dest ...any) error) (*biz.Policy, error) {
	var p biz.Policy
	var params []byte
	if err := scan(&p.ID, &p.Name, &p.Kind, &p.Scope, &p.ProjectID, &p.EnvClass, &params, &p.Mode, &p.Enabled, &p.Description,
		&p.Version, &p.CreateTime, &p.UpdateTime, &p.UpdateUser); err != nil {
		return nil, err
	}
	p.Params = map[string]any{}
	if len(params) > 0 {
		_ = json.Unmarshal(params, &p.Params)
	}
	return &p, nil
}

func policyCond(filter biz.PolicyFilter) *dbx.Cond {
	cond := dbx.Where().Alive("p").Keyword([]string{"p.name", "p.description"}, filter.Keyword)
	if filter.Kind != "" {
		cond.And("p.kind = ?", filter.Kind)
	}
	if filter.Scope != "" {
		cond.And("p.scope = ?", filter.Scope)
	}
	if filter.ProjectID != "" {
		cond.And("p.project_id = ?", filter.ProjectID)
	}
	if filter.Enabled != nil {
		cond.And("p.enabled = ?", *filter.Enabled)
	}
	if filter.VisibleProjectIDs != nil {
		cond.And("(p.scope <> 'project' OR p.project_id = ANY(?::uuid[]))", filter.VisibleProjectIDs)
	}
	return cond
}

// List implements biz.PolicyRepo.
func (r *policyRepo) List(ctx context.Context, filter biz.PolicyFilter, page, pageSize int64) ([]*biz.Policy, int64, error) {
	items := make([]*biz.Policy, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "cicd policies", Select: policyColumns, From: "cicd_policy p", Where: policyCond(filter), Sort: dbx.Sort{"": "p.scope, p.name, p.id"},
		Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			p, err := scanPolicy(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, p)
			return nil
		},
	})
	return items, total, err
}

// Get implements biz.PolicyRepo.
func (r *policyRepo) Get(ctx context.Context, id string) (*biz.Policy, error) {
	p, err := scanPolicy(r.data.Pool.QueryRow(ctx, "SELECT "+policyColumns+" FROM cicd_policy p WHERE p.id = $1 AND p.delete_time IS NULL", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrPolicyNotFound, "get cicd policy")
	}
	return p, nil
}

// Create implements biz.PolicyRepo.
func (r *policyRepo) Create(ctx context.Context, p *biz.Policy, actor string) error {
	params, err := jsonObject(p.Params)
	if err != nil {
		return err
	}
	_, err = r.data.Pool.Exec(ctx,
		`INSERT INTO cicd_policy (id, name, kind, scope, project_id, env_class, params, mode, enabled, description, create_user, update_user)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $11)`,
		p.ID, p.Name, p.Kind, p.Scope, dbx.NilIfEmpty(p.ProjectID), p.EnvClass, params, p.Mode, p.Enabled, p.Description, dbx.NilIfEmpty(actor))
	if err != nil {
		return fmt.Errorf("insert cicd policy: %w", err)
	}
	return nil
}

// Update implements biz.PolicyRepo（类型与范围不改）。
func (r *policyRepo) Update(ctx context.Context, p *biz.Policy, expectVersion int32, actor string) error {
	params, err := jsonObject(p.Params)
	if err != nil {
		return err
	}
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if err := lockVersion(ctx, tx, "cicd_policy", p.ID, expectVersion, biz.ErrPolicyNotFound); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`UPDATE cicd_policy SET name = $2, params = $3, mode = $4, enabled = $5, description = $6, version = version + 1, update_time = now(), update_user = $7 WHERE id = $1`,
			p.ID, p.Name, params, p.Mode, p.Enabled, p.Description, dbx.NilIfEmpty(actor)); err != nil {
			return fmt.Errorf("update cicd policy: %w", err)
		}
		return nil
	})
}

// Delete implements biz.PolicyRepo（软删）。
func (r *policyRepo) Delete(ctx context.Context, id, actor string) error {
	tag, err := r.data.Pool.Exec(ctx, "UPDATE cicd_policy SET delete_time = now(), delete_user = $2, version = version + 1 WHERE id = $1 AND delete_time IS NULL", id, dbx.NilIfEmpty(actor))
	if err != nil {
		return fmt.Errorf("delete cicd policy: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrPolicyNotFound
	}
	return nil
}

// Applicable implements biz.PolicyRepo.
// 经 QueryerFrom：ctx 携带事务句柄（txrun.NewContext）时复用该事务的连接，不带句柄时行为不变。
func (r *policyRepo) Applicable(ctx context.Context, projectID, envClass string) ([]*biz.Policy, error) {
	rows, err := basedata.QueryerFrom(ctx, r.data.Pool).Query(ctx,
		`SELECT `+policyColumns+` FROM cicd_policy p WHERE p.delete_time IS NULL AND p.enabled
		   AND (p.scope = 'global' OR (p.scope = 'project' AND p.project_id = $1::uuid) OR (p.scope = 'env_class' AND $2::text <> '' AND p.env_class = $2::text))
		 ORDER BY p.scope, p.name`, dbx.NilIfEmpty(projectID), envClass)
	if err != nil {
		return nil, fmt.Errorf("list applicable cicd policies: %w", err)
	}
	return collectPolicies(rows)
}

// Enabled implements biz.PolicyRepo.
func (r *policyRepo) Enabled(ctx context.Context) ([]*biz.Policy, error) {
	rows, err := r.data.Pool.Query(ctx, "SELECT "+policyColumns+" FROM cicd_policy p WHERE p.delete_time IS NULL AND p.enabled ORDER BY p.scope, p.name")
	if err != nil {
		return nil, fmt.Errorf("list enabled cicd policies: %w", err)
	}
	return collectPolicies(rows)
}

func collectPolicies(rows pgx.Rows) ([]*biz.Policy, error) {
	defer rows.Close()
	var items []*biz.Policy
	for rows.Next() {
		p, err := scanPolicy(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan cicd policy: %w", err)
		}
		items = append(items, p)
	}
	return items, rows.Err()
}

// ---------------------------------------------------------------------------
// 豁免
// ---------------------------------------------------------------------------

type exemptionRepo struct {
	data *basedata.Data
}

// NewExemptionRepo new an exemptionRepo.
func NewExemptionRepo(data *basedata.Data) *exemptionRepo { return &exemptionRepo{data: data} }

const exemptionColumns = `e.id::text, e.policy_id::text, COALESCE(p.name, ''), COALESCE(p.kind, ''), COALESCE(e.project_id::text, ''), COALESCE(e.app_id::text, ''),
	COALESCE(e.pipeline_id::text, ''), e.reason, e.expire_time, e.revoked, e.create_user::text, e.create_time, COALESCE(e.revoke_user::text, ''), e.revoke_time`

const exemptionFrom = "cicd_policy_exemption e LEFT JOIN cicd_policy p ON p.id = e.policy_id"

func scanExemption(scan func(dest ...any) error) (*biz.PolicyExemption, error) {
	var e biz.PolicyExemption
	if err := scan(&e.ID, &e.PolicyID, &e.PolicyName, &e.PolicyKind, &e.ProjectID, &e.AppID, &e.PipelineID, &e.Reason, &e.ExpireTime, &e.Revoked,
		&e.CreateUser, &e.CreateTime, &e.RevokeUser, &e.RevokeTime); err != nil {
		return nil, err
	}
	return &e, nil
}

// List implements biz.ExemptionRepo.
func (r *exemptionRepo) List(ctx context.Context, filter biz.ExemptionFilter, page, pageSize int64) ([]*biz.PolicyExemption, int64, error) {
	cond := dbx.Where()
	if filter.PolicyID != "" {
		cond.And("e.policy_id = ?", filter.PolicyID)
	}
	if filter.ProjectID != "" {
		cond.And("e.project_id = ?", filter.ProjectID)
	}
	if filter.ActiveOnly {
		cond.Raw("NOT e.revoked AND e.expire_time > now()")
	}
	items := make([]*biz.PolicyExemption, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "cicd policy exemptions", Select: exemptionColumns, From: exemptionFrom, Where: cond, Sort: dbx.Sort{"": "e.create_time DESC, e.id DESC"},
		Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			e, err := scanExemption(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, e)
			return nil
		},
	})
	return items, total, err
}

// Get implements biz.ExemptionRepo.
func (r *exemptionRepo) Get(ctx context.Context, id string) (*biz.PolicyExemption, error) {
	e, err := scanExemption(r.data.Pool.QueryRow(ctx, "SELECT "+exemptionColumns+" FROM "+exemptionFrom+" WHERE e.id = $1", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrExemptionNotFound, "get cicd policy exemption")
	}
	return e, nil
}

// Create implements biz.ExemptionRepo.
func (r *exemptionRepo) Create(ctx context.Context, e *biz.PolicyExemption) error {
	_, err := r.data.Pool.Exec(ctx,
		`INSERT INTO cicd_policy_exemption (id, policy_id, project_id, app_id, pipeline_id, reason, expire_time, create_user)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		e.ID, e.PolicyID, dbx.NilIfEmpty(e.ProjectID), dbx.NilIfEmpty(e.AppID), dbx.NilIfEmpty(e.PipelineID), e.Reason, e.ExpireTime, e.CreateUser)
	if err != nil {
		return fmt.Errorf("insert cicd policy exemption: %w", err)
	}
	return nil
}

// Revoke implements biz.ExemptionRepo.
func (r *exemptionRepo) Revoke(ctx context.Context, id, actor string) error {
	tag, err := r.data.Pool.Exec(ctx, "UPDATE cicd_policy_exemption SET revoked = true, revoke_user = $2, revoke_time = now() WHERE id = $1 AND NOT revoked", id, dbx.NilIfEmpty(actor))
	if err != nil {
		return fmt.Errorf("revoke cicd policy exemption: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrExemptionNotFound
	}
	return nil
}

// Active implements biz.ExemptionRepo.
// 经 QueryerFrom：ctx 携带事务句柄（txrun.NewContext）时复用该事务的连接，不带句柄时行为不变。
func (r *exemptionRepo) Active(ctx context.Context, policyIDs []string, projectID, appID, pipelineID string) ([]*biz.PolicyExemption, error) {
	if len(policyIDs) == 0 {
		return nil, nil
	}
	rows, err := basedata.QueryerFrom(ctx, r.data.Pool).Query(ctx,
		`SELECT `+exemptionColumns+` FROM `+exemptionFrom+`
		 WHERE e.policy_id = ANY($1::uuid[]) AND NOT e.revoked AND e.expire_time > now()
		   AND (e.project_id IS NULL OR e.project_id = $2::uuid) AND (e.app_id IS NULL OR e.app_id = $3::uuid) AND (e.pipeline_id IS NULL OR e.pipeline_id = $4::uuid)`,
		policyIDs, dbx.NilIfEmpty(projectID), dbx.NilIfEmpty(appID), dbx.NilIfEmpty(pipelineID))
	if err != nil {
		return nil, fmt.Errorf("list active cicd policy exemptions: %w", err)
	}
	defer rows.Close()
	var items []*biz.PolicyExemption
	for rows.Next() {
		e, err := scanExemption(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan cicd policy exemption: %w", err)
		}
		items = append(items, e)
	}
	return items, rows.Err()
}

// ActiveCounts implements biz.ExemptionRepo.
func (r *exemptionRepo) ActiveCounts(ctx context.Context) (map[string]int32, error) {
	rows, err := r.data.Pool.Query(ctx, "SELECT policy_id::text, count(*) FROM cicd_policy_exemption WHERE NOT revoked AND expire_time > now() GROUP BY policy_id")
	if err != nil {
		return nil, fmt.Errorf("count cicd policy exemptions: %w", err)
	}
	defer rows.Close()
	out := map[string]int32{}
	for rows.Next() {
		var id string
		var n int32
		if err := rows.Scan(&id, &n); err != nil {
			return nil, err
		}
		out[id] = n
	}
	return out, rows.Err()
}

// ---------------------------------------------------------------------------
// 命中
// ---------------------------------------------------------------------------

type policyHitRepo struct {
	data *basedata.Data
}

// NewPolicyHitRepo new a policyHitRepo.
func NewPolicyHitRepo(data *basedata.Data) *policyHitRepo { return &policyHitRepo{data: data} }

const hitColumns = `h.id::text, h.policy_id::text, h.project_id::text, COALESCE(h.app_id::text, ''), COALESCE(h.pipeline_id::text, ''), COALESCE(h.run_id::text, ''),
	COALESCE(h.release_id::text, ''), h.result, h.message, COALESCE(h.actor::text, ''), h.create_time`

func scanHit(scan func(dest ...any) error) (*biz.PolicyHit, error) {
	var h biz.PolicyHit
	if err := scan(&h.ID, &h.PolicyID, &h.ProjectID, &h.AppID, &h.PipelineID, &h.RunID, &h.ReleaseID, &h.Result, &h.Message, &h.Actor, &h.CreateTime); err != nil {
		return nil, err
	}
	return &h, nil
}

// Create implements biz.PolicyHitRepo.
func (r *policyHitRepo) Create(ctx context.Context, hits []*biz.PolicyHit) error {
	batch := &pgx.Batch{}
	for _, h := range hits {
		batch.Queue(`INSERT INTO cicd_policy_hit (id, policy_id, project_id, app_id, pipeline_id, run_id, release_id, result, message, actor)
		  VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
			h.ID, h.PolicyID, h.ProjectID, dbx.NilIfEmpty(h.AppID), dbx.NilIfEmpty(h.PipelineID), dbx.NilIfEmpty(h.RunID), dbx.NilIfEmpty(h.ReleaseID), h.Result, h.Message, dbx.NilIfEmpty(h.Actor))
	}
	if err := r.data.Pool.SendBatch(ctx, batch).Close(); err != nil {
		return fmt.Errorf("insert cicd policy hits: %w", err)
	}
	return nil
}

// List implements biz.PolicyHitRepo.
func (r *policyHitRepo) List(ctx context.Context, filter biz.HitFilter, page, pageSize int64) ([]*biz.PolicyHit, int64, error) {
	cond := dbx.Where()
	if filter.PolicyID != "" {
		cond.And("h.policy_id = ?", filter.PolicyID)
	}
	if filter.ProjectID != "" {
		cond.And("h.project_id = ?", filter.ProjectID)
	}
	if filter.Result != "" {
		cond.And("h.result = ?", filter.Result)
	}
	items := make([]*biz.PolicyHit, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "cicd policy hits", Select: hitColumns, From: "cicd_policy_hit h", Where: cond, Sort: dbx.Sort{"": "h.create_time DESC, h.id DESC"},
		Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			h, err := scanHit(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, h)
			return nil
		},
	})
	return items, total, err
}

// Counts implements biz.PolicyHitRepo.
func (r *policyHitRepo) Counts(ctx context.Context, projectID string, since time.Time) (map[string]*biz.PolicyCount, error) {
	where, args := dbx.Where().And("create_time >= ?", since).Build()
	if projectID != "" {
		where += " AND project_id = $" + fmt.Sprint(len(args)+1)
		args = append(args, projectID)
	}
	rows, err := r.data.Pool.Query(ctx,
		`SELECT policy_id::text, count(*) FILTER (WHERE result = 'blocked'), count(*) FILTER (WHERE result = 'audited'), count(*) FILTER (WHERE result = 'exempted')
		 FROM cicd_policy_hit WHERE `+where+` GROUP BY policy_id`, args...)
	if err != nil {
		return nil, fmt.Errorf("count cicd policy hits: %w", err)
	}
	defer rows.Close()
	out := map[string]*biz.PolicyCount{}
	for rows.Next() {
		var c biz.PolicyCount
		if err := rows.Scan(&c.PolicyID, &c.Blocked, &c.Audited, &c.Exempted); err != nil {
			return nil, err
		}
		out[c.PolicyID] = &c
	}
	return out, rows.Err()
}

// Trend implements biz.PolicyHitRepo.
func (r *policyHitRepo) Trend(ctx context.Context, projectID string, since time.Time) ([]biz.PolicyTrendPoint, error) {
	where, args := dbx.Where().And("create_time >= ?", since).Build()
	if projectID != "" {
		where += " AND project_id = $" + fmt.Sprint(len(args)+1)
		args = append(args, projectID)
	}
	rows, err := r.data.Pool.Query(ctx,
		`SELECT to_char(create_time AT TIME ZONE 'Asia/Shanghai', 'YYYY-MM-DD') AS day, count(*) FILTER (WHERE result = 'blocked'),
		        count(*) FILTER (WHERE result = 'audited'), count(*) FILTER (WHERE result = 'exempted')
		 FROM cicd_policy_hit WHERE `+where+` GROUP BY day ORDER BY day`, args...)
	if err != nil {
		return nil, fmt.Errorf("cicd policy hit trend: %w", err)
	}
	defer rows.Close()
	out := []biz.PolicyTrendPoint{}
	for rows.Next() {
		var p biz.PolicyTrendPoint
		if err := rows.Scan(&p.Day, &p.Blocked, &p.Audited, &p.Exempted); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}
