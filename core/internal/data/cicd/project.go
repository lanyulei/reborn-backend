package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/jackc/pgx/v5"
)

var (
	_ biz.ProjectRepo     = (*projectRepo)(nil)
	_ biz.ScopeRepo       = (*scopeRepo)(nil)
	_ biz.EnvironmentRepo = (*environmentRepo)(nil)
)

// ---------------------------------------------------------------------------
// 项目
// ---------------------------------------------------------------------------

type projectRepo struct {
	data *basedata.Data
}

// NewProjectRepo new a projectRepo.
func NewProjectRepo(data *basedata.Data) *projectRepo { return &projectRepo{data: data} }

const projectColumns = `p.id::text, p.name, p.code, p.description, p.max_concurrent, p.retention_days, p.retention_days_mr, p.cache_quota_mib, p.version, p.create_time, p.update_time,
	COALESCE(p.update_user::text, ''),
	(SELECT count(*) FROM cicd_application a WHERE a.project_id = p.id AND a.delete_time IS NULL),
	(SELECT count(*) FROM cicd_pipeline l WHERE l.project_id = p.id AND l.delete_time IS NULL AND NOT l.is_release)`

func scanProject(scan func(dest ...any) error) (*biz.Project, error) {
	var p biz.Project
	if err := scan(&p.ID, &p.Name, &p.Code, &p.Description, &p.MaxConcurrent, &p.RetentionDays, &p.RetentionDaysMR, &p.CacheQuotaMiB, &p.Version, &p.CreateTime, &p.UpdateTime,
		&p.UpdateUser, &p.AppCount, &p.PipelineCount); err != nil {
		return nil, err
	}
	return &p, nil
}

// List implements biz.ProjectRepo.
func (r *projectRepo) List(ctx context.Context, ids []string, keyword string, page, pageSize int64) ([]*biz.Project, int64, error) {
	cond := dbx.Where().Alive("p").UUIDs("p.id", ids).Keyword([]string{"p.name", "p.code"}, keyword)
	items := make([]*biz.Project, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "cicd projects", Select: projectColumns, From: "cicd_project p", Where: cond, Sort: dbx.Sort{"": "p.create_time DESC, p.id DESC"},
		Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			p, err := scanProject(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, p)
			return nil
		},
	})
	return items, total, err
}

// Get implements biz.ProjectRepo.
// 经 QueryerFrom：ctx 携带事务句柄（txrun.NewContext）时复用该事务的连接，不带句柄时行为不变。
func (r *projectRepo) Get(ctx context.Context, id string) (*biz.Project, error) {
	p, err := scanProject(basedata.QueryerFrom(ctx, r.data.Pool).QueryRow(ctx, "SELECT "+projectColumns+" FROM cicd_project p WHERE p.id = $1 AND p.delete_time IS NULL", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrProjectNotFound, "get cicd project")
	}
	return p, nil
}

// Options implements biz.ProjectRepo.
func (r *projectRepo) Options(ctx context.Context, ids []string) ([]*biz.Project, error) {
	where, args := dbx.Where().Alive().UUIDs("id", ids).Build()
	rows, err := r.data.Pool.Query(ctx, "SELECT id::text, name, code FROM cicd_project WHERE "+where+" ORDER BY name LIMIT "+fmt.Sprint(maxOptions), args...)
	if err != nil {
		return nil, fmt.Errorf("list cicd project options: %w", err)
	}
	defer rows.Close()
	var out []*biz.Project
	for rows.Next() {
		var p biz.Project
		if err := rows.Scan(&p.ID, &p.Name, &p.Code); err != nil {
			return nil, fmt.Errorf("scan cicd project option: %w", err)
		}
		out = append(out, &p)
	}
	return out, rows.Err()
}

// Create implements biz.ProjectRepo.
func (r *projectRepo) Create(ctx context.Context, p *biz.Project, actor string) error {
	_, err := r.data.Pool.Exec(ctx,
		`INSERT INTO cicd_project (id, name, code, description, max_concurrent, retention_days, retention_days_mr, cache_quota_mib, create_user, update_user)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $9)`,
		p.ID, p.Name, p.Code, p.Description, p.MaxConcurrent, p.RetentionDays, p.RetentionDaysMR, p.CacheQuotaMiB, dbx.NilIfEmpty(actor))
	if err != nil {
		if dbx.IsUniqueViolation(err, "uk_cicd_project_name", "uk_cicd_project_code") {
			return biz.ErrProjectExists
		}
		return fmt.Errorf("insert cicd project: %w", err)
	}
	return nil
}

// Update implements biz.ProjectRepo.
func (r *projectRepo) Update(ctx context.Context, p *biz.Project, expectVersion int32, actor string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if err := lockVersion(ctx, tx, "cicd_project", p.ID, expectVersion, biz.ErrProjectNotFound); err != nil {
			return err
		}
		_, err := tx.Exec(ctx,
			`UPDATE cicd_project SET name = $2, description = $3, max_concurrent = $4, retention_days = $5, retention_days_mr = $6, cache_quota_mib = $7,
			   version = version + 1, update_time = now(), update_user = $8 WHERE id = $1`,
			p.ID, p.Name, p.Description, p.MaxConcurrent, p.RetentionDays, p.RetentionDaysMR, p.CacheQuotaMiB, dbx.NilIfEmpty(actor))
		if err != nil {
			if dbx.IsUniqueViolation(err, "uk_cicd_project_name") {
				return biz.ErrProjectExists
			}
			return fmt.Errorf("update cicd project: %w", err)
		}
		return nil
	})
}

// Delete implements biz.ProjectRepo。先锁项目行再数占用：资源栈归属到项目下时对这一行加共享锁
// （持续到建栈事务结束，见 LockAlive 的调用方），这里拿到排它锁之后数出来的才是最终的——
// 之前建好的栈一定数得到，之后再来建栈的会看到项目已删除而失败。
func (r *projectRepo) Delete(ctx context.Context, id, actor string, usage ...biz.ProjectUsage) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if err := lockProjectRow(ctx, tx, id, "FOR UPDATE"); err != nil {
			return err
		}
		var apps, pipelines int
		err := tx.QueryRow(ctx,
			`SELECT (SELECT count(*) FROM cicd_application WHERE project_id = $1 AND delete_time IS NULL),
			        (SELECT count(*) FROM cicd_pipeline WHERE project_id = $1 AND delete_time IS NULL AND NOT is_release)`, id).Scan(&apps, &pipelines)
		if err != nil {
			return fmt.Errorf("count cicd project children: %w", err)
		}
		var stacks int64
		for _, u := range usage {
			if u == nil {
				continue
			}
			// 别的域的占用检查在本事务里计数：ctx 带上事务句柄，对方域的仓储复用这条连接。
			n, err := u.CountInProject(txrun.NewContext(ctx, basedata.TxOf(tx)), id)
			if err != nil {
				return fmt.Errorf("count external usage of cicd project: %w", err)
			}
			stacks += n
		}
		if apps > 0 || pipelines > 0 || stacks > 0 {
			return fmt.Errorf("%w: %d application(s), %d pipeline(s), %d stack(s)", biz.ErrProjectInUse, apps, pipelines, stacks)
		}
		tag, err := tx.Exec(ctx, "UPDATE cicd_project SET delete_time = now(), delete_user = $2, version = version + 1 WHERE id = $1 AND delete_time IS NULL", id, dbx.NilIfEmpty(actor))
		if err != nil {
			return fmt.Errorf("delete cicd project: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return biz.ErrProjectNotFound
		}
		// 内置发布流水线随项目删除；环境与数据范围一并清。
		if _, err := tx.Exec(ctx, "UPDATE cicd_pipeline SET delete_time = now(), delete_user = $2 WHERE project_id = $1 AND delete_time IS NULL", id, dbx.NilIfEmpty(actor)); err != nil {
			return fmt.Errorf("delete cicd project pipelines: %w", err)
		}
		if _, err := tx.Exec(ctx, "UPDATE cicd_environment SET delete_time = now(), delete_user = $2 WHERE project_id = $1 AND delete_time IS NULL", id, dbx.NilIfEmpty(actor)); err != nil {
			return fmt.Errorf("delete cicd project environments: %w", err)
		}
		if _, err := tx.Exec(ctx, "DELETE FROM cicd_role_scope WHERE project_id = $1", id); err != nil {
			return fmt.Errorf("delete cicd project scopes: %w", err)
		}
		return nil
	})
}

// LockAlive implements biz.ProjectRepo。
func (r *projectRepo) LockAlive(ctx context.Context, tx biz.Tx, id string) error {
	// PgxTx：加锁的 SELECT 要走调用方给的事务句柄本身（锁持续到那个事务结束）。
	ptx, ok := basedata.PgxTx(tx)
	if !ok {
		return fmt.Errorf("lock cicd project: transaction handle is not pgx-backed")
	}
	return lockProjectRow(ctx, ptx, id, "FOR SHARE")
}

// lockProjectRow 对未删除的项目行加锁；mode 是代码内常量（FOR SHARE / FOR UPDATE）。不存在或已删除返回
// biz.ErrProjectNotFound。PgxTx：加锁的 SELECT 要走调用方给的事务句柄本身。
func lockProjectRow(ctx context.Context, tx pgx.Tx, id, mode string) error {
	var locked string
	err := tx.QueryRow(ctx, "SELECT id::text FROM cicd_project WHERE id = $1 AND delete_time IS NULL "+mode, id).Scan(&locked)
	if errors.Is(err, pgx.ErrNoRows) {
		return biz.ErrProjectNotFound
	}
	if err != nil {
		return fmt.Errorf("lock cicd project: %w", err)
	}
	return nil
}

// Names implements biz.ProjectRepo.
func (r *projectRepo) Names(ctx context.Context, ids []string) (map[string]string, error) {
	if len(ids) == 0 {
		return map[string]string{}, nil
	}
	rows, err := r.data.Pool.Query(ctx, "SELECT id::text, name FROM cicd_project WHERE id = ANY($1::uuid[])", ids)
	if err != nil {
		return nil, fmt.Errorf("list cicd project names: %w", err)
	}
	return collectNames(rows, "cicd project name")
}

// ---------------------------------------------------------------------------
// 数据范围
// ---------------------------------------------------------------------------

type scopeRepo struct {
	data *basedata.Data
}

// NewScopeRepo new a scopeRepo.
func NewScopeRepo(data *basedata.Data) *scopeRepo { return &scopeRepo{data: data} }

// LevelsByRoles implements biz.ScopeRepo.
func (r *scopeRepo) LevelsByRoles(ctx context.Context, roleIDs []string) (map[string]int32, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT s.project_id::text, max(s.level) FROM cicd_role_scope s JOIN cicd_project p ON p.id = s.project_id AND p.delete_time IS NULL
		 WHERE s.role_id = ANY($1::uuid[]) GROUP BY s.project_id`, roleIDs)
	if err != nil {
		return nil, fmt.Errorf("resolve cicd scopes: %w", err)
	}
	defer rows.Close()
	out := map[string]int32{}
	for rows.Next() {
		var id string
		var level int32
		if err := rows.Scan(&id, &level); err != nil {
			return nil, fmt.Errorf("scan cicd scope: %w", err)
		}
		out[id] = level
	}
	return out, rows.Err()
}

// Get implements biz.ScopeRepo.
func (r *scopeRepo) Get(ctx context.Context, roleID string) ([]*biz.RoleScope, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT s.project_id::text, p.name, s.level FROM cicd_role_scope s JOIN cicd_project p ON p.id = s.project_id AND p.delete_time IS NULL
		 WHERE s.role_id = $1 ORDER BY p.name`, roleID)
	if err != nil {
		return nil, fmt.Errorf("list cicd role scopes: %w", err)
	}
	defer rows.Close()
	items := make([]*biz.RoleScope, 0, 8)
	for rows.Next() {
		var s biz.RoleScope
		if err := rows.Scan(&s.ProjectID, &s.ProjectName, &s.Level); err != nil {
			return nil, fmt.Errorf("scan cicd role scope: %w", err)
		}
		items = append(items, &s)
	}
	return items, rows.Err()
}

// Replace implements biz.ScopeRepo.
func (r *scopeRepo) Replace(ctx context.Context, roleID string, items []*biz.RoleScope, actor string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", "cicd_role_scope:"+roleID); err != nil {
			return fmt.Errorf("lock cicd role scopes: %w", err)
		}
		if _, err := tx.Exec(ctx, "DELETE FROM cicd_role_scope WHERE role_id = $1", roleID); err != nil {
			return fmt.Errorf("delete cicd role scopes: %w", err)
		}
		for _, it := range items {
			if _, err := tx.Exec(ctx, "INSERT INTO cicd_role_scope (role_id, project_id, level, update_user) VALUES ($1, $2, $3, $4)",
				roleID, it.ProjectID, it.Level, dbx.NilIfEmpty(actor)); err != nil {
				if dbx.IsForeignKeyViolation(err) {
					return fmt.Errorf("%w: project %s does not exist", biz.ErrScopeInvalid, it.ProjectID)
				}
				return fmt.Errorf("insert cicd role scope: %w", err)
			}
		}
		return nil
	})
}

// Set implements biz.ScopeRepo：与 Replace 同一把角色级咨询锁（条数上限的判定与写入串行）。
func (r *scopeRepo) Set(ctx context.Context, roleID, projectID string, level int32, limit int, actor string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", "cicd_role_scope:"+roleID); err != nil {
			return fmt.Errorf("lock cicd role scopes: %w", err)
		}
		var others int
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM cicd_role_scope WHERE role_id = $1 AND project_id <> $2", roleID, projectID).Scan(&others); err != nil {
			return fmt.Errorf("count cicd role scopes: %w", err)
		}
		if others >= limit {
			return fmt.Errorf("%w: at most %d scope items per role", biz.ErrScopeInvalid, limit)
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO cicd_role_scope (role_id, project_id, level, update_user) VALUES ($1, $2, $3, $4)
			 ON CONFLICT (role_id, project_id) DO UPDATE SET level = EXCLUDED.level, update_user = EXCLUDED.update_user, update_time = now()`,
			roleID, projectID, level, dbx.NilIfEmpty(actor)); err != nil {
			if dbx.IsForeignKeyViolation(err) {
				return fmt.Errorf("%w: project %s does not exist", biz.ErrScopeInvalid, projectID)
			}
			return fmt.Errorf("set cicd role scope: %w", err)
		}
		return nil
	})
}

// Remove implements biz.ScopeRepo.
func (r *scopeRepo) Remove(ctx context.Context, roleID, projectID string) error {
	if _, err := r.data.Pool.Exec(ctx, "DELETE FROM cicd_role_scope WHERE role_id = $1 AND project_id = $2", roleID, projectID); err != nil {
		return fmt.Errorf("remove cicd role scope: %w", err)
	}
	return nil
}

// Grant implements biz.ScopeRepo.
func (r *scopeRepo) Grant(ctx context.Context, roleID, projectID string, level int32, actor string) error {
	_, err := r.data.Pool.Exec(ctx,
		`INSERT INTO cicd_role_scope (role_id, project_id, level, update_user) VALUES ($1, $2, $3, $4)
		 ON CONFLICT (role_id, project_id) DO UPDATE SET level = GREATEST(cicd_role_scope.level, EXCLUDED.level), update_time = now()`,
		roleID, projectID, level, dbx.NilIfEmpty(actor))
	if err != nil {
		return fmt.Errorf("grant cicd role scope: %w", err)
	}
	return nil
}

// ---------------------------------------------------------------------------
// 环境
// ---------------------------------------------------------------------------

type environmentRepo struct {
	data *basedata.Data
}

// NewEnvironmentRepo new an environmentRepo.
func NewEnvironmentRepo(data *basedata.Data) *environmentRepo { return &environmentRepo{data: data} }

const envColumns = `id::text, project_id::text, name, class, position, approval_required, COALESCE(approval_template_id::text, ''), targets, variables,
	COALESCE(lock_user::text, ''), lock_reason, lock_time, version, create_time, update_time, batch_size, batch_pause, auto_rollback, auto_rollback_window_s`

func scanEnv(scan func(dest ...any) error) (*biz.Environment, error) {
	var e biz.Environment
	var targets, vars []byte
	if err := scan(&e.ID, &e.ProjectID, &e.Name, &e.Class, &e.Position, &e.ApprovalRequired, &e.ApprovalTemplateID, &targets, &vars,
		&e.LockUser, &e.LockReason, &e.LockTime, &e.Version, &e.CreateTime, &e.UpdateTime, &e.BatchSize, &e.BatchPause, &e.AutoRollback, &e.AutoRollbackWindowS); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(targets, &e.Targets); err != nil {
		return nil, fmt.Errorf("decode cicd environment targets: %w", err)
	}
	e.Variables = decodeMap(vars)
	return &e, nil
}

// List implements biz.EnvironmentRepo.
// 经 QueryerFrom：ctx 携带事务句柄（txrun.NewContext）时复用该事务的连接，不带句柄时行为不变。
func (r *environmentRepo) List(ctx context.Context, projectID string) ([]*biz.Environment, error) {
	rows, err := basedata.QueryerFrom(ctx, r.data.Pool).Query(ctx, "SELECT "+envColumns+" FROM cicd_environment WHERE project_id = $1 AND delete_time IS NULL ORDER BY position, create_time", projectID)
	if err != nil {
		return nil, fmt.Errorf("list cicd environments: %w", err)
	}
	defer rows.Close()
	items := make([]*biz.Environment, 0, 4)
	for rows.Next() {
		e, err := scanEnv(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan cicd environment: %w", err)
		}
		items = append(items, e)
	}
	return items, rows.Err()
}

// Get implements biz.EnvironmentRepo.
// 经 QueryerFrom：ctx 携带事务句柄（txrun.NewContext）时复用该事务的连接，不带句柄时行为不变。
func (r *environmentRepo) Get(ctx context.Context, id string) (*biz.Environment, error) {
	e, err := scanEnv(basedata.QueryerFrom(ctx, r.data.Pool).QueryRow(ctx, "SELECT "+envColumns+" FROM cicd_environment WHERE id = $1 AND delete_time IS NULL", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrEnvNotFound, "get cicd environment")
	}
	return e, nil
}

// Create implements biz.EnvironmentRepo.
func (r *environmentRepo) Create(ctx context.Context, e *biz.Environment, actor string) error {
	targets, err := jsonArray(e.Targets)
	if err != nil {
		return err
	}
	vars, err := jsonObject(e.Variables)
	if err != nil {
		return err
	}
	_, err = r.data.Pool.Exec(ctx,
		`INSERT INTO cicd_environment (id, project_id, name, class, position, approval_required, approval_template_id, targets, variables, create_user, update_user, batch_size, batch_pause,
		   auto_rollback, auto_rollback_window_s)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $10, $11, $12, $13, $14)`,
		e.ID, e.ProjectID, e.Name, e.Class, e.Position, e.ApprovalRequired, dbx.NilIfEmpty(e.ApprovalTemplateID), targets, vars, dbx.NilIfEmpty(actor), e.BatchSize, e.BatchPause,
		e.AutoRollback, e.AutoRollbackWindowS)
	if err != nil {
		if dbx.IsUniqueViolation(err, "uk_cicd_environment_name") {
			return biz.ErrEnvExists
		}
		if dbx.IsForeignKeyViolation(err) {
			return biz.ErrProjectNotFound
		}
		return fmt.Errorf("insert cicd environment: %w", err)
	}
	return nil
}

// Update implements biz.EnvironmentRepo.
func (r *environmentRepo) Update(ctx context.Context, e *biz.Environment, expectVersion int32, actor string) error {
	targets, err := jsonArray(e.Targets)
	if err != nil {
		return err
	}
	vars, err := jsonObject(e.Variables)
	if err != nil {
		return err
	}
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if err := lockVersion(ctx, tx, "cicd_environment", e.ID, expectVersion, biz.ErrEnvNotFound); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`UPDATE cicd_environment SET class = $2, position = $3, approval_required = $4, approval_template_id = $5, targets = $6, variables = $7,
			   version = version + 1, update_time = now(), update_user = $8, batch_size = $9, batch_pause = $10,
			   auto_rollback = $11, auto_rollback_window_s = $12 WHERE id = $1`,
			e.ID, e.Class, e.Position, e.ApprovalRequired, dbx.NilIfEmpty(e.ApprovalTemplateID), targets, vars, dbx.NilIfEmpty(actor), e.BatchSize, e.BatchPause,
			e.AutoRollback, e.AutoRollbackWindowS); err != nil {
			return fmt.Errorf("update cicd environment: %w", err)
		}
		return nil
	})
}

// Delete implements biz.EnvironmentRepo.
func (r *environmentRepo) Delete(ctx context.Context, id, actor string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		var n int
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM cicd_app_env WHERE env_id = $1", id).Scan(&n); err != nil {
			return fmt.Errorf("count cicd env bindings: %w", err)
		}
		if n > 0 {
			return biz.ErrEnvInUse
		}
		tag, err := tx.Exec(ctx, "UPDATE cicd_environment SET delete_time = now(), delete_user = $2, version = version + 1 WHERE id = $1 AND delete_time IS NULL", id, dbx.NilIfEmpty(actor))
		if err != nil {
			return fmt.Errorf("delete cicd environment: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return biz.ErrEnvNotFound
		}
		return nil
	})
}

// Lock implements biz.EnvironmentRepo.
func (r *environmentRepo) Lock(ctx context.Context, id, userID, reason string) error {
	var tag pgconnTag
	var err error
	if userID == "" {
		tag, err = r.data.Pool.Exec(ctx, "UPDATE cicd_environment SET lock_user = NULL, lock_reason = '', lock_time = NULL, update_time = now() WHERE id = $1 AND delete_time IS NULL", id)
	} else {
		tag, err = r.data.Pool.Exec(ctx, "UPDATE cicd_environment SET lock_user = $2, lock_reason = $3, lock_time = now(), update_time = now() WHERE id = $1 AND delete_time IS NULL", id, userID, reason)
	}
	if err != nil {
		return fmt.Errorf("lock cicd environment: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrEnvNotFound
	}
	return nil
}

// Names implements biz.EnvironmentRepo.
func (r *environmentRepo) Names(ctx context.Context, ids []string) (map[string]string, error) {
	if len(ids) == 0 {
		return map[string]string{}, nil
	}
	rows, err := r.data.Pool.Query(ctx, "SELECT id::text, name FROM cicd_environment WHERE id = ANY($1::uuid[])", ids)
	if err != nil {
		return nil, fmt.Errorf("list cicd environment names: %w", err)
	}
	return collectNames(rows, "cicd environment name")
}

// pgconnTag 命令标签的最小接口（避免直接 import pgconn）。
type pgconnTag interface {
	RowsAffected() int64
}

var _ = errors.Is
