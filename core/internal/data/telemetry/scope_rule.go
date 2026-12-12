package data

import (
	"context"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

const (
	scopeRuleColumns = `id::text, role_id::text, COALESCE(datasource_id::text, ''), conditions, description, enabled, version,
	create_time, update_time, COALESCE(update_user::text, '')`
	// maxScopeRules 一次读出的范围规则上限（管理列表；计算范围时按角色读，远小于它）。
	maxScopeRules = 5000
)

func scanScopeRule(scan func(dest ...any) error) (*biz.ScopeRule, error) {
	var r biz.ScopeRule
	var conds dbx.JSON[[]tc.Cond]
	if err := scan(&r.ID, &r.RoleID, &r.DatasourceID, &conds, &r.Description, &r.Enabled, &r.Version,
		&r.CreateTime, &r.UpdateTime, &r.UpdateUser); err != nil {
		return nil, err
	}
	r.Conditions = conds.V
	if r.Conditions == nil {
		r.Conditions = []tc.Cond{}
	}
	return &r, nil
}

// scopeRuleRepo implements biz.ScopeRuleRepo（表 telemetry_scope_rule）。
type scopeRuleRepo struct {
	data *basedata.Data
}

// NewScopeRuleRepo new a scopeRuleRepo.
func NewScopeRuleRepo(data *basedata.Data) *scopeRuleRepo { return &scopeRuleRepo{data: data} }

func (r *scopeRuleRepo) query(ctx context.Context, c *dbx.Cond, what string) ([]*biz.ScopeRule, error) {
	where, args := c.Build()
	args = append(args, maxScopeRules)
	rows, err := r.data.Pool.Query(ctx, "SELECT "+scopeRuleColumns+" FROM telemetry_scope_rule WHERE "+where+
		fmt.Sprintf(" ORDER BY role_id, create_time, id LIMIT $%d", len(args)), args...)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	defer rows.Close()
	items := make([]*biz.ScopeRule, 0, 16)
	for rows.Next() {
		rule, err := scanScopeRule(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan telemetry scope rule: %w", err)
		}
		items = append(items, rule)
	}
	return items, rows.Err()
}

// List implements biz.ScopeRuleRepo。按数据源过滤时同时返回作用于全部数据源的规则（它们在该数据源上同样生效）。
func (r *scopeRuleRepo) List(ctx context.Context, filter biz.ScopeRuleFilter) ([]*biz.ScopeRule, error) {
	c := dbx.Where().Alive()
	if filter.RoleID != nil {
		c.And("role_id = ?", *filter.RoleID)
	}
	if filter.DatasourceID != nil {
		c.And("(datasource_id IS NULL OR datasource_id = ?)", *filter.DatasourceID)
	}
	if filter.Enabled != nil {
		c.And("enabled = ?", *filter.Enabled)
	}
	return r.query(ctx, c, "list telemetry scope rules")
}

// ForRoles implements biz.ScopeRuleRepo.
func (r *scopeRuleRepo) ForRoles(ctx context.Context, roleIDs []string, datasourceID string) ([]*biz.ScopeRule, error) {
	if len(roleIDs) == 0 {
		return []*biz.ScopeRule{}, nil
	}
	c := dbx.Where().Alive().Raw("enabled").UUIDs("role_id", roleIDs).
		And("(datasource_id IS NULL OR datasource_id = ?)", datasourceID)
	return r.query(ctx, c, "list telemetry scope rules of roles on datasource")
}

// AllForRoles implements biz.ScopeRuleRepo.
func (r *scopeRuleRepo) AllForRoles(ctx context.Context, roleIDs []string) ([]*biz.ScopeRule, error) {
	if len(roleIDs) == 0 {
		return []*biz.ScopeRule{}, nil
	}
	return r.query(ctx, dbx.Where().Alive().Raw("enabled").UUIDs("role_id", roleIDs), "list telemetry scope rules of roles")
}

// Get implements biz.ScopeRuleRepo.
func (r *scopeRuleRepo) Get(ctx context.Context, id string) (*biz.ScopeRule, error) {
	rule, err := scanScopeRule(r.data.Pool.QueryRow(ctx,
		"SELECT "+scopeRuleColumns+" FROM telemetry_scope_rule WHERE id = $1 AND delete_time IS NULL", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrNotFound, "get telemetry scope rule")
	}
	return rule, nil
}

// Create implements biz.ScopeRuleRepo.
func (r *scopeRuleRepo) Create(ctx context.Context, rule *biz.ScopeRule, userID string) error {
	_, err := r.data.Pool.Exec(ctx,
		`INSERT INTO telemetry_scope_rule (id, role_id, datasource_id, conditions, description, enabled, create_user, update_user)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $7)`,
		rule.ID, rule.RoleID, dbx.NilIfEmpty(rule.DatasourceID), dbx.JSON[[]tc.Cond]{V: nonNilConds(rule.Conditions)},
		rule.Description, rule.Enabled, dbx.NilIfEmpty(userID))
	if err != nil {
		return fmt.Errorf("insert telemetry scope rule: %w", err)
	}
	return nil
}

// nonNilConds nil 切片会编码成 JSON null（撞 jsonb_typeof = 'array' 的检查约束），统一落空数组。
func nonNilConds(conds []tc.Cond) []tc.Cond {
	if conds == nil {
		return []tc.Cond{}
	}
	return conds
}

// Update implements biz.ScopeRuleRepo。rule.Version 须与库里的一致（乐观锁）。
func (r *scopeRuleRepo) Update(ctx context.Context, rule *biz.ScopeRule, userID string) error {
	tag, err := r.data.Pool.Exec(ctx,
		`UPDATE telemetry_scope_rule SET role_id = $3, datasource_id = $4, conditions = $5, description = $6, enabled = $7,
		   version = version + 1, update_time = now(), update_user = $8
		 WHERE id = $1 AND version = $2::int AND delete_time IS NULL`,
		rule.ID, rule.Version, rule.RoleID, dbx.NilIfEmpty(rule.DatasourceID), dbx.JSON[[]tc.Cond]{V: nonNilConds(rule.Conditions)},
		rule.Description, rule.Enabled, dbx.NilIfEmpty(userID))
	if err != nil {
		return fmt.Errorf("update telemetry scope rule: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return dbx.MissingOrConflict(ctx, r.data.Pool, "telemetry_scope_rule", rule.ID, biz.ErrNotFound, biz.ErrVersionConflict)
	}
	return nil
}

// softDelete 软删一行（未删除的才算命中）；没有命中返回 biz.ErrNotFound。table 是代码内常量。
func softDelete(ctx context.Context, data *basedata.Data, table, id, userID string) error {
	tag, err := data.Pool.Exec(ctx,
		"UPDATE "+table+" SET delete_time = now(), delete_user = $2, version = version + 1 WHERE id = $1 AND delete_time IS NULL",
		id, dbx.NilIfEmpty(userID))
	if err != nil {
		return fmt.Errorf("delete %s: %w", table, err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrNotFound
	}
	return nil
}

// Delete implements biz.ScopeRuleRepo.
func (r *scopeRuleRepo) Delete(ctx context.Context, id, userID string) error {
	return softDelete(ctx, r.data, "telemetry_scope_rule", id, userID)
}
