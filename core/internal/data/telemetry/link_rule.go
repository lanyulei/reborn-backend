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
	linkRuleColumns = `id::text, name, signal, priority, match, datasource_id::text, field_map, enabled, version,
	create_time, update_time, COALESCE(update_user::text, '')`
	// maxLinkRules 一次读出的关联规则上限。
	maxLinkRules = 1000
)

func scanLinkRule(scan func(dest ...any) error) (*biz.LinkRule, error) {
	var r biz.LinkRule
	var match dbx.JSON[[]tc.LinkMatch]
	var fieldMap dbx.JSON[map[string]string]
	if err := scan(&r.ID, &r.Name, &r.Signal, &r.Priority, &match, &r.DatasourceID, &fieldMap, &r.Enabled, &r.Version,
		&r.CreateTime, &r.UpdateTime, &r.UpdateUser); err != nil {
		return nil, err
	}
	r.Match, r.FieldMap = match.V, fieldMap.V
	if r.Match == nil {
		r.Match = []tc.LinkMatch{}
	}
	if r.FieldMap == nil {
		r.FieldMap = map[string]string{}
	}
	return &r, nil
}

// linkRuleRepo implements biz.LinkRuleRepo（表 telemetry_link_rule）。
type linkRuleRepo struct {
	data *basedata.Data
}

// NewLinkRuleRepo new a linkRuleRepo.
func NewLinkRuleRepo(data *basedata.Data) *linkRuleRepo { return &linkRuleRepo{data: data} }

// List implements biz.LinkRuleRepo：ORDER BY priority DESC, create_time, id（即匹配顺序）。
func (r *linkRuleRepo) List(ctx context.Context, signal int32) ([]*biz.LinkRule, error) {
	rows, err := r.data.Pool.Query(ctx, "SELECT "+linkRuleColumns+` FROM telemetry_link_rule
		 WHERE delete_time IS NULL AND ($1::int = 0 OR signal = $1::int) ORDER BY priority DESC, create_time, id LIMIT $2`,
		signal, maxLinkRules)
	if err != nil {
		return nil, fmt.Errorf("list telemetry link rules: %w", err)
	}
	defer rows.Close()
	items := make([]*biz.LinkRule, 0, 16)
	for rows.Next() {
		rule, err := scanLinkRule(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan telemetry link rule: %w", err)
		}
		items = append(items, rule)
	}
	return items, rows.Err()
}

// Get implements biz.LinkRuleRepo.
func (r *linkRuleRepo) Get(ctx context.Context, id string) (*biz.LinkRule, error) {
	rule, err := scanLinkRule(r.data.Pool.QueryRow(ctx,
		"SELECT "+linkRuleColumns+" FROM telemetry_link_rule WHERE id = $1 AND delete_time IS NULL", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrNotFound, "get telemetry link rule")
	}
	return rule, nil
}

func linkRuleWriteErr(err error, what string) error {
	if dbx.IsUniqueViolation(err, "uk_telemetry_link_rule_name") {
		return biz.ErrNameExists
	}
	return fmt.Errorf("%s telemetry link rule: %w", what, err)
}

// linkRuleJSON 两个 jsonb 列的实参：nil 落空数组 / 空对象（撞 jsonb_typeof 的检查约束）。
func linkRuleJSON(rule *biz.LinkRule) (dbx.JSON[[]tc.LinkMatch], dbx.JSON[map[string]string]) {
	match, fieldMap := rule.Match, rule.FieldMap
	if match == nil {
		match = []tc.LinkMatch{}
	}
	if fieldMap == nil {
		fieldMap = map[string]string{}
	}
	return dbx.JSON[[]tc.LinkMatch]{V: match}, dbx.JSON[map[string]string]{V: fieldMap}
}

// Create implements biz.LinkRuleRepo.
func (r *linkRuleRepo) Create(ctx context.Context, rule *biz.LinkRule, userID string) error {
	match, fieldMap := linkRuleJSON(rule)
	_, err := r.data.Pool.Exec(ctx,
		`INSERT INTO telemetry_link_rule (id, name, signal, priority, match, datasource_id, field_map, enabled, create_user, update_user)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $9)`,
		rule.ID, rule.Name, rule.Signal, rule.Priority, match, rule.DatasourceID, fieldMap, rule.Enabled, dbx.NilIfEmpty(userID))
	if err != nil {
		return linkRuleWriteErr(err, "insert")
	}
	return nil
}

// Update implements biz.LinkRuleRepo。rule.Version 须与库里的一致（乐观锁）。
func (r *linkRuleRepo) Update(ctx context.Context, rule *biz.LinkRule, userID string) error {
	match, fieldMap := linkRuleJSON(rule)
	tag, err := r.data.Pool.Exec(ctx,
		`UPDATE telemetry_link_rule SET name = $3, signal = $4, priority = $5, match = $6, datasource_id = $7, field_map = $8,
		   enabled = $9, version = version + 1, update_time = now(), update_user = $10
		 WHERE id = $1 AND version = $2::int AND delete_time IS NULL`,
		rule.ID, rule.Version, rule.Name, rule.Signal, rule.Priority, match, rule.DatasourceID, fieldMap, rule.Enabled, dbx.NilIfEmpty(userID))
	if err != nil {
		return linkRuleWriteErr(err, "update")
	}
	if tag.RowsAffected() == 0 {
		return dbx.MissingOrConflict(ctx, r.data.Pool, "telemetry_link_rule", rule.ID, biz.ErrNotFound, biz.ErrVersionConflict)
	}
	return nil
}

// Delete implements biz.LinkRuleRepo.
func (r *linkRuleRepo) Delete(ctx context.Context, id, userID string) error {
	return softDelete(ctx, r.data, "telemetry_link_rule", id, userID)
}
