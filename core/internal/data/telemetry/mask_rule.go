package data

import (
	"context"
	"errors"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
)

const maskRuleColumns = `id::text, name, pattern, mode, keep_head, keep_tail, datasource_ids::text[], fields, enabled, builtin, version,
	create_time, update_time, COALESCE(update_user::text, '')`

func scanMaskRule(scan func(dest ...any) error) (*biz.MaskRule, error) {
	var r biz.MaskRule
	if err := scan(&r.ID, &r.Name, &r.Pattern, &r.Mode, &r.KeepHead, &r.KeepTail, &r.DatasourceIDs, &r.Fields, &r.Enabled, &r.Builtin,
		&r.Version, &r.CreateTime, &r.UpdateTime, &r.UpdateUser); err != nil {
		return nil, err
	}
	r.DatasourceIDs, r.Fields = dbx.TextArray(r.DatasourceIDs), dbx.TextArray(r.Fields)
	return &r, nil
}

// maskRuleRepo implements biz.MaskRuleRepo（表 telemetry_mask_rule）。
type maskRuleRepo struct {
	data *basedata.Data
}

// NewMaskRuleRepo new a maskRuleRepo.
func NewMaskRuleRepo(data *basedata.Data) *maskRuleRepo { return &maskRuleRepo{data: data} }

// List implements biz.MaskRuleRepo：ORDER BY builtin DESC, create_time, id（与数据面的应用顺序一致）。
func (r *maskRuleRepo) List(ctx context.Context) ([]*biz.MaskRule, error) {
	rows, err := r.data.Pool.Query(ctx, "SELECT "+maskRuleColumns+" FROM telemetry_mask_rule ORDER BY builtin DESC, create_time, id")
	if err != nil {
		return nil, fmt.Errorf("list telemetry mask rules: %w", err)
	}
	defer rows.Close()
	items := make([]*biz.MaskRule, 0, 16)
	for rows.Next() {
		rule, err := scanMaskRule(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan telemetry mask rule: %w", err)
		}
		items = append(items, rule)
	}
	return items, rows.Err()
}

// Count implements biz.MaskRuleRepo.
func (r *maskRuleRepo) Count(ctx context.Context) (int64, error) {
	var n int64
	if err := r.data.Pool.QueryRow(ctx, "SELECT count(*) FROM telemetry_mask_rule").Scan(&n); err != nil {
		return 0, fmt.Errorf("count telemetry mask rules: %w", err)
	}
	return n, nil
}

// Get implements biz.MaskRuleRepo.
func (r *maskRuleRepo) Get(ctx context.Context, id string) (*biz.MaskRule, error) {
	rule, err := scanMaskRule(r.data.Pool.QueryRow(ctx, "SELECT "+maskRuleColumns+" FROM telemetry_mask_rule WHERE id = $1", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrNotFound, "get telemetry mask rule")
	}
	return rule, nil
}

func maskRuleWriteErr(err error, what string) error {
	if dbx.IsUniqueViolation(err, "uk_telemetry_mask_rule_name") {
		return biz.ErrNameExists
	}
	return fmt.Errorf("%s telemetry mask rule: %w", what, err)
}

// Create implements biz.MaskRuleRepo.
func (r *maskRuleRepo) Create(ctx context.Context, rule *biz.MaskRule, userID string) error {
	_, err := r.data.Pool.Exec(ctx,
		`INSERT INTO telemetry_mask_rule (id, name, pattern, mode, keep_head, keep_tail, datasource_ids, fields, enabled, builtin,
		   create_user, update_user)
		 VALUES ($1, $2, $3, $4, $5, $6, $7::uuid[], $8, $9, $10, $11, $11)`,
		rule.ID, rule.Name, rule.Pattern, rule.Mode, rule.KeepHead, rule.KeepTail, dbx.TextArray(rule.DatasourceIDs), dbx.TextArray(rule.Fields),
		rule.Enabled, rule.Builtin, dbx.NilIfEmpty(userID))
	if err != nil {
		return maskRuleWriteErr(err, "insert")
	}
	return nil
}

// Update implements biz.MaskRuleRepo。builtin 不可改rule.Version 须与库里的一致（乐观锁）。
// 这张表没有软删列，所以没命中时自己区分「不存在」与「版本不一致」。
func (r *maskRuleRepo) Update(ctx context.Context, rule *biz.MaskRule, userID string) error {
	tag, err := r.data.Pool.Exec(ctx,
		`UPDATE telemetry_mask_rule SET name = $3, pattern = $4, mode = $5, keep_head = $6, keep_tail = $7,
		   datasource_ids = $8::uuid[], fields = $9, enabled = $10, version = version + 1, update_time = now(), update_user = $11
		 WHERE id = $1 AND version = $2::int`,
		rule.ID, rule.Version, rule.Name, rule.Pattern, rule.Mode, rule.KeepHead, rule.KeepTail,
		dbx.TextArray(rule.DatasourceIDs), dbx.TextArray(rule.Fields), rule.Enabled, dbx.NilIfEmpty(userID))
	if err != nil {
		return maskRuleWriteErr(err, "update")
	}
	if tag.RowsAffected() > 0 {
		return nil
	}
	var exists bool
	err = r.data.Pool.QueryRow(ctx, "SELECT true FROM telemetry_mask_rule WHERE id = $1", rule.ID).Scan(&exists)
	if errors.Is(err, pgx.ErrNoRows) {
		return biz.ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("check telemetry mask rule exists: %w", err)
	}
	return biz.ErrVersionConflict
}

// Delete implements biz.MaskRuleRepo。内置规则在语句里再拦一道：用例已经判过，这里防的是判定与删除之间的并发改动
// 以外的任何绕过。
func (r *maskRuleRepo) Delete(ctx context.Context, id string) error {
	tag, err := r.data.Pool.Exec(ctx, "DELETE FROM telemetry_mask_rule WHERE id = $1 AND NOT builtin", id)
	if err != nil {
		return fmt.Errorf("delete telemetry mask rule: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrNotFound
	}
	return nil
}
