package data

import (
	"context"
	"fmt"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"

	"github.com/jackc/pgx/v5"
)

// maskRuleRepo 读脱敏规则（缓存在 biz.MaskCache，这里每次都查库）。
type maskRuleRepo struct {
	data *Data
}

var _ biz.MaskRuleRepo = (*maskRuleRepo)(nil)

// NewMaskRuleRepo new a maskRuleRepo.
func NewMaskRuleRepo(d *Data) *maskRuleRepo { return &maskRuleRepo{data: d} }

// ListEnabled implements biz.MaskRuleRepo：启用的规则，内置在前，其余按创建时间——这就是应用顺序。
// 上限取 2 倍的规则数上限：保存时已限到 tc.MaxMaskRules，这里只防表被绕过接口写爆。
func (r *maskRuleRepo) ListEnabled(ctx context.Context) ([]tc.MaskRule, error) {
	rows, err := r.data.Pool.Query(ctx, `
SELECT id::text, name, pattern, mode, keep_head, keep_tail, datasource_ids::text[], fields, enabled
FROM telemetry_mask_rule
WHERE enabled
ORDER BY builtin DESC, create_time, id
LIMIT $1`, 2*tc.MaxMaskRules)
	if err != nil {
		return nil, fmt.Errorf("list telemetry mask rules: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (tc.MaskRule, error) {
		var m tc.MaskRule
		err := row.Scan(&m.ID, &m.Name, &m.Pattern, &m.Mode, &m.KeepHead, &m.KeepTail, &m.DatasourceIDs, &m.Fields, &m.Enabled)
		return m, err
	})
	if err != nil {
		return nil, fmt.Errorf("scan telemetry mask rules: %w", err)
	}
	return out, nil
}
