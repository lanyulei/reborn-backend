package data

import (
	"context"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/provisioncontract"

	"github.com/jackc/pgx/v5"
)

var _ biz.ExternalIndex = (*ciRepo)(nil)

// ByExternalIDs implements biz.ExternalIndex（索引 idx_cmdb_ci_external_id，迁移 0163）。
func (r *ciRepo) ByExternalIDs(ctx context.Context, ids []string) ([]biz.ExternalCI, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	rows, err := r.data.Pool.Query(ctx,
		`SELECT c.id::text, c.model_code, c.env, c.owner, c.tags, c.external_id FROM cmdb_ci c
		 WHERE c.external_id = ANY($1::text[]) AND c.external_id <> '' AND c.delete_time IS NULL
		 ORDER BY c.external_id, c.create_time, c.id`, ids)
	if err != nil {
		return nil, fmt.Errorf("list cis by external id: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (biz.ExternalCI, error) {
		var c biz.ExternalCI
		return c, row.Scan(&c.ID, &c.ModelCode, &c.Env, &c.Owner, &c.Tags, &c.ExternalID)
	})
	if err != nil {
		return nil, fmt.Errorf("scan ci by external id: %w", err)
	}
	return out, nil
}

var _ biz.CloudAssetIndex = (*ciRepo)(nil)

// cloudAssetFreshDays 属性多久没同步过就不再当作「够新」（采集源停了以后，状态不再可信）。
const cloudAssetFreshDays = 3

// ListCloudAssets implements biz.CloudAssetIndex（主键游标；每页走主键顺序扫描，模型过滤在行上做）。
func (r *ciRepo) ListCloudAssets(ctx context.Context, models []string, afterID string, limit int) ([]biz.CloudAsset, error) {
	if len(models) == 0 || limit <= 0 {
		return nil, nil
	}
	rows, err := r.data.Pool.Query(ctx,
		`SELECT c.id::text, c.model_code, c.name, c.external_id, c.env, c.owner,
		        COALESCE(c.attrs->>'provider', ''), COALESCE(c.attrs->>'region', ''),
		        COALESCE(CASE WHEN c.attrs ? 'power_state' THEN c.attrs->>'power_state' ELSE c.attrs->>'run_state' END, ''),
		        COALESCE(c.attrs->>'charge_type', ''), COALESCE(c.attrs->>'expire_at', ''),
		        (c.source <> 'manual' AND NOT c.stale AND c.last_synced_at IS NOT NULL
		         AND c.last_synced_at > now() - make_interval(days => $4::int)),
		        COALESCE(c.attrs->>'private_ip', ''), COALESCE(c.attrs->>'public_ip', '')
		 FROM cmdb_ci c
		 WHERE c.model_code = ANY($1::text[]) AND c.delete_time IS NULL AND c.status <> $5
		   AND ($2::text = '' OR c.id > NULLIF($2::text, '')::uuid)
		 ORDER BY c.id LIMIT $3`, models, afterID, limit, cloudAssetFreshDays, biz.CIStatusRetired)
	if err != nil {
		return nil, fmt.Errorf("list cloud assets: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (biz.CloudAsset, error) {
		var a biz.CloudAsset
		return a, row.Scan(&a.ID, &a.ModelCode, &a.Name, &a.ExternalID, &a.Env, &a.Owner, &a.Provider, &a.Region, &a.State,
			&a.ChargeType, &a.ExpireAt, &a.Synced, &a.PrivateIP, &a.PublicIP)
	})
	if err != nil {
		return nil, fmt.Errorf("scan cloud asset: %w", err)
	}
	return out, nil
}

var _ biz.StackTagIndex = (*ciRepo)(nil)

// stackTagExpr 资源上栈标签的取值表达式：键是契约常量（不是外部输入），写成字面量才能用上表达式索引
// idx_cmdb_ci_stack_tag（迁移 0197，表达式须与这里逐字一致）。
const stackTagExpr = `(c.attrs -> '` + cmdbcontract.AttrCloudTags + `' ->> '` + provisioncontract.TagStack + `')`

// ListStackTagged implements biz.StackTagIndex.
func (r *ciRepo) ListStackTagged(ctx context.Context, source, afterID string, limit int) ([]biz.TaggedCI, error) {
	if source == "" || limit <= 0 {
		return nil, nil
	}
	rows, err := r.data.Pool.Query(ctx,
		`SELECT c.id::text, c.model_code, c.name, c.external_id, `+stackTagExpr+`
		   FROM cmdb_ci c
		  WHERE `+stackTagExpr+` IS NOT NULL AND c.source = $1 AND c.delete_time IS NULL AND c.status <> $4
		    AND c.external_id <> '' AND ($2::text = '' OR c.id > NULLIF($2::text, '')::uuid)
		  ORDER BY c.id LIMIT $3`, source, afterID, limit, biz.CIStatusRetired)
	if err != nil {
		return nil, fmt.Errorf("list stack-tagged cis: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (biz.TaggedCI, error) {
		var c biz.TaggedCI
		return c, row.Scan(&c.ID, &c.ModelCode, &c.Name, &c.ExternalID, &c.StackID)
	})
	if err != nil {
		return nil, fmt.Errorf("scan stack-tagged ci: %w", err)
	}
	return out, nil
}
