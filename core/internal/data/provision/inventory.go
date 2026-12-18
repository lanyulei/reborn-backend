package data

import (
	"context"
	"errors"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/jackc/pgx/v5"
)

var _ biz.AccountInventoryRepo = (*accountRepo)(nil)

// MarkDirty implements biz.AccountInventoryRepo.
func (r *accountRepo) MarkDirty(ctx context.Context, tx txrun.Tx, accountID string) error {
	if _, err := tx.Exec(ctx,
		`UPDATE provision_account SET inventory_dirty_time = now()
		  WHERE id = $1 AND delete_time IS NULL AND cmdb_source_id IS NULL AND inventory_dirty_time IS NULL`, accountID); err != nil {
		return fmt.Errorf("mark provision account inventory dirty: %w", err)
	}
	return nil
}

// ClaimDirty implements biz.AccountInventoryRepo。走部分索引 idx_provision_account_inventory_dirty。
// 之后关联了云采集源的账号不再领取（它的标记留着无害：解除关联后会被重新领取）。
func (r *accountRepo) ClaimDirty(ctx context.Context, tx txrun.Tx, exclude []string) (*biz.Account, error) {
	item, err := scanAccount(tx.QueryRow(ctx,
		"SELECT "+accountColumns+` FROM provision_account
		  WHERE inventory_dirty_time IS NOT NULL AND delete_time IS NULL AND cmdb_source_id IS NULL
		    AND id <> ALL($1::uuid[])
		  ORDER BY inventory_dirty_time, id LIMIT 1 FOR UPDATE SKIP LOCKED`, uuids(exclude)).Scan)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("claim provision account for inventory: %w", err)
	}
	return item, nil
}

// InventoryDone implements biz.AccountInventoryRepo。不动 version：这不是人对账号的编辑。
func (r *accountRepo) InventoryDone(ctx context.Context, tx txrun.Tx, accountID, sourceID string) error {
	if _, err := tx.Exec(ctx,
		`UPDATE provision_account SET inventory_dirty_time = NULL, managed_source_id = $2::uuid WHERE id = $1`,
		accountID, sourceID); err != nil {
		return fmt.Errorf("finish provision account inventory: %w", err)
	}
	return nil
}

// ClaimOrphanScan implements biz.AccountInventoryRepo。走部分索引 idx_provision_account_orphan_scan；领取与推进
// 扫描时间是一条语句（子查询里行锁、跳过被锁的），两个实例不会领到同一个账号。
func (r *accountRepo) ClaimOrphanScan(ctx context.Context, tx txrun.Tx, interval time.Duration) (*biz.Account, error) {
	item, err := scanAccount(tx.QueryRow(ctx,
		`UPDATE provision_account SET orphan_scan_time = now()
		  WHERE id = (SELECT id FROM provision_account
		               WHERE delete_time IS NULL AND cmdb_source_id IS NOT NULL
		                 AND COALESCE(orphan_scan_time, create_time) < now() - make_interval(secs => $1::float8)
		               ORDER BY COALESCE(orphan_scan_time, create_time), id LIMIT 1 FOR UPDATE SKIP LOCKED)
		 RETURNING `+accountColumns, interval.Seconds()).Scan)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("claim provision account for orphan scan: %w", err)
	}
	return item, nil
}

// Resources implements biz.AccountInventoryRepo。键集分页（栈、地址即 provision_stack_resource 的主键）。
func (r *accountRepo) Resources(ctx context.Context, accountID string, types []string, afterStack, afterAddress string, limit int) ([]biz.AccountResource, error) {
	if afterStack == "" {
		afterStack = "00000000-0000-0000-0000-000000000000"
	}
	rows, err := queryer(ctx, r.data).Query(ctx,
		`SELECT sr.stack_id::text, s.name, s.region, sr.address, sr.type, sr.external_id
		   FROM provision_stack_resource sr
		   JOIN provision_stack s ON s.id = sr.stack_id
		  WHERE s.account_id = $1 AND s.delete_time IS NULL AND sr.external_id <> '' AND sr.type = ANY($2::text[])
		    AND (sr.stack_id, sr.address) > ($3::uuid, $4::text)
		  ORDER BY sr.stack_id, sr.address LIMIT $5`, accountID, types, afterStack, afterAddress, limit)
	if err != nil {
		return nil, fmt.Errorf("list provision account resources: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (biz.AccountResource, error) {
		var a biz.AccountResource
		return a, row.Scan(&a.StackID, &a.StackName, &a.Region, &a.Address, &a.Type, &a.ExternalID)
	})
	if err != nil {
		return nil, fmt.Errorf("scan provision account resource: %w", err)
	}
	return out, nil
}

// Owned implements biz.AccountInventoryRepo。走 idx_provision_stack_resource_external。
func (r *accountRepo) Owned(ctx context.Context, accountID string, externalIDs []string) (map[string]struct{}, error) {
	out := make(map[string]struct{}, len(externalIDs))
	if len(externalIDs) == 0 {
		return out, nil
	}
	rows, err := queryer(ctx, r.data).Query(ctx,
		`SELECT DISTINCT sr.external_id
		   FROM provision_stack_resource sr
		   JOIN provision_stack s ON s.id = sr.stack_id
		  WHERE sr.external_id = ANY($2::text[]) AND s.account_id = $1 AND s.delete_time IS NULL`, accountID, externalIDs)
	if err != nil {
		return nil, fmt.Errorf("list owned provision resources: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("scan owned provision resource: %w", err)
	}
	for _, id := range ids {
		out[id] = struct{}{}
	}
	return out, nil
}

// orphanStacksMax 一次清理至多回看的栈数（有待处理的标签孤儿项的栈；一个账号下通常寥寥无几）。
const orphanStacksMax = 500

// OrphanStacks implements biz.AccountInventoryRepo。走部分唯一索引 uk_provision_drift_open（只含待处理的行）。
func (r *accountRepo) OrphanStacks(ctx context.Context, accountID string) ([]string, error) {
	rows, err := queryer(ctx, r.data).Query(ctx,
		`SELECT s.id::text FROM provision_stack s
		  WHERE s.account_id = $1 AND s.delete_time IS NULL
		    AND EXISTS (SELECT 1 FROM provision_drift d
		                 WHERE d.stack_id = s.id AND d.status = $2 AND d.kind = $3 AND d.source = $4)
		  ORDER BY s.id LIMIT $5`, accountID, pc.DriftOpen, pc.DriftOrphan, pc.DriftFromCMDB, orphanStacksMax)
	if err != nil {
		return nil, fmt.Errorf("list provision stacks with tag orphans: %w", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("scan provision stack with tag orphans: %w", err)
	}
	return out, nil
}
