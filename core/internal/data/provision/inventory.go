package data

import (
	"context"
	"errors"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/jackc/pgx/v5"
)

var _ biz.AccountInventoryRepo = (*accountRepo)(nil)

// MarkDirty implements biz.AccountInventoryRepo。无条件刷新标记（不带 inventory_dirty_time IS NULL）：带着那个条件时，
// 登记兜底循环已经读完清单、尚未清掉标记的那段时间里，本语句在自己的快照上看到「已有标记」而零行更新，循环随后把
// 标记清掉，这次执行的变化就再没人写进资源管理。时间取事务开始时刻 now()：不同事务的取值不同，足以让
// InventoryDone 认出「领取之后又被标脏」。账号行被登记兜底循环锁着时在这里等它提交（见 biz 的接口注释）。
func (r *accountRepo) MarkDirty(ctx context.Context, tx txrun.Tx, accountID string) error {
	if _, err := tx.Exec(ctx,
		`UPDATE provision_account SET inventory_dirty_time = now()
		  WHERE id = $1 AND delete_time IS NULL AND cmdb_source_id IS NULL`, accountID); err != nil {
		return fmt.Errorf("mark provision account inventory dirty: %w", err)
	}
	return nil
}

// ClaimDirty implements biz.AccountInventoryRepo。走部分索引 idx_provision_account_inventory_dirty。
// 之后关联了云采集源的账号不再领取（它的标记留着无害：解除关联后会被重新领取）。
func (r *accountRepo) ClaimDirty(ctx context.Context, tx txrun.Tx, exclude []string) (*biz.DirtyAccount, error) {
	var dirty time.Time
	row := tx.QueryRow(ctx,
		"SELECT "+accountColumns+`, inventory_dirty_time FROM provision_account
		  WHERE inventory_dirty_time IS NOT NULL AND delete_time IS NULL AND cmdb_source_id IS NULL
		    AND id <> ALL($1::uuid[])
		  ORDER BY inventory_dirty_time, id LIMIT 1 FOR UPDATE SKIP LOCKED`, uuids(exclude))
	item, err := scanAccount(func(dest ...any) error { return row.Scan(append(dest, &dirty)...) })
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("claim provision account for inventory: %w", err)
	}
	return &biz.DirtyAccount{Account: item, DirtyTime: dirty}, nil
}

// InventoryDone implements biz.AccountInventoryRepo。不动 version：这不是人对账号的编辑。标记只在仍等于领取时
// 读到的值时清掉（timestamptz 的微秒精度经 pgx 往返不丢，可以直接比较）。
func (r *accountRepo) InventoryDone(ctx context.Context, tx txrun.Tx, accountID, sourceID string, claimed time.Time) (bool, error) {
	var cleared bool
	err := tx.QueryRow(ctx,
		`UPDATE provision_account
		    SET managed_source_id = COALESCE($2::uuid, managed_source_id),
		        inventory_dirty_time = CASE WHEN inventory_dirty_time = $3 THEN NULL ELSE inventory_dirty_time END
		  WHERE id = $1
		 RETURNING inventory_dirty_time IS NULL`,
		accountID, dbx.NilIfEmpty(sourceID), claimed).Scan(&cleared)
	if err != nil {
		return false, fmt.Errorf("finish provision account inventory: %w", err)
	}
	return cleared, nil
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
