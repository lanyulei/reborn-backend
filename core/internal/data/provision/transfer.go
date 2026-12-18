package data

import (
	"context"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/jackc/pgx/v5"
)

var _ biz.TransferRepo = (*transferRepo)(nil)

// transferColumns 迁移的列序（x = provision_transfer，src / dst = 源栈与目标栈）。
const transferColumns = `x.id::text, x.source_stack_id::text, x.target_stack_id::text, src.name, dst.name, x.status, x.step,
	x.items, x.import_op_ids, x.forget_op_ids, COALESCE(x.current_plan_id::text, ''), COALESCE(x.current_run_id::text, ''),
	x.fail_reason, x.create_user::text, x.create_time, x.update_time, x.done_time,
	COALESCE(src.project_id::text, ''), COALESCE(dst.project_id::text, '')`

func scanTransfer(scan func(dest ...any) error) (*biz.Transfer, error) {
	var (
		t                biz.Transfer
		items            dbx.JSON[[]biz.TransferItem]
		imports, forgets dbx.JSON[[]string]
	)
	if err := scan(&t.ID, &t.SourceStackID, &t.TargetStackID, &t.SourceName, &t.TargetName, &t.Status, &t.Step, &items, &imports,
		&forgets, &t.CurrentPlanID, &t.CurrentRunID, &t.FailReason, &t.CreateUser, &t.CreateTime, &t.UpdateTime, &t.DoneTime,
		&t.SourceProjectID, &t.TargetProjectID); err != nil {
		return nil, err
	}
	t.Items, t.ImportOpIDs, t.ForgetOpIDs = items.V, imports.V, forgets.V
	return &t, nil
}

type transferRepo struct {
	data *basedata.Data
}

// NewTransferRepo new a transferRepo.
func NewTransferRepo(data *basedata.Data) *transferRepo { return &transferRepo{data: data} }

// Get implements biz.TransferRepo。
func (r *transferRepo) Get(ctx context.Context, id string) (*biz.Transfer, error) {
	item, err := scanTransfer(queryer(ctx, r.data).QueryRow(ctx,
		`SELECT `+transferColumns+` FROM provision_transfer x
		  JOIN provision_stack src ON src.id = x.source_stack_id
		  JOIN provision_stack dst ON dst.id = x.target_stack_id
		 WHERE x.id = $1`, id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrNotFound, "get provision transfer")
	}
	return item, nil
}

// List implements biz.TransferRepo。只列源栈或目标栈可见的（没有归属项目的栈恒可见）。
func (r *transferRepo) List(ctx context.Context, f biz.TransferFilter) ([]*biz.Transfer, error) {
	cond := dbx.Where()
	if f.StackID != "" {
		cond.And("(x.source_stack_id = ? OR x.target_stack_id = ?)", f.StackID, f.StackID)
	}
	if f.Active {
		// 进行中的（与部分唯一索引 uk_provision_transfer_source / _target 的谓词一致）。
		cond.And("x.status IN (?, ?)", biz.TransferImporting, biz.TransferForgetting)
	}
	if f.Visibility.Projects != nil {
		// 源栈或目标栈有一个可见即可见（没有归属项目的栈恒可见）。
		cond.And("(src.project_id IS NULL OR dst.project_id IS NULL OR src.project_id = ANY(?::uuid[]) OR dst.project_id = ANY(?::uuid[]))",
			uuids(f.Visibility.Projects), uuids(f.Visibility.Projects))
	}
	limit := f.Limit
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	where, args := cond.Build()
	rows, err := queryer(ctx, r.data).Query(ctx,
		`SELECT `+transferColumns+` FROM provision_transfer x
		  JOIN provision_stack src ON src.id = x.source_stack_id
		  JOIN provision_stack dst ON dst.id = x.target_stack_id
		 WHERE `+where+fmt.Sprintf(" ORDER BY x.create_time DESC, x.id DESC LIMIT %d", limit), args...)
	if err != nil {
		return nil, fmt.Errorf("list provision transfers: %w", err)
	}
	defer rows.Close()
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (*biz.Transfer, error) { return scanTransfer(row.Scan) })
}

// Create implements biz.TransferRepo。源栈或目标栈已在未结束的迁移里（部分唯一索引）按「栈忙」返回。
func (r *transferRepo) Create(ctx context.Context, tx txrun.Tx, t *biz.Transfer) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO provision_transfer (id, source_stack_id, target_stack_id, status, step, items, import_op_ids, forget_op_ids,
		   current_plan_id, current_run_id, fail_reason, create_user)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NULLIF($9, '')::uuid, NULLIF($10, '')::uuid, $11, $12)`,
		t.ID, t.SourceStackID, t.TargetStackID, t.Status, t.Step,
		dbx.JSON[[]biz.TransferItem]{V: t.Items}, dbx.JSON[[]string]{V: ids(t.ImportOpIDs)}, dbx.JSON[[]string]{V: ids(t.ForgetOpIDs)},
		t.CurrentPlanID, t.CurrentRunID, t.FailReason, t.CreateUser)
	if dbx.IsUniqueViolation(err, "uk_provision_transfer_source") || dbx.IsUniqueViolation(err, "uk_provision_transfer_target") {
		return biz.Busy("the source or the target stack already takes part in an unfinished transfer")
	}
	if err != nil {
		return fmt.Errorf("insert provision transfer: %w", err)
	}
	return nil
}

// Update implements biz.TransferRepo。
func (r *transferRepo) Update(ctx context.Context, tx txrun.Tx, t *biz.Transfer) error {
	n, err := tx.Exec(ctx,
		`UPDATE provision_transfer SET status = $2, step = $3, import_op_ids = $4, forget_op_ids = $5,
		   current_plan_id = NULLIF($6, '')::uuid, current_run_id = NULLIF($7, '')::uuid, fail_reason = $8,
		   update_time = now(), done_time = CASE WHEN $2 IN ('done', 'failed') THEN now() ELSE NULL END
		 WHERE id = $1`,
		t.ID, t.Status, t.Step, dbx.JSON[[]string]{V: ids(t.ImportOpIDs)}, dbx.JSON[[]string]{V: ids(t.ForgetOpIDs)},
		t.CurrentPlanID, t.CurrentRunID, t.FailReason)
	if err != nil {
		return fmt.Errorf("update provision transfer: %w", err)
	}
	if n != 1 {
		return biz.ErrNotFound
	}
	return nil
}

// ids nil 换成空切片（jsonb 列写 []）。
func ids(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}
