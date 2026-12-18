package data

import (
	"context"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/jackc/pgx/v5"
)

var _ biz.StateOpRepo = (*stateOpRepo)(nil)

// stateOpColumns 状态操作的列序（o = provision_state_op）。
const stateOpColumns = `o.id::text, o.stack_id::text, o.kind, o.address, o.resource_type, o.external_id, o.source, o.status,
	COALESCE(o.plan_id::text, ''), COALESCE(o.drift_id::text, ''), o.fail_reason, o.note, COALESCE(o.create_user::text, ''), o.create_time`

func scanStateOp(scan func(dest ...any) error) (*biz.StateOp, error) {
	var o biz.StateOp
	if err := scan(&o.ID, &o.StackID, &o.Kind, &o.Address, &o.ResourceType, &o.ExternalID, &o.Source, &o.Status, &o.PlanID,
		&o.DriftID, &o.FailReason, &o.Note, &o.CreateUser, &o.CreateTime); err != nil {
		return nil, err
	}
	return &o, nil
}

// stateOpListLimit 清单一页的缺省与上限条数。
const stateOpListLimit = 200

type stateOpRepo struct {
	data *basedata.Data
}

// NewStateOpRepo new a stateOpRepo.
func NewStateOpRepo(data *basedata.Data) *stateOpRepo { return &stateOpRepo{data: data} }

// Add implements biz.StateOpRepo。同一个地址已有一条待处理 / 已进计划的（部分唯一索引）按参数不合法返回。
func (r *stateOpRepo) Add(ctx context.Context, tx txrun.Tx, o *biz.StateOp, actor string) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO provision_state_op (id, stack_id, kind, address, resource_type, external_id, source, status, drift_id, note, create_user)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NULLIF($9, '')::uuid, $10, NULLIF($11, '')::uuid)`,
		o.ID, o.StackID, o.Kind, o.Address, o.ResourceType, o.ExternalID, o.Source, o.Status, o.DriftID, o.Note, actor)
	if dbx.IsUniqueViolation(err, "uk_provision_state_op_open") {
		return biz.Invalid("%s %s is already in the stack's state operations", o.Kind, o.Address)
	}
	if err != nil {
		return fmt.Errorf("insert provision state operation: %w", err)
	}
	return nil
}

// List implements biz.StateOpRepo。新的在前；limit 夹在 1 到 1000，0 取缺省。
func (r *stateOpRepo) List(ctx context.Context, stackID string, f biz.StateOpFilter) ([]*biz.StateOp, error) {
	cond := dbx.Where().And("o.stack_id = ?", stackID)
	if f.Open {
		// 未了结的：待处理、已进计划、失败（已取消与已完成的算了结）。
		cond.And("o.status NOT IN (?, ?)", pc.OpDone, pc.OpCancelled)
	}
	if f.PendingOnly {
		// 只要待处理的：还没进任何计划、下一次计划会带上的。
		cond.And("o.status = ?", pc.OpPending)
	}
	if f.Kind != "" {
		cond.And("o.kind = ?", f.Kind)
	}
	limit := f.Limit
	if limit <= 0 {
		limit = stateOpListLimit
	}
	limit = min(limit, 1000)
	where, args := cond.Build()
	rows, err := queryer(ctx, r.data).Query(ctx,
		"SELECT "+stateOpColumns+" FROM provision_state_op o WHERE "+where+
			fmt.Sprintf(" ORDER BY o.create_time DESC, o.id DESC LIMIT %d", limit), args...)
	if err != nil {
		return nil, fmt.Errorf("list provision state operations: %w", err)
	}
	defer rows.Close()
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (*biz.StateOp, error) { return scanStateOp(row.Scan) })
}

// Delete implements biz.StateOpRepo。只删未进计划的（已进计划、已完成的留作记录）；没删到按不存在返回。
func (r *stateOpRepo) Delete(ctx context.Context, tx txrun.Tx, stackID, id, _ string) error {
	n, err := tx.Exec(ctx,
		`DELETE FROM provision_state_op WHERE id = $1 AND stack_id = $2 AND status IN ($3, $4, $5)`,
		id, stackID, pc.OpPending, pc.OpFailed, pc.OpCancelled)
	if err != nil {
		return fmt.Errorf("delete provision state operation: %w", err)
	}
	if n != 1 {
		return biz.ErrNotFound
	}
	return nil
}

// MarkPlanned implements biz.StateOpRepo。
func (r *stateOpRepo) MarkPlanned(ctx context.Context, tx txrun.Tx, ids []string, planID string) (int, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	n, err := tx.Exec(ctx,
		`UPDATE provision_state_op SET status = $3, plan_id = $2::uuid, update_time = now()
		 WHERE id = ANY($1::uuid[]) AND status = $4`, uuids(ids), planID, pc.OpPlanned, pc.OpPending)
	if err != nil {
		return 0, fmt.Errorf("mark provision state operations planned: %w", err)
	}
	return int(n), nil
}

// MarkFailed implements biz.StateOpRepo。
func (r *stateOpRepo) MarkFailed(ctx context.Context, tx txrun.Tx, ids []string, reason string) (int, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	n, err := tx.Exec(ctx,
		`UPDATE provision_state_op SET status = $3, plan_id = NULL, fail_reason = $2, update_time = now()
		 WHERE id = ANY($1::uuid[]) AND status = $4`, uuids(ids), reason, pc.OpFailed, pc.OpPending)
	if err != nil {
		return 0, fmt.Errorf("mark provision state operations failed: %w", err)
	}
	return int(n), nil
}
