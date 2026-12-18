package data

import (
	"context"
	"errors"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/jackc/pgx/v5"
)

var (
	_ biz.StateRepo        = (*stateRepo)(nil)
	_ biz.PendingStateRepo = (*pendingStateRepo)(nil)
	_ biz.StateRestoreRepo = (*stateRestoreRepo)(nil)
)

type stateRepo struct {
	data *basedata.Data
}

// NewStateRepo new a stateRepo.
func NewStateRepo(data *basedata.Data) *stateRepo { return &stateRepo{data: data} }

// Outputs implements biz.StateRepo.
func (r *stateRepo) Outputs(ctx context.Context, stackID string) (int64, map[string]pc.StateOutput, error) {
	var (
		serial  int64
		outputs dbx.JSON[map[string]pc.StateOutput]
	)
	err := queryer(ctx, r.data).QueryRow(ctx,
		`SELECT v.serial, v.outputs
		   FROM provision_stack s JOIN provision_state_version v ON v.stack_id = s.id AND v.serial = s.state_serial
		  WHERE s.id = $1`, stackID).Scan(&serial, &outputs)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, map[string]pc.StateOutput{}, nil
	}
	if err != nil {
		return 0, nil, fmt.Errorf("get provision stack outputs: %w", err)
	}
	if outputs.V == nil {
		outputs.V = map[string]pc.StateOutput{}
	}
	return serial, outputs.V, nil
}

// ListVersions implements biz.StateRepo。只选元数据列：内容列 core 无权读取。
func (r *stateRepo) ListVersions(ctx context.Context, stackID string, page, pageSize int64) ([]*biz.StateVersion, int64, error) {
	items := make([]*biz.StateVersion, 0, pageSize)
	total, err := dbx.Page(ctx, queryer(ctx, r.data), dbx.PageQuery{
		Name: "provision state versions",
		Select: `id::text, serial, executor_serial, lineage, sha256::text, size, resource_count, COALESCE(run_id::text, ''),
			final, create_time`,
		From:  "provision_state_version",
		Where: dbx.Where().And("stack_id = ?", stackID),
		Sort:  dbx.Sort{"": "serial DESC"}, Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			var v biz.StateVersion
			if err := rows.Scan(&v.ID, &v.Serial, &v.ExecutorSerial, &v.Lineage, &v.SHA256, &v.Size, &v.ResourceCount,
				&v.RunID, &v.Final, &v.CreateTime); err != nil {
				return err
			}
			items = append(items, &v)
			return nil
		},
	})
	return items, total, err
}

// Version implements biz.StateRepo。只选元数据列。
func (r *stateRepo) Version(ctx context.Context, stackID string, serial int64) (*biz.StateVersion, error) {
	var v biz.StateVersion
	err := queryer(ctx, r.data).QueryRow(ctx,
		`SELECT id::text, serial, executor_serial, lineage, sha256::text, size, resource_count, COALESCE(run_id::text, ''),
		        final, create_time
		   FROM provision_state_version WHERE stack_id = $1 AND serial = $2`, stackID, serial,
	).Scan(&v.ID, &v.Serial, &v.ExecutorSerial, &v.Lineage, &v.SHA256, &v.Size, &v.ResourceCount, &v.RunID, &v.Final, &v.CreateTime)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, biz.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get provision state version: %w", err)
	}
	return &v, nil
}

// ListResources implements biz.StateRepo.
func (r *stateRepo) ListResources(ctx context.Context, stackID, keyword string, page, pageSize int64) ([]*biz.StackResource, int64, error) {
	items := make([]*biz.StackResource, 0, pageSize)
	total, err := dbx.Page(ctx, queryer(ctx, r.data), dbx.PageQuery{
		Name: "provision stack resources", Select: "address, type, provider, external_id, update_time, depends_on",
		From:  "provision_stack_resource",
		Where: dbx.Where().And("stack_id = ?", stackID).Keyword([]string{"address", "type", "external_id"}, keyword),
		Sort:  dbx.Sort{"": "address"}, Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			var res biz.StackResource
			if err := rows.Scan(&res.Address, &res.Type, &res.Provider, &res.ExternalID, &res.UpdateTime, &res.DependsOn); err != nil {
				return err
			}
			items = append(items, &res)
			return nil
		},
	})
	return items, total, err
}

// ExternalIDs implements biz.StateRepo.
func (r *stateRepo) ExternalIDs(ctx context.Context, stackID string, addresses []string) (map[string]string, error) {
	out := make(map[string]string, len(addresses))
	if len(addresses) == 0 {
		return out, nil
	}
	rows, err := queryer(ctx, r.data).Query(ctx,
		`SELECT address, external_id FROM provision_stack_resource WHERE stack_id = $1 AND address = ANY($2::text[])`,
		stackID, addresses)
	if err != nil {
		return nil, fmt.Errorf("list provision resource external ids: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var addr, id string
		if err := rows.Scan(&addr, &id); err != nil {
			return nil, fmt.Errorf("scan provision resource external id: %w", err)
		}
		out[addr] = id
	}
	return out, rows.Err()
}

// FinalizeRun implements biz.StateRepo。先标记后删除：序号最大的那份标为 final，其余由这次运行写入的中间快照删掉；
// 序号等于栈当前 state_serial 的那一行无论如何不删（它就是栈的现状）。run_id 为 NULL 的行不匹配，不动。
func (r *stateRepo) FinalizeRun(ctx context.Context, tx txrun.Tx, stackID, runID string, stackSerial int64) error {
	if _, err := tx.Exec(ctx,
		`UPDATE provision_state_version SET final = true
		  WHERE stack_id = $1 AND run_id = $2 AND NOT final
		    AND serial = (SELECT max(serial) FROM provision_state_version WHERE stack_id = $1 AND run_id = $2)`,
		stackID, runID); err != nil {
		return fmt.Errorf("mark final provision state version: %w", err)
	}
	if _, err := tx.Exec(ctx,
		`DELETE FROM provision_state_version
		  WHERE stack_id = $1 AND run_id = $2 AND NOT final AND serial <> $3`, stackID, runID, stackSerial); err != nil {
		return fmt.Errorf("prune provision state versions: %w", err)
	}
	return nil
}

// pendingStateColumns 未采纳状态的元数据列序（内容列 core 无权读取）。
// pendingStateColumns 未采纳状态的元数据列序（p = 未采纳状态，s = 栈；带出栈的归属项目供数据范围判定）。
const pendingStateColumns = `p.id::text, p.stack_id::text, p.run_id::text, p.status, p.reason, p.lineage, p.executor_serial,
	p.sha256::text, p.size, p.resource_count, COALESCE(p.review_user::text, ''), p.review_note, p.review_time, p.create_time,
	COALESCE(s.project_id::text, '')`

const pendingStateFrom = `provision_pending_state p JOIN provision_stack s ON s.id = p.stack_id`

func scanPendingState(scan func(dest ...any) error) (*biz.PendingState, error) {
	var p biz.PendingState
	if err := scan(&p.ID, &p.StackID, &p.RunID, &p.Status, &p.Reason, &p.Lineage, &p.ExecutorSerial, &p.SHA256, &p.Size,
		&p.ResourceCount, &p.ReviewUser, &p.ReviewNote, &p.ReviewTime, &p.CreateTime, &p.ProjectID); err != nil {
		return nil, err
	}
	return &p, nil
}

type pendingStateRepo struct {
	data *basedata.Data
}

// NewPendingStateRepo new a pendingStateRepo.
func NewPendingStateRepo(data *basedata.Data) *pendingStateRepo { return &pendingStateRepo{data: data} }

// List implements biz.PendingStateRepo.
func (r *pendingStateRepo) List(ctx context.Context, f biz.PendingStateFilter) ([]*biz.PendingState, int64, error) {
	cond := dbx.Where()
	if f.StackID != "" {
		cond.And("p.stack_id = ?", f.StackID)
	}
	if f.Status != "" {
		cond.And("p.status = ?", f.Status)
	}
	scopeStacks(cond, "s", f.Projects)
	items := make([]*biz.PendingState, 0, f.PageSize)
	total, err := dbx.Page(ctx, queryer(ctx, r.data), dbx.PageQuery{
		Name: "provision pending states", Select: pendingStateColumns, From: pendingStateFrom,
		CountFrom: pendingStateFrom, Where: cond,
		Sort: dbx.NewestFirst, Page: f.Page, Size: f.PageSize,
		Scan: func(rows pgx.Rows) error {
			item, err := scanPendingState(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, item)
			return nil
		},
	})
	return items, total, err
}

// Get implements biz.PendingStateRepo.
func (r *pendingStateRepo) Get(ctx context.Context, id string) (*biz.PendingState, error) {
	item, err := scanPendingState(queryer(ctx, r.data).QueryRow(ctx,
		"SELECT "+pendingStateColumns+" FROM "+pendingStateFrom+" WHERE p.id = $1", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrNotFound, "get provision pending state")
	}
	return item, nil
}

// HasOpen implements biz.PendingStateRepo。只用元数据列（stack_id / status），走 idx_provision_pending_state_stack。
func (r *pendingStateRepo) HasOpen(ctx context.Context, tx txrun.Tx, stackID string) (bool, error) {
	var open bool
	if err := tx.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM provision_pending_state WHERE stack_id = $1 AND status = $2)`,
		stackID, pc.PendingStateOpen).Scan(&open); err != nil {
		return false, fmt.Errorf("check open provision pending state: %w", err)
	}
	return open, nil
}

// Review implements biz.PendingStateRepo.
func (r *pendingStateRepo) Review(ctx context.Context, tx txrun.Tx, id, status, user, note string) (bool, error) {
	n, err := tx.Exec(ctx,
		`UPDATE provision_pending_state SET status = $2, review_user = $3, review_note = $4, review_time = now()
		  WHERE id = $1 AND status = $5`, id, status, dbx.NilIfEmpty(user), note, pc.PendingStateOpen)
	if err != nil {
		return false, fmt.Errorf("review provision pending state: %w", err)
	}
	return n == 1, nil
}

// stateRestoreColumns 状态版本恢复申请的列序。
const stateRestoreColumns = `id::text, stack_id::text, serial, sha256::text, status, reason, fail_reason, request_user::text,
	COALESCE(review_user::text, ''), review_note, review_time, result_serial, create_time, done_time`

func scanStateRestore(scan func(dest ...any) error) (*biz.StateRestore, error) {
	var r biz.StateRestore
	if err := scan(&r.ID, &r.StackID, &r.Serial, &r.SHA256, &r.Status, &r.Reason, &r.FailReason, &r.RequestUser,
		&r.ReviewUser, &r.ReviewNote, &r.ReviewTime, &r.ResultSerial, &r.CreateTime, &r.DoneTime); err != nil {
		return nil, err
	}
	return &r, nil
}

type stateRestoreRepo struct {
	data *basedata.Data
}

// NewStateRestoreRepo new a stateRestoreRepo.
func NewStateRestoreRepo(data *basedata.Data) *stateRestoreRepo { return &stateRestoreRepo{data: data} }

// List implements biz.StateRestoreRepo.
func (r *stateRestoreRepo) List(ctx context.Context, stackID string, page, pageSize int64) ([]*biz.StateRestore, int64, error) {
	items := make([]*biz.StateRestore, 0, pageSize)
	total, err := dbx.Page(ctx, queryer(ctx, r.data), dbx.PageQuery{
		Name: "provision state restores", Select: stateRestoreColumns, From: "provision_state_restore",
		Where: dbx.Where().And("stack_id = ?", stackID),
		Sort:  dbx.Sort{"": "create_time DESC, id DESC"}, Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			item, err := scanStateRestore(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, item)
			return nil
		},
	})
	return items, total, err
}

// Get implements biz.StateRestoreRepo.
func (r *stateRestoreRepo) Get(ctx context.Context, id string) (*biz.StateRestore, error) {
	item, err := scanStateRestore(queryer(ctx, r.data).QueryRow(ctx,
		"SELECT "+stateRestoreColumns+" FROM provision_state_restore WHERE id = $1", id).Scan)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, biz.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get provision state restore: %w", err)
	}
	return item, nil
}

// Insert implements biz.StateRestoreRepo。一个栈至多一份未了结的申请：撞上部分唯一索引即返回 ErrStateRestoreState。
func (r *stateRestoreRepo) Insert(ctx context.Context, tx txrun.Tx, s *biz.StateRestore) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO provision_state_restore (id, stack_id, serial, sha256, status, reason, request_user)
		 VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		s.ID, s.StackID, s.Serial, s.SHA256, pc.StateRestorePending, s.Reason, s.RequestUser)
	if dbx.IsUniqueViolation(err, "uk_provision_state_restore_open") {
		return biz.ErrStateRestoreState
	}
	if err != nil {
		return fmt.Errorf("insert provision state restore: %w", err)
	}
	return nil
}

// Review implements biz.StateRestoreRepo.
func (r *stateRestoreRepo) Review(ctx context.Context, tx txrun.Tx, id string, from []string, status, user, note string) (bool, error) {
	n, err := tx.Exec(ctx,
		`UPDATE provision_state_restore SET status = $2, review_user = $3, review_note = $4, review_time = now()
		  WHERE id = $1 AND status = ANY($5::text[])`, id, status, dbx.NilIfEmpty(user), note, from)
	if err != nil {
		return false, fmt.Errorf("review provision state restore: %w", err)
	}
	return n == 1, nil
}

// Approved implements biz.StateRestoreRepo.
func (r *stateRestoreRepo) Approved(ctx context.Context, stackID string) (bool, error) {
	var ok bool
	if err := queryer(ctx, r.data).QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM provision_state_restore WHERE stack_id = $1 AND status = $2)`,
		stackID, pc.StateRestoreApproved).Scan(&ok); err != nil {
		return false, fmt.Errorf("query approved provision state restore: %w", err)
	}
	return ok, nil
}
