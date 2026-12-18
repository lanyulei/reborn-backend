package data

import (
	"context"
	"errors"
	"fmt"
	"strings"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/jackc/pgx/v5"
)

var (
	_ biz.PlanRepo     = (*planRepo)(nil)
	_ biz.ApprovalRepo = (*approvalRepo)(nil)
)

// planHead 计划的列表列序（p = 计划，s = 栈）；planColumns 追加变更集。是否过期按数据库时钟判定。
const (
	planHead = `p.id::text, p.stack_id::text, s.name, p.revision_id::text, p.run_id::text, p.status, p.destroy, p.base_serial,
	p.changeset_digest::text, p.count_create, p.count_update, p.count_replace, p.count_delete, p.guard, p.elevated,
	COALESCE(p.permit_id::text, ''), p.expire_time, p.expire_time <= now(), p.execute_after,
	COALESCE(p.apply_run_id::text, ''), p.void_reason, p.recovery_epoch, COALESCE(p.creator::text, ''), p.version,
	p.create_time, p.update_time, COALESCE(s.project_id::text, ''), p.revert, COALESCE(p.drift_digest::text, ''), p.state_ops`
	planColumns = planHead + `, p.changeset, p.drift`
	planFrom    = `provision_plan p JOIN provision_stack s ON s.id = p.stack_id`
)

func scanPlan(scan func(dest ...any) error, full bool) (*biz.Plan, error) {
	var (
		p         biz.Plan
		guard     dbx.JSON[[]pc.GuardFinding]
		stateOps  dbx.JSON[[]pc.StateOp]
		changeset dbx.JSON[*pc.ChangeSet]
		drift     dbx.JSON[*pc.ChangeSet]
	)
	dest := []any{
		&p.ID, &p.StackID, &p.StackName, &p.RevisionID, &p.RunID, &p.Status, &p.Destroy, &p.BaseSerial, &p.ChangeSetDigest,
		&p.Counts.Create, &p.Counts.Update, &p.Counts.Replace, &p.Counts.Delete, &guard, &p.Elevated, &p.PermitID,
		&p.ExpireTime, &p.Expired, &p.ExecuteAfter, &p.ApplyRunID, &p.VoidReason, &p.RecoveryEpoch, &p.Creator, &p.Version,
		&p.CreateTime, &p.UpdateTime, &p.ProjectID, &p.Revert, &p.DriftDigest, &stateOps,
	}
	if full {
		dest = append(dest, &changeset, &drift)
	}
	if err := scan(dest...); err != nil {
		return nil, err
	}
	p.Guard, p.ChangeSet, p.Drift, p.StateOps = guard.V, changeset.V, drift.V, stateOps.V
	return &p, nil
}

type planRepo struct {
	data *basedata.Data
}

// NewPlanRepo new a planRepo.
func NewPlanRepo(data *basedata.Data) *planRepo { return &planRepo{data: data} }

// List implements biz.PlanRepo.
func (r *planRepo) List(ctx context.Context, f biz.PlanFilter) ([]*biz.Plan, int64, error) {
	cond := dbx.Where()
	if f.StackID != "" {
		cond.And("p.stack_id = ?", f.StackID)
	}
	if f.Status != "" {
		cond.And("p.status = ?", f.Status)
	}
	scopeByStack(cond, "p.stack_id", f.Projects)
	items := make([]*biz.Plan, 0, f.PageSize)
	total, err := dbx.Page(ctx, queryer(ctx, r.data), dbx.PageQuery{
		Name: "provision plans", Select: planHead, From: planFrom, CountFrom: "provision_plan p", Where: cond,
		Sort: dbx.Sort{"": "p.create_time DESC, p.id DESC"}, Page: f.Page, Size: f.PageSize,
		Scan: func(rows pgx.Rows) error {
			item, err := scanPlan(rows.Scan, false)
			if err != nil {
				return err
			}
			items = append(items, item)
			return nil
		},
	})
	return items, total, err
}

// Get implements biz.PlanRepo.
func (r *planRepo) Get(ctx context.Context, id string) (*biz.Plan, error) {
	item, err := scanPlan(queryer(ctx, r.data).QueryRow(ctx, "SELECT "+planColumns+" FROM "+planFrom+" WHERE p.id = $1", id).Scan, true)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrNotFound, "get provision plan")
	}
	return item, nil
}

// Insert implements biz.PlanRepo.
func (r *planRepo) Insert(ctx context.Context, tx txrun.Tx, p *biz.Plan) error {
	changeset := p.ChangeSet
	if changeset == nil {
		changeset = &pc.ChangeSet{}
	}
	guard := p.Guard
	if guard == nil {
		guard = []pc.GuardFinding{}
	}
	_, err := tx.Exec(ctx,
		`INSERT INTO provision_plan (id, stack_id, revision_id, run_id, status, destroy, base_serial, changeset,
		   changeset_digest, count_create, count_update, count_replace, count_delete, guard, elevated, permit_id,
		   expire_time, void_reason, recovery_epoch, creator, revert, drift_digest, drift, state_ops)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16,
		   now() + make_interval(secs => $17), $18, $19, $20, $21, $22, $23, $24)`,
		p.ID, p.StackID, p.RevisionID, p.RunID, p.Status, p.Destroy, p.BaseSerial, dbx.JSON[*pc.ChangeSet]{V: changeset},
		p.ChangeSetDigest, p.Counts.Create, p.Counts.Update, p.Counts.Replace, p.Counts.Delete,
		dbx.JSON[[]pc.GuardFinding]{V: guard}, p.Elevated, dbx.NilIfEmpty(p.PermitID), p.TTL.Seconds(),
		p.VoidReason, p.RecoveryEpoch, dbx.NilIfEmpty(p.Creator), p.Revert, dbx.NilIfEmpty(p.DriftDigest), jsonOrNull(p.Drift),
		dbx.JSON[[]pc.StateOp]{V: orEmptyOps(p.StateOps)})
	if dbx.IsUniqueViolation(err, "uk_provision_plan_run") {
		return biz.ErrPlanState
	}
	if err != nil {
		return fmt.Errorf("insert provision plan: %w", err)
	}
	return nil
}

// Transition implements biz.PlanRepo。条件更新是计划状态机的原子约束：两个实例同时迁移同一个计划只有一个生效。
func (r *planRepo) Transition(ctx context.Context, tx txrun.Tx, id string, from []string, p biz.PlanPatch) (bool, error) {
	a := sqlArgs{args: []any{id, from}}
	sets := []string{"status = " + a.add(p.Status)}
	if p.VoidReason != "" {
		sets = append(sets, "void_reason = "+a.add(p.VoidReason))
	}
	if p.Cooling != nil {
		if *p.Cooling > 0 {
			sets = append(sets, "execute_after = now() + make_interval(secs => "+a.add(p.Cooling.Seconds())+")")
		} else {
			sets = append(sets, "execute_after = NULL")
		}
	}
	if p.ApplyRunID != "" {
		sets = append(sets, "apply_run_id = "+a.add(p.ApplyRunID)+"::uuid")
	}
	if p.Guard != nil {
		sets = append(sets, "guard = "+a.add(dbx.JSON[[]pc.GuardFinding]{V: p.Guard}))
	}
	n, err := tx.Exec(ctx, "UPDATE provision_plan SET "+strings.Join(sets, ", ")+
		", version = version + 1, update_time = now() WHERE id = $1 AND status = ANY($2::text[])", a.args...)
	if err != nil {
		return false, fmt.Errorf("transition provision plan: %w", err)
	}
	if n == 1 {
		return true, syncStateOps(ctx, tx, []string{id}, p.Status, p.VoidReason)
	}
	return false, nil
}

// syncStateOps 计划结束时同步它带上的状态操作（同一事务）：执行成功 → 已完成；计划被拒绝、作废、过期、拦截 →
// 回到待处理，可以随下一份计划再带上（原因写在操作上）。计划进入待审批 / 已批准 / 执行中时不动。
// 状态操作的状态机只在这里收口：计划的每一条结束路径都经过 Transition 或 VoidOpen。
func syncStateOps(ctx context.Context, tx txrun.Tx, planIDs []string, status, reason string) error {
	if len(planIDs) == 0 || pc.PlanOpen(status) {
		// 计划还开着（待审批 → 已批准 → 执行中）：它带上的操作保持「已进计划」。
		return nil
	}
	next := pc.OpPending
	if status == pc.PlanApplied {
		next = pc.OpDone
	}
	_, err := tx.Exec(ctx,
		`UPDATE provision_state_op SET status = $3, plan_id = CASE WHEN $4 THEN plan_id ELSE NULL END,
		   fail_reason = CASE WHEN $4 THEN '' ELSE $2 END, update_time = now()
		 WHERE plan_id = ANY($1::uuid[]) AND status = $5`, uuids(planIDs), reason, next, next == pc.OpDone, pc.OpPlanned)
	if err != nil {
		return fmt.Errorf("sync provision state operations of the plan: %w", err)
	}
	return nil
}

// orEmptyOps nil 清单换成空数组。
func orEmptyOps(ops []pc.StateOp) []pc.StateOp {
	if ops == nil {
		return []pc.StateOp{}
	}
	return ops
}

// ClaimReady implements biz.PlanRepo。领取条件把「现在派发不了」的都排除在外（冷静期内、已过期、栈有在途运行、
// 围栏等待期内、全局或云账号已暂停）：领到的每一条要么派发、要么作废，排在后面的不会被它们挡住。
// 已过期的由过期循环处理。
func (r *planRepo) ClaimReady(ctx context.Context, tx txrun.Tx, exclude []string) (*biz.Plan, error) {
	return r.claim(ctx, tx, "ready",
		` JOIN provision_account a ON a.id = s.account_id
		 WHERE p.status = '`+pc.PlanApproved+`' AND (p.execute_after IS NULL OR p.execute_after <= now())
		   AND p.expire_time > now() AND s.delete_time IS NULL AND s.active_run_id IS NULL
		   AND (s.fence_until IS NULL OR s.fence_until <= now()) AND NOT a.paused
		   AND NOT (SELECT paused FROM provision_control WHERE id = 1)
		   AND p.id <> ALL($1::uuid[])
		 ORDER BY p.execute_after NULLS FIRST, p.id`, exclude)
}

// ClaimExpired implements biz.PlanRepo.
func (r *planRepo) ClaimExpired(ctx context.Context, tx txrun.Tx, exclude []string) (*biz.Plan, error) {
	return r.claim(ctx, tx, "expired",
		` WHERE p.status IN ('`+pc.PlanPending+`', '`+pc.PlanApproved+`') AND p.expire_time <= now()
		   AND p.id <> ALL($1::uuid[])
		 ORDER BY p.expire_time, p.id`, exclude)
}

// claim 领取一个计划并锁住它的栈行；tail 是代码内常量（状态字面量取自契约常量）。
func (r *planRepo) claim(ctx context.Context, tx txrun.Tx, what, tail string, exclude []string) (*biz.Plan, error) {
	item, err := scanPlan(tx.QueryRow(ctx,
		"SELECT "+planColumns+" FROM "+planFrom+tail+" LIMIT 1 FOR UPDATE OF s SKIP LOCKED", uuids(exclude)).Scan, true)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("claim %s provision plan: %w", what, err)
	}
	return item, nil
}

// VoidOpen implements biz.PlanRepo.
func (r *planRepo) VoidOpen(ctx context.Context, tx txrun.Tx, reason string) (int64, error) {
	// PgxTx：要拿回被作废的计划 id 列表，窄视图只有 Exec / QueryRow。
	pgtx, ok := basedata.PgxTx(tx)
	if !ok {
		return 0, errors.New("void open provision plans: the transaction does not expose a pgx handle")
	}
	rows, err := pgtx.Query(ctx,
		`UPDATE provision_plan SET status = $1, void_reason = $2, version = version + 1, update_time = now()
		  WHERE status IN ($3, $4) RETURNING id::text`, pc.PlanVoid, reason, pc.PlanPending, pc.PlanApproved)
	if err != nil {
		return 0, fmt.Errorf("void open provision plans: %w", err)
	}
	ids, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (string, error) {
		var id string
		return id, row.Scan(&id)
	})
	if err != nil {
		return 0, fmt.Errorf("collect voided provision plans: %w", err)
	}
	return int64(len(ids)), syncStateOps(ctx, tx, ids, pc.PlanVoid, reason)
}

type approvalRepo struct {
	data *basedata.Data
}

// NewApprovalRepo new an approvalRepo.
func NewApprovalRepo(data *basedata.Data) *approvalRepo { return &approvalRepo{data: data} }

// Insert implements biz.ApprovalRepo。唯一索引 uk_provision_approval_user 保证一人对一个对象只表态一次。
func (r *approvalRepo) Insert(ctx context.Context, tx txrun.Tx, kind, targetID string, a biz.Approval) error {
	id, err := idgen.NewID()
	if err != nil {
		return fmt.Errorf("new provision approval id: %w", err)
	}
	_, err = tx.Exec(ctx,
		`INSERT INTO provision_approval (id, target_kind, target_id, user_id, elevated, approved, comment)
		 VALUES ($1, $2, $3, $4, $5, $6, $7)`, id, kind, targetID, a.UserID, a.Elevated, a.Approved, a.Comment)
	if dbx.IsUniqueViolation(err, "uk_provision_approval_user") {
		return biz.ErrAlreadyVoted
	}
	if err != nil {
		return fmt.Errorf("insert provision approval: %w", err)
	}
	return nil
}

// List implements biz.ApprovalRepo.
func (r *approvalRepo) List(ctx context.Context, kind, targetID string) ([]biz.Approval, error) {
	rows, err := queryer(ctx, r.data).Query(ctx,
		`SELECT user_id::text, elevated, approved, comment, create_time FROM provision_approval
		  WHERE target_kind = $1 AND target_id = $2 ORDER BY create_time, id`, kind, targetID)
	if err != nil {
		return nil, fmt.Errorf("list provision approvals: %w", err)
	}
	defer rows.Close()
	out := make([]biz.Approval, 0, 4)
	for rows.Next() {
		var a biz.Approval
		if err := rows.Scan(&a.UserID, &a.Elevated, &a.Approved, &a.Comment, &a.CreateTime); err != nil {
			return nil, fmt.Errorf("scan provision approval: %w", err)
		}
		out = append(out, a)
	}
	return out, rows.Err()
}
