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
	_ biz.PermitRepo  = (*permitRepo)(nil)
	_ biz.ControlRepo = (*controlRepo)(nil)
)

// permitColumns 销毁许可查询列序（p = 许可，s = 栈）。是否过期按数据库时钟判定。
const (
	permitColumns = `p.id::text, p.stack_id::text, s.name, p.status, p.whole_stack, p.targets, p.reason, p.backup_note,
	p.expire_time, p.expire_time <= now(), COALESCE(p.used_plan_id::text, ''), p.recovery_epoch, p.creator::text, p.version,
	p.create_time, p.update_time, COALESCE(s.project_id::text, '')`
	permitFrom = `provision_destroy_permit p JOIN provision_stack s ON s.id = p.stack_id`
)

func scanPermit(scan func(dest ...any) error) (*biz.Permit, error) {
	var (
		p       biz.Permit
		targets dbx.JSON[[]pc.PermitTarget]
	)
	if err := scan(&p.ID, &p.StackID, &p.StackName, &p.Status, &p.WholeStack, &targets, &p.Reason, &p.BackupNote,
		&p.ExpireTime, &p.Expired, &p.UsedPlanID, &p.RecoveryEpoch, &p.Creator, &p.Version, &p.CreateTime, &p.UpdateTime, &p.ProjectID); err != nil {
		return nil, err
	}
	p.Targets = targets.V
	return &p, nil
}

type permitRepo struct {
	data *basedata.Data
}

// NewPermitRepo new a permitRepo.
func NewPermitRepo(data *basedata.Data) *permitRepo { return &permitRepo{data: data} }

// List implements biz.PermitRepo.
func (r *permitRepo) List(ctx context.Context, f biz.PermitFilter) ([]*biz.Permit, int64, error) {
	cond := dbx.Where()
	if f.StackID != "" {
		cond.And("p.stack_id = ?", f.StackID)
	}
	if f.Status != "" {
		cond.And("p.status = ?", f.Status)
	}
	scopeByStack(cond, "p.stack_id", f.Projects)
	items := make([]*biz.Permit, 0, f.PageSize)
	total, err := dbx.Page(ctx, queryer(ctx, r.data), dbx.PageQuery{
		Name: "provision destroy permits", Select: permitColumns, From: permitFrom, CountFrom: "provision_destroy_permit p",
		Where: cond, Sort: dbx.Sort{"": "p.create_time DESC, p.id DESC"}, Page: f.Page, Size: f.PageSize,
		Scan: func(rows pgx.Rows) error {
			item, err := scanPermit(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, item)
			return nil
		},
	})
	return items, total, err
}

// Get implements biz.PermitRepo.
func (r *permitRepo) Get(ctx context.Context, id string) (*biz.Permit, error) {
	item, err := scanPermit(queryer(ctx, r.data).QueryRow(ctx, "SELECT "+permitColumns+" FROM "+permitFrom+" WHERE p.id = $1", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrNotFound, "get provision destroy permit")
	}
	return item, nil
}

// Insert implements biz.PermitRepo.
func (r *permitRepo) Insert(ctx context.Context, tx txrun.Tx, p *biz.Permit) error {
	targets := p.Targets
	if targets == nil {
		targets = []pc.PermitTarget{}
	}
	_, err := tx.Exec(ctx,
		`INSERT INTO provision_destroy_permit (id, stack_id, status, whole_stack, targets, reason, backup_note, expire_time,
		   recovery_epoch, creator)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, now() + make_interval(secs => $8), $9, $10)`,
		p.ID, p.StackID, p.Status, p.WholeStack, dbx.JSON[[]pc.PermitTarget]{V: targets}, p.Reason, p.BackupNote,
		p.TTL.Seconds(), p.RecoveryEpoch, p.Creator)
	if err != nil {
		return fmt.Errorf("insert provision destroy permit: %w", err)
	}
	return nil
}

// Transition implements biz.PermitRepo。条件更新保证许可单次有效：两个计划同时想消耗同一张许可只有一个生效。
func (r *permitRepo) Transition(ctx context.Context, tx txrun.Tx, id string, from []string, status, usedPlanID string) (bool, error) {
	n, err := tx.Exec(ctx,
		`UPDATE provision_destroy_permit
		    SET status = $3, used_plan_id = COALESCE($4::uuid, used_plan_id), version = version + 1, update_time = now()
		  WHERE id = $1 AND status = ANY($2::text[])`, id, from, status, dbx.NilIfEmpty(usedPlanID))
	if err != nil {
		return false, fmt.Errorf("transition provision destroy permit: %w", err)
	}
	return n == 1, nil
}

// Candidate implements biz.PermitRepo.
func (r *permitRepo) Candidate(ctx context.Context, stackID string, epoch int32) (*biz.Permit, error) {
	item, err := scanPermit(queryer(ctx, r.data).QueryRow(ctx,
		"SELECT "+permitColumns+" FROM "+permitFrom+
			` WHERE p.stack_id = $1 AND p.status = $2 AND p.expire_time > now() AND p.recovery_epoch = $3
			  ORDER BY p.create_time DESC, p.id DESC LIMIT 1`, stackID, pc.PermitApproved, epoch).Scan)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get provision destroy permit candidate: %w", err)
	}
	return item, nil
}

// ClaimExpired implements biz.PermitRepo.
func (r *permitRepo) ClaimExpired(ctx context.Context, tx txrun.Tx, exclude []string) (*biz.Permit, error) {
	item, err := scanPermit(tx.QueryRow(ctx,
		"SELECT "+permitColumns+" FROM "+permitFrom+
			` WHERE p.status IN ($2, $3) AND p.expire_time <= now() AND p.id <> ALL($1::uuid[])
			  ORDER BY p.expire_time, p.id LIMIT 1 FOR UPDATE OF s SKIP LOCKED`,
		uuids(exclude), pc.PermitPending, pc.PermitApproved).Scan)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("claim expired provision destroy permit: %w", err)
	}
	return item, nil
}

// RevokeOpen implements biz.PermitRepo.
func (r *permitRepo) RevokeOpen(ctx context.Context, tx txrun.Tx) (int64, error) {
	n, err := tx.Exec(ctx,
		`UPDATE provision_destroy_permit SET status = $1, version = version + 1, update_time = now()
		  WHERE status IN ($2, $3)`, pc.PermitRevoked, pc.PermitPending, pc.PermitApproved)
	if err != nil {
		return 0, fmt.Errorf("revoke open provision destroy permits: %w", err)
	}
	return n, nil
}

// controlColumns 全局控制查询列序。
const controlColumns = `paused, pause_reason, COALESCE(pause_user::text, ''), pause_time, recovery_epoch,
	COALESCE(recovery_user::text, ''), recovery_time`

func scanControl(scan func(dest ...any) error) (*biz.Control, error) {
	var c biz.Control
	if err := scan(&c.Paused, &c.PauseReason, &c.PauseUser, &c.PauseTime, &c.RecoveryEpoch, &c.RecoveryUser, &c.RecoveryTime); err != nil {
		return nil, fmt.Errorf("get provision control: %w", err)
	}
	return &c, nil
}

type controlRepo struct {
	data *basedata.Data
}

// NewControlRepo new a controlRepo.
func NewControlRepo(data *basedata.Data) *controlRepo { return &controlRepo{data: data} }

// Get implements biz.ControlRepo.
func (r *controlRepo) Get(ctx context.Context) (*biz.Control, error) {
	return scanControl(queryer(ctx, r.data).QueryRow(ctx, "SELECT "+controlColumns+" FROM provision_control WHERE id = 1").Scan)
}

// Share implements biz.ControlRepo.
func (r *controlRepo) Share(ctx context.Context, tx txrun.Tx) (*biz.Control, error) {
	return scanControl(tx.QueryRow(ctx, "SELECT "+controlColumns+" FROM provision_control WHERE id = 1 FOR SHARE").Scan)
}

// Lock implements biz.ControlRepo.
func (r *controlRepo) Lock(ctx context.Context, tx txrun.Tx) (*biz.Control, error) {
	return scanControl(tx.QueryRow(ctx, "SELECT "+controlColumns+" FROM provision_control WHERE id = 1 FOR UPDATE").Scan)
}

// SetPause implements biz.ControlRepo.
func (r *controlRepo) SetPause(ctx context.Context, tx txrun.Tx, paused bool, reason, user string) error {
	if _, err := tx.Exec(ctx,
		`UPDATE provision_control SET paused = $1, pause_reason = $2, pause_user = $3, pause_time = now(), update_time = now()
		  WHERE id = 1`, paused, reason, dbx.NilIfEmpty(user)); err != nil {
		return fmt.Errorf("set provision pause: %w", err)
	}
	return nil
}

// BumpEpoch implements biz.ControlRepo.
func (r *controlRepo) BumpEpoch(ctx context.Context, tx txrun.Tx, user string) error {
	if _, err := tx.Exec(ctx,
		`UPDATE provision_control SET recovery_epoch = recovery_epoch + 1, recovery_user = $1, recovery_time = now(),
		   update_time = now() WHERE id = 1`, dbx.NilIfEmpty(user)); err != nil {
		return fmt.Errorf("bump provision recovery epoch: %w", err)
	}
	return nil
}
