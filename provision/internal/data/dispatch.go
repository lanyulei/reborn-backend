package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"

	"github.com/jackc/pgx/v5"
)

var (
	_ biz.DispatchRepo = (*runRepo)(nil)
	_ biz.ProgressRepo = (*runRepo)(nil)
	_ biz.SweepRepo    = (*runRepo)(nil)
	_ biz.PurgeRepo    = (*runRepo)(nil)
)

// runRepo 运行（provision_run）及其日志、进度事件、计划文件的读写，以及派发要用的配置只读访问与栈锁。
type runRepo struct {
	data *Data
}

// NewRunRepo new a runRepo.
func NewRunRepo(data *Data) *runRepo { return &runRepo{data: data} }

// accountLockKey 按云账号互斥的事务级 advisory lock 键。引擎对 provision_account 只有 SELECT（行锁需要 UPDATE 权限），
// 所以「同一账号的领取串行化」不锁账号行而用它：只有领取事务取这把锁，提交即释放，事务级连接池下同样成立。
func accountLockKey(accountID string) int64 { return dbx.LockID("provision:account:" + accountID) }

// ClaimNext implements biz.DispatchRepo。一个事务：
//
//  1. 选候选：最早一条排队中的运行（人发起的在前），FOR UPDATE OF r SKIP LOCKED——并发的领取互不阻塞，
//     也不会选到同一条。能否派发的条件（恢复纪元、暂停、账号名额、栈锁、围栏期）已经写进选行条件：此刻不能派发的
//     运行不占着队首，后面的照常被选到；这些条件只是预筛，下面在锁内逐项复核。
//  2. 读全局控制；取该云账号的事务级互斥锁后统计它执行中的运行数（并发领取同一账号的在这里排队，名额不会超发）；
//     锁栈行（SKIP LOCKED：栈行正被别的事务改着就跳过这一条，领取从不在栈行上等待，不与 core「先锁栈再改运行」
//     的事务互相等待）。
//  3. d.Admit → 读组装材料 → d.Build；判为无法派发的在本事务里置为失败。
//  4. 条件更新拿栈锁（围栏令牌加一），把运行置为执行中。从不抢别人的锁：失联运行的锁由租约清扫释放。
func (r *runRepo) ClaimNext(ctx context.Context, in biz.ClaimInput, d *biz.Dispatcher) (res biz.ClaimResult, err error) {
	err = dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		// 先看有没有模板校验运行：它不属于栈，走自己的领取路径（不占云账号名额、不锁栈）。
		if claimed, err := r.claimValidate(ctx, tx, in, d, &res); err != nil || claimed {
			return err
		}
		c, err := lockCandidate(ctx, tx, in.Skip, in.Contract)
		if err != nil || c == nil {
			return err
		}
		res.RunID = c.Run.ID
		if err := loadGates(ctx, tx, c); err != nil {
			return err
		}
		adm := d.Admit(c)
		if adm.Skip != "" {
			res.Verdict, res.Reason = biz.ClaimSkipped, adm.Skip
			return nil
		}
		fail := adm.Fail
		var built *biz.Assignment
		if fail == nil {
			m, err := loadMaterials(ctx, tx, c)
			if err != nil {
				return err
			}
			built, fail = d.Build(c, m, in.LeaseToken)
		}
		if fail != nil {
			res.Verdict, res.Reason = biz.ClaimFailed, fail.Reason
			return failRun(ctx, tx, c.Run.ID, fail)
		}
		fence, ok, err := lockStack(ctx, tx, &c.Run, in.Lease)
		if err != nil {
			return err
		}
		if !ok {
			res.Verdict, res.Reason = biz.ClaimSkipped, "stack lock not acquired"
			return nil
		}
		var credSeconds int32
		if built.Credential != nil {
			credSeconds = built.Credential.DurationSeconds
		}
		if err := markRunning(ctx, tx, &c.Run, in, fence, credSeconds); err != nil {
			return err
		}
		built.Task.FenceToken = fence
		res.Verdict, res.Task, res.Credential = biz.ClaimDispatched, built.Task, built.Credential
		return nil
	})
	if err != nil {
		// 事务已回滚：只留下候选是谁，调用方据此在本次请求里绕过它。
		return biz.ClaimResult{RunID: res.RunID}, err
	}
	return res, nil
}

// claimValidate 领取一条模板校验运行（不属于任何栈）。它只需要模板版本的文件：不读云账号、不锁栈、围栏令牌为 0
// （它不写状态）。契约版本低于运行要求的节点领不到它。看到候选返回 true（已置为执行中，或此刻不能派发、留在队列里）。
func (r *runRepo) claimValidate(ctx context.Context, tx pgx.Tx, in biz.ClaimInput, d *biz.Dispatcher, res *biz.ClaimResult) (bool, error) {
	c := &biz.Candidate{}
	run := &c.Run
	err := tx.QueryRow(ctx, `
		SELECT r.id::text, r.template_version_id::text, r.recovery_epoch, r.timeout_s
		FROM provision_run r
		JOIN provision_control c ON c.id = 1
		WHERE r.status = `+sqlQueued+` AND r.kind = $3 AND r.stack_id IS NULL
		  AND NOT (r.id = ANY($1::uuid[]))
		  AND r.recovery_epoch = c.recovery_epoch AND r.contract <= $2
		ORDER BY r.create_time, r.id
		LIMIT 1
		FOR UPDATE OF r SKIP LOCKED`, dbx.TextArray(in.Skip), in.Contract, provisioncontract.RunValidate,
	).Scan(&run.ID, &run.TemplateVersionID, &run.RecoveryEpoch, &run.TimeoutS)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("select queued validation run: %w", err)
	}
	run.Kind = provisioncontract.RunValidate
	res.RunID = run.ID
	if err := tx.QueryRow(ctx, `SELECT paused, recovery_epoch FROM provision_control WHERE id = 1`).
		Scan(&c.Control.Paused, &c.Control.RecoveryEpoch); err != nil {
		return false, fmt.Errorf("read provision control: %w", err)
	}
	if adm := d.Admit(c); adm.Skip != "" {
		res.Verdict, res.Reason = biz.ClaimSkipped, adm.Skip
		return true, nil
	}
	tv := &biz.TemplateVersion{}
	err = tx.QueryRow(ctx, `SELECT files, files_sha256, providers FROM provision_template_version WHERE id = $1`,
		run.TemplateVersionID).Scan(&tv.Files, &tv.FilesSHA256, &tv.Providers)
	if errors.Is(err, pgx.ErrNoRows) {
		tv = nil
	} else if err != nil {
		return false, fmt.Errorf("read template version: %w", err)
	}
	built, fail := d.Build(c, &biz.Materials{Template: tv}, in.LeaseToken)
	if fail != nil {
		res.Verdict, res.Reason = biz.ClaimFailed, fail.Reason
		return true, failRun(ctx, tx, run.ID, fail)
	}
	if err := markRunning(ctx, tx, run, in, 0, 0); err != nil {
		return false, err
	}
	res.Verdict, res.Task = biz.ClaimDispatched, built.Task
	return true, nil
}

// lockCandidate 选出并锁住一条候选运行（都属于某个栈：与栈、云账号的内连接天然排除模板校验运行）；没有返回 (nil, nil)。
// 只选这个节点做得了的运行：运行要求的契约版本（provision_run.contract）不高于节点心跳上报的版本。
func lockCandidate(ctx context.Context, tx pgx.Tx, skip []string, contract int32) (*biz.Candidate, error) {
	c := &biz.Candidate{}
	run := &c.Run
	err := tx.QueryRow(ctx, `
		SELECT r.id::text, r.stack_id::text, r.account_id::text, r.revision_id::text, COALESCE(r.plan_id::text, ''),
		       r.kind, r.destroy, r.base_serial, r.recovery_epoch, r.timeout_s, r.revert, r.contract
		FROM provision_run r
		JOIN provision_account a ON a.id = r.account_id
		JOIN provision_stack s ON s.id = r.stack_id
		JOIN provision_control c ON c.id = 1
		WHERE r.status = `+sqlQueued+`
		  AND NOT (r.id = ANY($1::uuid[]))
		  AND r.recovery_epoch = c.recovery_epoch AND r.contract <= $4
		  AND (NOT (r.kind = ANY($2::text[])) OR NOT (c.paused OR a.paused))
		  AND s.lock_run_id IS NULL AND s.active_run_id = r.id AND s.delete_time IS NULL
		  AND (NOT (r.kind = ANY($3::text[])) OR s.fence_until IS NULL OR s.fence_until <= now())
		  AND (SELECT count(*) FROM provision_run x
		       WHERE x.account_id = r.account_id AND x.status = `+sqlRunning+`) < a.max_concurrency
		ORDER BY (r.creator IS NULL), r.create_time, r.id
		LIMIT 1
		FOR UPDATE OF r SKIP LOCKED`,
		dbx.TextArray(skip), runKinds(provisioncontract.RunWritesCloud), runKinds(provisioncontract.RunWritesState), contract,
	).Scan(&run.ID, &run.StackID, &run.AccountID, &run.RevisionID, &run.PlanID,
		&run.Kind, &run.Destroy, &run.BaseSerial, &run.RecoveryEpoch, &run.TimeoutS, &run.Revert, &run.Contract)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("select queued run: %w", err)
	}
	return c, nil
}

// loadGates 读准入判定要用的行：全局控制、云账号（先取按账号的互斥锁，再统计执行中的运行数）、栈（行锁）。
func loadGates(ctx context.Context, tx pgx.Tx, c *biz.Candidate) error {
	if err := tx.QueryRow(ctx, `SELECT paused, recovery_epoch FROM provision_control WHERE id = 1`).
		Scan(&c.Control.Paused, &c.Control.RecoveryEpoch); err != nil {
		return fmt.Errorf("read provision control: %w", err)
	}
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, accountLockKey(c.Run.AccountID)); err != nil {
		return fmt.Errorf("lock account: %w", err)
	}
	a := &c.Account
	if err := tx.QueryRow(ctx, `
		SELECT a.paused, a.max_concurrency, a.allow_production, (a.write_sts IS NOT NULL), a.read_env, a.write_env, a.write_sts,
		       (SELECT count(*) FROM provision_run x WHERE x.account_id = a.id AND x.status = `+sqlRunning+`)
		FROM provision_account a WHERE a.id = $1`, c.Run.AccountID,
	).Scan(&a.Paused, &a.MaxConcurrency, &a.AllowProduction, &a.WriteFenceable, &a.ReadEnv, &a.WriteEnv, &a.WriteSTS, &a.Running); err != nil {
		return fmt.Errorf("read account: %w", err)
	}
	s := &biz.StackGate{}
	err := tx.QueryRow(ctx, `
		SELECT production, region, delete_time IS NOT NULL, COALESCE(active_run_id::text, ''), COALESCE(lock_run_id::text, ''),
		       state_serial, fence_until IS NOT NULL AND fence_until > now()
		FROM provision_stack WHERE id = $1
		FOR UPDATE SKIP LOCKED`, c.Run.StackID,
	).Scan(&s.Production, &s.Region, &s.Deleted, &s.ActiveRunID, &s.LockRunID, &s.StateSerial, &s.Fenced)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		// 栈行此刻被别的事务锁着：Stack 留空，本轮跳过。
	case err != nil:
		return fmt.Errorf("lock stack: %w", err)
	default:
		c.Stack = s
	}
	return nil
}

// loadMaterials 读组装任务的只读材料；缺失的行留空，由 biz.Dispatcher.Build 判为无法派发。
func loadMaterials(ctx context.Context, tx pgx.Tx, c *biz.Candidate) (*biz.Materials, error) {
	m := &biz.Materials{}
	rev := &biz.Revision{}
	err := tx.QueryRow(ctx, `
		SELECT template_version_id::text, variables, secret_variables, refs
		FROM provision_revision WHERE id = $1 AND stack_id = $2`, c.Run.RevisionID, c.Run.StackID,
	).Scan(&rev.TemplateVersionID, &rev.Variables, &rev.SecretVariables, &rev.Refs)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return m, nil
	case err != nil:
		return nil, fmt.Errorf("read revision: %w", err)
	}
	m.Revision = rev

	tv := &biz.TemplateVersion{}
	err = tx.QueryRow(ctx, `SELECT files, files_sha256, providers FROM provision_template_version WHERE id = $1`,
		rev.TemplateVersionID).Scan(&tv.Files, &tv.FilesSHA256, &tv.Providers)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
	case err != nil:
		return nil, fmt.Errorf("read template version: %w", err)
	default:
		m.Template = tv
	}

	if c.Run.Kind == provisioncontract.RunApply && c.Run.PlanID != "" {
		if m.Plan, err = loadPlan(ctx, tx, &c.Run); err != nil {
			return nil, err
		}
		if m.Plan != nil && !m.Plan.Corrupt {
			// 解不开是确定性的数据错误：标在计划材料上，由 Build 把这条运行置为失败（不返回 error——那样它每次
			// 领取都报错并占着队首）。执行计划所依赖的配置片段不能靠猜。
			ops, ok := provisioncontract.DecodeStateOps(m.Plan.StateOps)
			m.StateOps, m.Plan.Corrupt = ops, !ok
		}
	}
	if c.Run.Kind == provisioncontract.RunPlan {
		if m.StateOps, err = loadPendingOps(ctx, tx, c.Run.StackID); err != nil {
			return nil, err
		}
	}
	if m.Sources, err = loadSources(ctx, tx, rev.Refs); err != nil {
		return nil, err
	}
	if m.Waivers, err = loadWaivers(ctx, tx, c.Run.StackID); err != nil {
		return nil, err
	}
	return m, nil
}

// loadWaivers 栈上登记的豁免：一行一个属性，按地址归并（地址与属性都升序）。至多 MaxWaivers × MaxWaiverAttributes 行。
func loadWaivers(ctx context.Context, tx pgx.Tx, stackID string) ([]provisioncontract.Waiver, error) {
	rows, err := tx.Query(ctx, `
		SELECT address, attribute FROM provision_waiver WHERE stack_id = $1
		ORDER BY address, attribute LIMIT $2`, stackID, provisioncontract.MaxWaivers*provisioncontract.MaxWaiverAttributes)
	if err != nil {
		return nil, fmt.Errorf("read waivers: %w", err)
	}
	defer rows.Close()
	var out []provisioncontract.Waiver
	for rows.Next() {
		var addr, attr string
		if err := rows.Scan(&addr, &attr); err != nil {
			return nil, fmt.Errorf("scan waiver: %w", err)
		}
		if n := len(out); n > 0 && out[n-1].Address == addr {
			out[n-1].Attributes = append(out[n-1].Attributes, attr)
			continue
		}
		out = append(out, provisioncontract.Waiver{Address: addr, Attributes: []string{attr}})
	}
	return out, rows.Err()
}

// loadPendingOps 栈上待处理的状态操作清单（按种类、地址升序）：计划类运行把它带下去。
func loadPendingOps(ctx context.Context, tx pgx.Tx, stackID string) ([]provisioncontract.StateOp, error) {
	rows, err := tx.Query(ctx, `
		SELECT kind, address, external_id FROM provision_state_op
		WHERE stack_id = $1 AND status = `+quote(opPending)+`
		ORDER BY kind, address LIMIT $2`, stackID, provisioncontract.MaxStateOps)
	if err != nil {
		return nil, fmt.Errorf("read state operations: %w", err)
	}
	defer rows.Close()
	var ops []provisioncontract.StateOp
	var kind, address, external string
	_, err = pgx.ForEachRow(rows, []any{&kind, &address, &external}, func() error {
		ops = append(ops, provisioncontract.StateOp{Kind: kind, Address: address, ExternalID: external})
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("scan state operations: %w", err)
	}
	return ops, nil
}

// loadPlan 读执行类运行要执行的计划与它的计划文件（挂在生成它的计划类运行上）；计划不存在返回 nil
// （Build 判为「要执行的计划不存在」）。变更集解不开的标为 Corrupt，同样交给 Build 置为失败。
func loadPlan(ctx context.Context, tx pgx.Tx, run *biz.QueuedRun) (*biz.PlanMaterial, error) {
	p := &biz.PlanMaterial{}
	var (
		sum       *string
		size      *int64
		content   []byte
		changeset []byte
		cs        provisioncontract.ChangeSet
	)
	err := tx.QueryRow(ctx, `
		SELECT p.id::text, p.status, COALESCE(p.apply_run_id::text, ''), p.recovery_epoch, p.changeset_digest,
		       COALESCE(p.drift_digest, ''), b.sha256, b.size::bigint, b.content, p.state_ops, p.changeset
		FROM provision_plan p
		LEFT JOIN provision_run_blob b ON b.run_id = p.run_id AND b.kind = `+quote(blobPlanFile)+`
		WHERE p.id = $1 AND p.stack_id = $2`, run.PlanID, run.StackID,
	).Scan(&p.ID, &p.Status, &p.ApplyRunID, &p.RecoveryEpoch, &p.ChangeSetDigest, &p.DriftDigest, &sum, &size, &content,
		&p.StateOps, &changeset)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read plan: %w", err)
	}
	if json.Unmarshal(changeset, &cs) != nil {
		p.Corrupt = true // 确定性的数据错误：由 Build 判为无法派发
	} else {
		p.StateOnly = cs.StateOnly()
	}
	if sum != nil && size != nil {
		p.File = &biz.Blob{SHA256: *sum, Size: *size, Content: content}
	}
	return p, nil
}

// loadSources 读修订引用的下层栈的当前状态序号与当前状态版本的输出，以及修订固化引用时那一版状态版本的输出
// （只读核对 / 状态同步在输出已经变化时用它）。引用清单解析不了时返回空表（Build 会因修订不合法而判为无法派发）。
func loadSources(ctx context.Context, tx pgx.Tx, refsJSON []byte) (map[string]*biz.SourceState, error) {
	var refs []provisioncontract.ReferenceSnapshot
	if json.Unmarshal(refsJSON, &refs) != nil {
		refs = nil // 解析不了由 Build 报出，这里只是没有可读的下层栈
	}
	ids := make([]string, 0, len(refs))
	for i := range refs {
		if idgen.IsUUID(refs[i].SourceStackID) {
			ids = append(ids, refs[i].SourceStackID)
		}
	}
	if len(ids) == 0 {
		return nil, nil
	}
	rows, err := tx.Query(ctx, `
		SELECT s.id::text, s.state_serial, v.outputs
		FROM provision_stack s
		LEFT JOIN provision_state_version v ON v.stack_id = s.id AND v.serial = s.state_serial
		WHERE s.id = ANY($1::uuid[]) AND s.delete_time IS NULL`, ids)
	if err != nil {
		return nil, fmt.Errorf("read referenced stacks: %w", err)
	}
	out := make(map[string]*biz.SourceState, len(ids))
	var id string
	src := biz.SourceState{}
	_, err = pgx.ForEachRow(rows, []any{&id, &src.StateSerial, &src.Outputs}, func() error {
		cp := src
		out[id] = &cp
		src.Outputs = nil
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("scan referenced stacks: %w", err)
	}
	// 固化时的那一版：按（下层栈, 修订记下的状态序号）逐对取；已删除的下层栈不在 out 里，不取。
	frozenIDs := make([]string, 0, len(refs))
	frozenSerials := make([]int64, 0, len(refs))
	for i := range refs {
		if src, ok := out[refs[i].SourceStackID]; ok && refs[i].StateSerial > 0 {
			frozenIDs = append(frozenIDs, refs[i].SourceStackID)
			frozenSerials = append(frozenSerials, refs[i].StateSerial)
			src.FrozenSerial = refs[i].StateSerial
		}
	}
	if len(frozenIDs) == 0 {
		return out, nil
	}
	rows, err = tx.Query(ctx, `
		SELECT v.stack_id::text, v.serial, v.outputs
		FROM provision_state_version v
		WHERE (v.stack_id, v.serial) IN (SELECT * FROM unnest($1::uuid[], $2::bigint[]))`, frozenIDs, frozenSerials)
	if err != nil {
		return nil, fmt.Errorf("read frozen state versions: %w", err)
	}
	var serial int64
	var outputs []byte
	_, err = pgx.ForEachRow(rows, []any{&id, &serial, &outputs}, func() error {
		if src := out[id]; src != nil && src.FrozenSerial == serial {
			src.FrozenOutputs = outputs
		}
		outputs = nil
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("scan frozen state versions: %w", err)
	}
	return out, nil
}

// failRun 把一条永远无法派发的排队中的运行置为失败（节点从未拿到它，没有领取令牌）。
func failRun(ctx context.Context, tx pgx.Tx, runID string, f *biz.Failure) error {
	if _, err := tx.Exec(ctx, `
		UPDATE provision_run SET status = `+sqlFailed+`, outcome = $2, error = $3, finish_time = now()
		WHERE id = $1 AND status = `+sqlQueued, runID, f.Outcome, f.Reason); err != nil {
		return fmt.Errorf("fail run: %w", err)
	}
	return nil
}

// lockStack 条件更新拿栈锁：未加锁、在途运行是这一条、未删除、（会写状态的运行）围栏期已过才成功，
// 围栏令牌加一并返回。条件不成立返回 ok = false——从不抢占已有的锁。
func lockStack(ctx context.Context, tx pgx.Tx, run *biz.QueuedRun, lease time.Duration) (fence int64, ok bool, err error) {
	var serial int64
	err = tx.QueryRow(ctx, `
		UPDATE provision_stack
		SET lock_run_id = $2, lock_token = lock_token + 1, lock_until = now() + $3 * interval '1 second'
		WHERE id = $1 AND lock_run_id IS NULL AND active_run_id = $2 AND delete_time IS NULL
		  AND (NOT $4::boolean OR fence_until IS NULL OR fence_until <= now())
		RETURNING lock_token, state_serial`,
		run.StackID, run.ID, seconds(lease), provisioncontract.RunWritesState(run.Kind),
	).Scan(&fence, &serial)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("lock stack: %w", err)
	}
	if serial != run.BaseSerial {
		// 栈行自准入判定起一直被本事务锁着，序号不可能变；真的不一致说明前提被破坏，回滚而不是带着错的基线派发。
		return 0, false, fmt.Errorf("stack %s state serial changed under lock: %d != %d", run.StackID, serial, run.BaseSerial)
	}
	return fence, true, nil
}

// markRunning 把运行置为执行中：节点、领取令牌、租约、围栏令牌、开始时间与最迟结束时间（数据库时钟）。
// credSeconds > 0 = 这次运行接下来会拿到一份有效期这么长的临时凭据：在同一事务里记下它最迟何时失效
// （数据库时钟 + 有效期 + 余量），先于向云发出签发请求——之后无论引擎在哪一步出事，栈的围栏期都覆盖得到。
func markRunning(ctx context.Context, tx pgx.Tx, run *biz.QueuedRun, in biz.ClaimInput, fence int64, credSeconds int32) error {
	tag, err := tx.Exec(ctx, `
		UPDATE provision_run
		SET status = `+sqlRunning+`, runner_id = $2, lease_token = $3, fence_token = $4,
		    lease_until = now() + $5 * interval '1 second', start_time = now(),
		    deadline_time = now() + (timeout_s + $6) * interval '1 second',
		    cred_expire_time = CASE WHEN $7::int > 0 THEN now() + ($7::int + $8::int) * interval '1 second' END
		WHERE id = $1 AND status = `+sqlQueued,
		run.ID, in.RunnerID, in.LeaseToken, fence, seconds(in.Lease), seconds(in.StopGrace),
		credSeconds, provisioncontract.STSExpiryMarginSeconds)
	if err != nil {
		return fmt.Errorf("mark run running: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("mark run running: run %s is no longer queued", run.ID)
	}
	return nil
}
