package data

import (
	"context"
	"errors"
	"fmt"

	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"

	"github.com/jackc/pgx/v5"
)

var (
	_ biz.StateRepo   = (*stateRepo)(nil)
	_ biz.PlanRepo    = (*stateRepo)(nil)
	_ biz.PendingRepo = (*stateRepo)(nil)
)

// ukStateVersionSerial 状态版本的序号唯一索引：两次并发写入撞上同一序号时的最后一道防线。
const ukStateVersionSerial = "uk_provision_state_version_serial"

// stateRepo 状态版本、资源清单、未采纳状态的读写，以及计划变更集的只读访问。
type stateRepo struct {
	data *Data
}

// NewStateRepo new a stateRepo.
func NewStateRepo(data *Data) *stateRepo { return &stateRepo{data: data} }

// Snapshot implements biz.StateRepo：一条语句读运行、它的栈与栈当前状态版本的元数据（同一快照，互相一致）。
func (r *stateRepo) Snapshot(ctx context.Context, runID string) (*biz.StateContext, error) {
	sc := &biz.StateContext{}
	var (
		execSerial *int64
		sum        *string
	)
	err := r.data.Pool.QueryRow(ctx, `
		SELECT r.status, r.kind, COALESCE(r.runner_id::text, ''), COALESCE(r.lease_token, ''), r.base_serial,
		       COALESCE(r.plan_id::text, ''),
		       s.id::text, COALESCE(s.lock_run_id::text, ''), s.lock_token,
		       s.lock_until IS NOT NULL AND s.lock_until > now(), s.state_serial, s.state_lineage,
		       v.executor_serial, v.sha256
		FROM provision_run r
		JOIN provision_stack s ON s.id = r.stack_id
		LEFT JOIN provision_state_version v ON v.stack_id = s.id AND v.serial = s.state_serial
		WHERE r.id = $1`, runID,
	).Scan(&sc.RunStatus, &sc.Kind, &sc.RunnerID, &sc.LeaseToken, &sc.BaseSerial, &sc.PlanID,
		&sc.StackID, &sc.LockRunID, &sc.LockToken, &sc.LockLive, &sc.StateSerial, &sc.Lineage,
		&execSerial, &sum)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, biz.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("query state context: %w", err)
	}
	if execSerial != nil && sum != nil {
		sc.Current = &biz.VersionMeta{ExecutorSerial: *execSerial, SHA256: *sum}
	}
	return sc, nil
}

// Version implements biz.StateRepo.
func (r *stateRepo) Version(ctx context.Context, stackID string, serial int64) (*biz.Blob, error) {
	b := &biz.Blob{}
	err := r.data.Pool.QueryRow(ctx, `
		SELECT sha256, size::bigint, content FROM provision_state_version
		WHERE stack_id = $1 AND serial = $2`, stackID, serial,
	).Scan(&b.SHA256, &b.Size, &b.Content)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, biz.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("query state version: %w", err)
	}
	return b, nil
}

// Commit implements biz.StateRepo。栈行锁把同一个栈的状态写入串行化；锁内复核「栈锁仍在这次运行手里、围栏令牌
// 是当前值、租约未过期」与「状态序号还是核对时看到的那个」，两者都成立才追加版本。
func (r *stateRepo) Commit(ctx context.Context, c biz.StateCommit) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		var (
			held   bool
			serial int64
		)
		err := tx.QueryRow(ctx, `
			SELECT lock_run_id IS NOT DISTINCT FROM $2::uuid AND lock_token = $3 AND lock_until IS NOT NULL AND lock_until > now(),
			       state_serial
			FROM provision_stack WHERE id = $1 FOR UPDATE`, c.StackID, c.RunID, c.Fence,
		).Scan(&held, &serial)
		if errors.Is(err, pgx.ErrNoRows) {
			return biz.ErrLeaseLost
		}
		if err != nil {
			return fmt.Errorf("lock stack: %w", err)
		}
		if !held {
			return biz.ErrLeaseLost
		}
		if serial != c.ExpectSerial {
			return biz.ErrStateConflict
		}
		return writeVersion(ctx, tx, c.StackID, c.RunID, serial+1, &c.Version)
	})
}

// writeVersion 追加一个状态版本并让栈指向它：插入版本行、更新栈的序号 / 谱系 / 资源数、整体重写资源清单。
// 调用方须已持有栈行锁。runID 为空 = 不是某次运行写入的（采纳未采纳状态）。撞上序号唯一索引返回 biz.ErrStateConflict。
func writeVersion(ctx context.Context, tx pgx.Tx, stackID, runID string, serial int64, v *biz.NewVersion) error {
	count := len(v.Resources)
	if _, err := tx.Exec(ctx, `
		INSERT INTO provision_state_version
			(id, stack_id, serial, executor_serial, lineage, sha256, size, resource_count, outputs, content, run_id, origin)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb, $10, $11, COALESCE(NULLIF($12, ''), 'run'))`,
		v.ID, stackID, serial, v.ExecutorSerial, v.Lineage, v.SHA256, v.Size, count, string(v.Outputs), v.Content,
		dbx.NilIfEmpty(runID), v.Origin); err != nil {
		if dbx.IsUniqueViolation(err, ukStateVersionSerial) {
			return biz.ErrStateConflict
		}
		return fmt.Errorf("insert state version: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE provision_stack SET state_serial = $2, state_lineage = $3, resource_count = $4, update_time = now()
		WHERE id = $1`, stackID, serial, v.Lineage, count); err != nil {
		return fmt.Errorf("update stack state serial: %w", err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM provision_stack_resource WHERE stack_id = $1`, stackID); err != nil {
		return fmt.Errorf("clear stack resources: %w", err)
	}
	if count == 0 {
		return nil
	}
	rows := make([]stackResourceRow, count)
	for i := range v.Resources {
		res := &v.Resources[i]
		rows[i] = stackResourceRow{Address: res.Address, Type: res.Type, Provider: res.Provider, ExternalID: res.ExternalID, DependsOn: res.DependsOn}
		if rows[i].DependsOn == nil {
			rows[i].DependsOn = []string{}
		}
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO provision_stack_resource (stack_id, address, type, provider, external_id, depends_on)
		SELECT $1, x.address, x.type, x.provider, x.external_id, x.depends_on
		FROM jsonb_to_recordset($2::jsonb) AS x(address text, type text, provider text, external_id text, depends_on text[])`,
		stackID, dbx.JSON[[]stackResourceRow]{V: rows}); err != nil {
		return fmt.Errorf("insert stack resources: %w", err)
	}
	return nil
}

// stackResourceRow provision_stack_resource 一行的 JSON 形状（整批写入用）。
type stackResourceRow struct {
	Address    string   `json:"address"`
	Type       string   `json:"type"`
	Provider   string   `json:"provider"`
	ExternalID string   `json:"external_id"`
	DependsOn  []string `json:"depends_on"`
}

// ChangeSet implements biz.PlanRepo.
func (r *stateRepo) ChangeSet(ctx context.Context, planID string) ([]byte, error) {
	var raw []byte
	err := r.data.Pool.QueryRow(ctx, `SELECT changeset FROM provision_plan WHERE id = $1`, planID).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, biz.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("query plan change set: %w", err)
	}
	return raw, nil
}

// PendingRun implements biz.PendingRepo。接收期按数据库时钟：开始后 24 小时内，或运行的最迟结束时间后 1 小时内，
// 取较晚者（时限接近 24 小时的运行收尾时也来得及交回最终状态）。
// 不属于栈的运行（模板校验，stack_id 为 NULL）没有状态可交回：按不存在处理，而不是让 NULL 扫描报错。
func (r *stateRepo) PendingRun(ctx context.Context, runID string) (*biz.PendingRun, error) {
	p := &biz.PendingRun{}
	err := r.data.Pool.QueryRow(ctx, `
		SELECT stack_id::text, COALESCE(runner_id::text, ''), COALESCE(lease_token, ''),
		       start_time IS NOT NULL
		         AND now() < GREATEST(start_time + interval '24 hours', deadline_time + interval '1 hour')
		FROM provision_run WHERE id = $1 AND stack_id IS NOT NULL`, runID,
	).Scan(&p.StackID, &p.RunnerID, &p.LeaseToken, &p.Open)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, biz.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("query run: %w", err)
	}
	return p, nil
}

// SavePending implements biz.PendingRepo：(run_id, sha256) 唯一，重复入库是空操作；同一运行已有 limit 份时不再收。
// 一条语句里数份数并插入：并发上传时可能多收一两份（各自的快照里都还没到上限），上限只为封住无限增长，
// 不要求分毫不差。
func (r *stateRepo) SavePending(ctx context.Context, p biz.PendingState, limit int) error {
	var inserted, duplicate bool
	if err := r.data.Pool.QueryRow(ctx, `
		WITH ins AS (
			INSERT INTO provision_pending_state
				(id, stack_id, run_id, reason, lineage, executor_serial, sha256, size, resource_count, content)
			SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10
			WHERE (SELECT count(*) FROM provision_pending_state WHERE run_id = $3) < $11
			ON CONFLICT (run_id, sha256) DO NOTHING
			RETURNING 1
		)
		SELECT EXISTS (SELECT 1 FROM ins),
		       EXISTS (SELECT 1 FROM provision_pending_state WHERE run_id = $3 AND sha256 = $7)`,
		p.ID, p.StackID, p.RunID, p.Reason, p.Lineage, p.ExecutorSerial, p.SHA256, p.Size, p.ResourceCount, p.Content, limit,
	).Scan(&inserted, &duplicate); err != nil {
		return fmt.Errorf("insert pending state: %w", err)
	}
	if !inserted && !duplicate {
		return fmt.Errorf("%w: this run already has %d pending states", biz.ErrStateRejected, limit)
	}
	return nil
}

// AdoptNext implements biz.PendingRepo。一个事务：选一份已批准采纳的未采纳状态（FOR UPDATE OF p SKIP LOCKED，
// 多实例不会取到同一份；栈此刻有锁或有在途运行的不选，不占着队首）→ 锁栈行并复核 → decide → 落库。
// 锁的顺序是先未采纳状态行、再栈行；其它路径不会在持有栈行锁时去锁未采纳状态行。
func (r *stateRepo) AdoptNext(ctx context.Context, skip []string, decide func(a biz.Adoption) (biz.AdoptDecision, error)) (id string, found bool, err error) {
	err = dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		a := biz.Adoption{}
		err := tx.QueryRow(ctx, `
			SELECT p.id::text, p.stack_id::text, p.sha256, p.content
			FROM provision_pending_state p
			JOIN provision_stack s ON s.id = p.stack_id
			WHERE p.status = `+sqlApproved+` AND NOT (p.id = ANY($1::uuid[]))
			  AND s.lock_run_id IS NULL AND s.active_run_id IS NULL AND s.delete_time IS NULL
			ORDER BY p.review_time NULLS FIRST, p.id
			LIMIT 1
			FOR UPDATE OF p SKIP LOCKED`, dbx.TextArray(skip),
		).Scan(&a.ID, &a.StackID, &a.SHA256, &a.Content)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("select approved pending state: %w", err)
		}
		id, found = a.ID, true

		var (
			free       bool
			execSerial *int64
			sum        *string
		)
		if err := tx.QueryRow(ctx, `
			SELECT lock_run_id IS NULL AND active_run_id IS NULL AND delete_time IS NULL, state_serial, state_lineage
			FROM provision_stack WHERE id = $1 FOR UPDATE`, a.StackID,
		).Scan(&free, &a.StateSerial, &a.Lineage); err != nil {
			return fmt.Errorf("lock stack: %w", err)
		}
		if !free {
			return nil // 选行之后栈又被占用：这一份留待下轮
		}
		err = tx.QueryRow(ctx, `
			SELECT executor_serial, sha256 FROM provision_state_version WHERE stack_id = $1 AND serial = $2`,
			a.StackID, a.StateSerial).Scan(&execSerial, &sum)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
		case err != nil:
			return fmt.Errorf("query current state version: %w", err)
		default:
			a.Current = &biz.VersionMeta{ExecutorSerial: *execSerial, SHA256: *sum}
		}

		d, err := decide(a)
		if err != nil {
			return err
		}
		status := sqlAdopted
		if d.Version == nil && d.Fail != "" {
			status = sqlAdoptFail
		}
		if d.Version != nil {
			if err := writeVersion(ctx, tx, a.StackID, "", a.StateSerial+1, d.Version); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx, `
			UPDATE provision_pending_state SET status = `+status+`, reason = CASE WHEN $2 <> '' THEN $2 ELSE reason END
			WHERE id = $1`, a.ID, d.Fail); err != nil {
			return fmt.Errorf("settle pending state: %w", err)
		}
		return nil
	})
	if err != nil {
		// id 原样带回：调用方据此在本轮跳过这一份。
		return id, false, err
	}
	return id, found, nil
}

// 编译期断言：恢复申请的领取也由状态仓储实现（与采纳共用 writeVersion）。
var _ biz.RestoreRepo = (*stateRepo)(nil)

// RestoreNext implements biz.RestoreRepo。一个事务：不加锁地选一份已批准的恢复申请（栈此刻有锁或有在途运行的
// 不选）→ 锁栈行并复核空闲 → 锁申请行并复核仍是已批准 → 读当前版本的元数据与源版本的内容 → decide → 落库。
// 加锁顺序是先栈行、再申请行，与 core 的审批 / 取消一致（它们也是先锁栈行再改申请行），不会互相死锁。
func (r *stateRepo) RestoreNext(ctx context.Context, skip []string, decide func(j biz.Restoration) (biz.RestoreDecision, error)) (id string, found bool, err error) {
	err = dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		j := biz.Restoration{}
		err := tx.QueryRow(ctx, `
			SELECT q.id::text, q.stack_id::text, q.serial, q.sha256
			FROM provision_state_restore q
			JOIN provision_stack s ON s.id = q.stack_id
			WHERE q.status = `+sqlRestoreApproved+` AND NOT (q.id = ANY($1::uuid[]))
			  AND s.lock_run_id IS NULL AND s.active_run_id IS NULL AND s.delete_time IS NULL
			ORDER BY q.review_time NULLS FIRST, q.id
			LIMIT 1`, dbx.TextArray(skip),
		).Scan(&j.ID, &j.StackID, &j.Serial, &j.SHA256)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("select approved state restore: %w", err)
		}
		id, found = j.ID, true

		var free bool
		if err := tx.QueryRow(ctx, `
			SELECT lock_run_id IS NULL AND active_run_id IS NULL AND delete_time IS NULL, state_serial, state_lineage
			FROM provision_stack WHERE id = $1 FOR UPDATE`, j.StackID,
		).Scan(&free, &j.StateSerial, &j.Lineage); err != nil {
			return fmt.Errorf("lock stack: %w", err)
		}
		if !free {
			return nil // 选行之后栈又被占用：这一份留待下轮
		}
		var approved bool
		if err := tx.QueryRow(ctx, `
			SELECT status = `+sqlRestoreApproved+` FROM provision_state_restore WHERE id = $1 FOR UPDATE`, j.ID,
		).Scan(&approved); err != nil {
			return fmt.Errorf("lock state restore: %w", err)
		}
		if !approved {
			return nil // 等栈行锁的时候已被别的实例恢复，或被取消
		}

		var (
			execSerial int64
			sum        string
		)
		err = tx.QueryRow(ctx, `
			SELECT executor_serial, sha256 FROM provision_state_version WHERE stack_id = $1 AND serial = $2`,
			j.StackID, j.StateSerial).Scan(&execSerial, &sum)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
		case err != nil:
			return fmt.Errorf("query current state version: %w", err)
		default:
			j.Current = &biz.VersionMeta{ExecutorSerial: execSerial, SHA256: sum}
		}
		src := &biz.Blob{}
		err = tx.QueryRow(ctx, `
			SELECT sha256, size::bigint, content FROM provision_state_version WHERE stack_id = $1 AND serial = $2`,
			j.StackID, j.Serial).Scan(&src.SHA256, &src.Size, &src.Content)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
		case err != nil:
			return fmt.Errorf("query state version to restore: %w", err)
		default:
			j.Source = src
		}

		d, err := decide(j)
		if err != nil {
			return err
		}
		status, result := sqlRestoreRestored, j.StateSerial
		switch {
		case d.Version != nil:
			result = j.StateSerial + 1
			if err := writeVersion(ctx, tx, j.StackID, "", result, d.Version); err != nil {
				return err
			}
		case d.Fail != "":
			status, result = sqlRestoreFailed, 0
		}
		if _, err := tx.Exec(ctx, `
			UPDATE provision_state_restore SET status = `+status+`, fail_reason = $2, result_serial = $3, done_time = now()
			WHERE id = $1`, j.ID, d.Fail, result); err != nil {
			return fmt.Errorf("settle state restore: %w", err)
		}
		return nil
	})
	if err != nil {
		return id, false, err
	}
	return id, found, nil
}
