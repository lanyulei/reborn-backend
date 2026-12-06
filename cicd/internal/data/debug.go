package data

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/lanyulei/reborn/backend/cicd/internal/biz"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"

	"github.com/jackc/pgx/v5"
)

var _ biz.DebugRepo = (*debugRepo)(nil)

// debugRepo 调试会话的落账（cicd_debug_session / cicd_debug_record；表由 core 的迁移 0133 建，引擎与 core 都读写）。
type debugRepo struct {
	data *Data
}

// NewDebugRepo new a debugRepo.
func NewDebugRepo(data *Data) *debugRepo { return &debugRepo{data: data} }

// 会话状态字面量拼进语句，取值只来自 kit/cicdcontract。
var (
	sqlDebugPending  = strconv.Itoa(int(cc.DebugPending))
	sqlDebugAttached = strconv.Itoa(int(cc.DebugAttached))
	sqlDebugOpen     = strconv.Itoa(int(cc.DebugOpen))
	sqlDebugClosed   = strconv.Itoa(int(cc.DebugClosed))
)

// PendingForRunner implements biz.DebugRepo.
func (r *debugRepo) PendingForRunner(ctx context.Context, runnerID string) ([]cc.DebugSessionRef, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT id::text, job_id::text FROM cicd_debug_session
		 WHERE status = `+sqlDebugPending+` AND runner_id = $1 AND create_time > now() - make_interval(secs => $2::float8) ORDER BY create_time`,
		runnerID, cc.DebugPendingTTL.Seconds())
	if err != nil {
		return nil, fmt.Errorf("list pending debug sessions: %w", err)
	}
	refs, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (cc.DebugSessionRef, error) {
		var ref cc.DebugSessionRef
		err := row.Scan(&ref.ID, &ref.JobID)
		return ref, err
	})
	if err != nil {
		return nil, fmt.Errorf("list pending debug sessions: %w", err)
	}
	return refs, nil
}

// Attach implements biz.DebugRepo：单语句条件更新，状态不对 / 节点不对都算不存在。
func (r *debugRepo) Attach(ctx context.Context, id, runnerID, engineAddr string) (*biz.DebugSession, error) {
	var s biz.DebugSession
	err := r.data.Pool.QueryRow(ctx,
		`UPDATE cicd_debug_session SET status = `+sqlDebugAttached+`, engine_addr = $3, start_time = now(), touch_time = now()
		 WHERE id = $1 AND runner_id = $2 AND status = `+sqlDebugPending+`
		 RETURNING id::text, job_id::text, run_id::text, project_id::text, user_id::text`, id, runnerID, engineAddr).
		Scan(&s.ID, &s.JobID, &s.RunID, &s.ProjectID, &s.UserID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, biz.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("attach debug session: %w", err)
	}
	return &s, nil
}

// Open implements biz.DebugRepo.
func (r *debugRepo) Open(ctx context.Context, id string) (bool, error) {
	tag, err := r.data.Pool.Exec(ctx,
		`UPDATE cicd_debug_session SET status = `+sqlDebugOpen+`, touch_time = now() WHERE id = $1 AND status = `+sqlDebugAttached, id)
	if err != nil {
		return false, fmt.Errorf("open debug session: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// Touch implements biz.DebugRepo.
func (r *debugRepo) Touch(ctx context.Context, id string) error {
	if _, err := r.data.Pool.Exec(ctx, `UPDATE cicd_debug_session SET touch_time = now() WHERE id = $1 AND status < `+sqlDebugClosed, id); err != nil {
		return fmt.Errorf("touch debug session: %w", err)
	}
	return nil
}

// Close implements biz.DebugRepo.
func (r *debugRepo) Close(ctx context.Context, id, reason string, bytesIn, bytesOut int64) error {
	if _, err := r.data.Pool.Exec(ctx,
		`UPDATE cicd_debug_session SET status = `+sqlDebugClosed+`, end_time = now(), touch_time = now(), end_reason = $2, bytes_in = $3, bytes_out = $4
		 WHERE id = $1 AND status < `+sqlDebugClosed, id, reason, bytesIn, bytesOut); err != nil {
		return fmt.Errorf("close debug session: %w", err)
	}
	return nil
}

// Record implements biz.DebugRepo：追加一块录制并更新会话的录制标记（同一事务；与 k8s 的 k8s_exec_record 同形）。
func (r *debugRepo) Record(ctx context.Context, id string, seq int, data []byte, truncated bool) error {
	return pgx.BeginFunc(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if len(data) > 0 {
			if _, err := tx.Exec(ctx,
				`INSERT INTO cicd_debug_record (session_id, seq, data) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`, id, seq, data); err != nil {
				return fmt.Errorf("write debug record: %w", err)
			}
		}
		if _, err := tx.Exec(ctx,
			`UPDATE cicd_debug_session SET recorded = recorded OR $2, record_truncated = record_truncated OR $3 WHERE id = $1`,
			id, len(data) > 0, truncated); err != nil {
			return fmt.Errorf("mark debug record: %w", err)
		}
		return nil
	})
}

// Sweep implements biz.DebugRepo：两条语句各自幂等。
func (r *debugRepo) Sweep(ctx context.Context) (int, error) {
	pending, err := r.data.Pool.Exec(ctx,
		`UPDATE cicd_debug_session SET status = `+sqlDebugClosed+`, end_time = now(), end_reason = $1
		 WHERE status = `+sqlDebugPending+` AND create_time < now() - make_interval(secs => $2::float8)`,
		cc.DebugEndDetachTimeout, cc.DebugPendingTTL.Seconds())
	if err != nil {
		return 0, fmt.Errorf("sweep pending debug sessions: %w", err)
	}
	stale, err := r.data.Pool.Exec(ctx,
		`UPDATE cicd_debug_session SET status = `+sqlDebugClosed+`, end_time = now(), end_reason = $1
		 WHERE status IN (`+sqlDebugAttached+`, `+sqlDebugOpen+`) AND touch_time < now() - make_interval(secs => $2::float8)`,
		cc.DebugEndError, (3 * cc.DebugTouchInterval).Seconds())
	if err != nil {
		return 0, fmt.Errorf("sweep stale debug sessions: %w", err)
	}
	return int(pending.RowsAffected() + stale.RowsAffected()), nil
}
