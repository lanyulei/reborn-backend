package data

import (
	"context"
	"errors"
	"fmt"

	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"

	"github.com/jackc/pgx/v5"
)

// lockRun 锁定运行行并读出上报 / 结束判定要用的列；不存在返回 biz.ErrNotFound。
func lockRun(ctx context.Context, tx pgx.Tx, runID string) (cur biz.RunState, stackID string, err error) {
	err = tx.QueryRow(ctx, `
		SELECT status, kind, outcome, COALESCE(runner_id::text, ''), COALESCE(lease_token, ''),
		       log_seq, log_bytes, log_truncated, event_seq, stop_requested, COALESCE(stack_id::text, '')
		FROM provision_run WHERE id = $1 FOR UPDATE`, runID,
	).Scan(&cur.Status, &cur.Kind, &cur.Outcome, &cur.RunnerID, &cur.LeaseToken,
		&cur.LogSeq, &cur.LogBytes, &cur.LogTruncated, &cur.EventSeq, &cur.StopRequested, &stackID)
	if errors.Is(err, pgx.ErrNoRows) {
		return cur, "", biz.ErrNotFound
	}
	if err != nil {
		return cur, "", fmt.Errorf("lock run: %w", err)
	}
	return cur, stackID, nil
}

// Peek implements biz.ProgressRepo（不加锁的快照）。
func (r *runRepo) Peek(ctx context.Context, runID string) (biz.RunState, error) {
	var cur biz.RunState
	err := r.data.Pool.QueryRow(ctx, `
		SELECT status, kind, outcome, COALESCE(runner_id::text, ''), COALESCE(lease_token, ''),
		       log_seq, log_bytes, log_truncated, event_seq, stop_requested
		FROM provision_run WHERE id = $1`, runID,
	).Scan(&cur.Status, &cur.Kind, &cur.Outcome, &cur.RunnerID, &cur.LeaseToken,
		&cur.LogSeq, &cur.LogBytes, &cur.LogTruncated, &cur.EventSeq, &cur.StopRequested)
	if errors.Is(err, pgx.ErrNoRows) {
		return cur, biz.ErrNotFound
	}
	if err != nil {
		return cur, fmt.Errorf("peek run: %w", err)
	}
	return cur, nil
}

// Report implements biz.ProgressRepo。锁的顺序与其它路径一致：先运行行，再栈行。
func (r *runRepo) Report(ctx context.Context, runID string, decide func(cur biz.RunState) (*biz.ReportMutation, error)) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		cur, stackID, err := lockRun(ctx, tx, runID)
		if err != nil {
			return err
		}
		m, err := decide(cur)
		if err != nil {
			return err
		}
		if n := len(m.Chunks); n > 0 {
			seqs, contents := make([]int64, n), make([]string, n)
			for i := range m.Chunks {
				seqs[i], contents[i] = m.Chunks[i].Seq, m.Chunks[i].Content
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO provision_run_log (run_id, seq, content)
				SELECT $1, u.seq, u.content FROM unnest($2::bigint[], $3::text[]) AS u(seq, content)
				ON CONFLICT DO NOTHING`, runID, seqs, contents); err != nil {
				return fmt.Errorf("insert run log: %w", err)
			}
		}
		if n := len(m.Events); n > 0 {
			seqs, elapsed := make([]int64, n), make([]int64, n)
			addrs, actions, phases, msgs := make([]string, n), make([]string, n), make([]string, n), make([]string, n)
			for i := range m.Events {
				e := &m.Events[i]
				seqs[i], addrs[i], actions[i], phases[i], msgs[i], elapsed[i] = e.Seq, e.Address, e.Action, e.Phase, e.Message, e.ElapsedMillis
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO provision_run_event (run_id, seq, address, action, phase, message, elapsed_millis)
				SELECT $1, u.seq, u.address, u.action, u.phase, u.message, u.elapsed
				FROM unnest($2::bigint[], $3::text[], $4::text[], $5::text[], $6::text[], $7::bigint[])
				     AS u(seq, address, action, phase, message, elapsed)
				ON CONFLICT DO NOTHING`, runID, seqs, addrs, actions, phases, msgs, elapsed); err != nil {
				return fmt.Errorf("insert run events: %w", err)
			}
		}
		if _, err := tx.Exec(ctx, `
			UPDATE provision_run
			SET log_seq = $2, log_bytes = $3, log_truncated = $4, event_seq = $5,
			    lease_until = now() + $6 * interval '1 second'
			WHERE id = $1`,
			runID, m.LogSeq, m.LogBytes, m.LogTruncated, m.EventSeq, seconds(m.Lease)); err != nil {
			return fmt.Errorf("update run progress: %w", err)
		}
		// 栈锁的租约跟着运行的租约一起续：两者同时到期，清扫释放锁时运行必然也已失联。
		// 不属于栈的运行（模板校验）stackID 为空：NULLIF 让这条更新不碰任何行。
		if _, err := tx.Exec(ctx, `
			UPDATE provision_stack SET lock_until = now() + $3 * interval '1 second'
			WHERE id = NULLIF($1, '')::uuid AND lock_run_id = $2`, stackID, runID, seconds(m.Lease)); err != nil {
			return fmt.Errorf("renew stack lock: %w", err)
		}
		return nil
	})
}

// Finish implements biz.ProgressRepo：落终态、存计划文件、释放栈锁，同一事务。
func (r *runRepo) Finish(ctx context.Context, runID string, decide func(cur biz.RunState) (*biz.FinishMutation, error)) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		cur, stackID, err := lockRun(ctx, tx, runID)
		if err != nil {
			return err
		}
		m, err := decide(cur)
		if err != nil || m == nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE provision_run
			SET status = $2, outcome = $3, applied = $4, error = $5, result = $6::jsonb, drift = $7::jsonb,
			    changeset = $8::jsonb, changeset_digest = $9, finish_time = now(), executor_image = $10
			WHERE id = $1`,
			runID, m.Status, m.Outcome, m.Applied, m.Error, jsonArg(m.Result), jsonArg(m.Drift),
			jsonArg(m.ChangeSet), dbx.NilIfEmpty(m.ChangeSetDigest), m.ExecutorImage); err != nil {
			return fmt.Errorf("finish run: %w", err)
		}
		if f := m.PlanFile; f != nil {
			if _, err := tx.Exec(ctx, `
				INSERT INTO provision_run_blob (run_id, kind, sha256, size, content)
				VALUES ($1, `+quote(blobPlanFile)+`, $2, $3, $4)`, runID, f.SHA256, f.Size, f.Content); err != nil {
				return fmt.Errorf("store plan file: %w", err)
			}
		}
		return releaseStackLock(ctx, tx, stackID, runID)
	})
}

// releaseStackLock 释放这次运行持有的栈锁（锁已不在它手里时是空操作）。围栏令牌不动：下一次加锁时递增。
// 不属于栈的运行（模板校验）stackID 为空：没有栈锁可放，直接返回——空串转不成 uuid，执行下去会让整个结束事务回滚。
func releaseStackLock(ctx context.Context, tx pgx.Tx, stackID, runID string) error {
	if stackID == "" {
		return nil
	}
	if _, err := tx.Exec(ctx, `
		UPDATE provision_stack SET lock_run_id = NULL, lock_until = NULL
		WHERE id = $1 AND lock_run_id = $2`, stackID, runID); err != nil {
		return fmt.Errorf("release stack lock: %w", err)
	}
	return nil
}

// jsonArg jsonb 实参：nil → NULL，否则按文本传入（由语句里的 ::jsonb 转换）。
func jsonArg(raw []byte) any {
	if raw == nil {
		return nil
	}
	return string(raw)
}
