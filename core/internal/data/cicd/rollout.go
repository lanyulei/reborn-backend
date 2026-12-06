package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"

	"github.com/jackc/pgx/v5"
)

// 渐进式发布（cicd_release.rollout，迁移 0134）：观察作业整体刷新进度，推进 / 中止只改 last_action 这一个键——
// 两条路径并发写同一行也不会互相覆盖。

// Rollout implements biz.RolloutRepo.
func (r *releaseRepo) Rollout(ctx context.Context, releaseID string) (*biz.RolloutSnapshot, error) {
	var raw []byte
	err := r.data.Pool.QueryRow(ctx, "SELECT rollout FROM cicd_release WHERE id = $1", releaseID).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, biz.ErrReleaseNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get cicd release rollout: %w", err)
	}
	if len(raw) == 0 {
		return nil, nil
	}
	var s biz.RolloutSnapshot
	if err := json.Unmarshal(raw, &s); err != nil {
		return nil, fmt.Errorf("decode cicd release rollout: %w", err)
	}
	return &s, nil
}

// RolloutPhases implements biz.RolloutRepo：只取阶段，不把整个快照读出来。
func (r *releaseRepo) RolloutPhases(ctx context.Context, releaseIDs []string) (map[string]string, error) {
	out := map[string]string{}
	if len(releaseIDs) == 0 {
		return out, nil
	}
	rows, err := r.data.Pool.Query(ctx,
		"SELECT id::text, COALESCE(rollout->>'phase', '') FROM cicd_release WHERE id = ANY($1::uuid[]) AND rollout IS NOT NULL", releaseIDs)
	if err != nil {
		return nil, fmt.Errorf("list cicd release rollout phases: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, phase string
		if err := rows.Scan(&id, &phase); err != nil {
			return nil, err
		}
		out[id] = phase
	}
	return out, rows.Err()
}

// SetRollout implements biz.RolloutRepo：写入观察到的进度，保留已有的 last_action。
func (r *releaseRepo) SetRollout(ctx context.Context, releaseID string, s *biz.RolloutSnapshot) error {
	snap := *s
	snap.LastAction = nil
	raw, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	if _, err := r.data.Pool.Exec(ctx,
		`UPDATE cicd_release SET rollout = CASE WHEN rollout ? 'last_action'
		   THEN $2::jsonb || jsonb_build_object('last_action', rollout->'last_action') ELSE $2::jsonb END
		 WHERE id = $1`, releaseID, raw); err != nil {
		return fmt.Errorf("set cicd release rollout: %w", err)
	}
	return nil
}

// SetRolloutAction implements biz.RolloutRepo：只改 last_action。
func (r *releaseRepo) SetRolloutAction(ctx context.Context, releaseID string, a *biz.RolloutAction) error {
	raw, err := json.Marshal(a)
	if err != nil {
		return err
	}
	if _, err := r.data.Pool.Exec(ctx,
		"UPDATE cicd_release SET rollout = jsonb_set(COALESCE(rollout, '{}'::jsonb), '{last_action}', $2::jsonb) WHERE id = $1", releaseID, raw); err != nil {
		return fmt.Errorf("set cicd release rollout action: %w", err)
	}
	return nil
}

// UnparkTx implements biz.RolloutRepo：等人推进的观察作业（external_ref 恰为 ref）立刻到期。attempt = 0 说明它没有
// 正被某个实例处理（领取时 attempt 加一、转入等待时归零）：正在处理的不动它的租约，由它自己看到新状态。
func (r *releaseRepo) UnparkTx(ctx context.Context, tx biz.Tx, jobID, ref string) (bool, error) {
	n, err := tx.Exec(ctx,
		"UPDATE cicd_run_job SET next_time = now() WHERE id = $1 AND kind = "+sqlJobKindPlat+" AND status = "+sqlJobWaitingX+" AND external_ref = $2 AND attempt = 0 AND next_time > now()",
		jobID, ref)
	if err != nil {
		return false, fmt.Errorf("unpark cicd rollout job: %w", err)
	}
	return n == 1, nil
}
