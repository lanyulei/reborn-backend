package data

import (
	"context"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/dbx"
)

var _ biz.AutoRollbackRepo = (*releaseRepo)(nil)

// 发布后自动回滚用到的状态 / 类型字面量（部分索引 idx_cicd_release_failed_finish 的谓词是 status = 5，查询里必须是同样的字面量）。
var (
	sqlReleaseFailed    = fmt.Sprint(cc.ReleaseFailed)
	sqlReleaseSucceeded = fmt.Sprint(cc.ReleaseSucceeded)
	sqlAutoRollbackKind = fmt.Sprint(cc.ReleaseDeploy) + ", " + fmt.Sprint(cc.ReleaseConfig)
)

// SetWatchTx implements biz.AutoRollbackRepo.
func (r *releaseRepo) SetWatchTx(ctx context.Context, tx biz.Tx, releaseID string, windowS int32) error {
	if _, err := tx.Exec(ctx, "UPDATE cicd_release SET watch_until = now() + make_interval(secs => $2::int) WHERE id = $1", releaseID, windowS); err != nil {
		return fmt.Errorf("set cicd release watch window: %w", err)
	}
	return nil
}

// ExpireWatches implements biz.AutoRollbackRepo.
func (r *releaseRepo) ExpireWatches(ctx context.Context) (int, error) {
	tag, err := r.data.Pool.Exec(ctx, "UPDATE cicd_release SET watch_until = NULL WHERE watch_until IS NOT NULL AND watch_until <= now()")
	if err != nil {
		return 0, fmt.Errorf("expire cicd release watch windows: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// Watching implements biz.AutoRollbackRepo（走部分索引 idx_cicd_release_watch 圈出观察集合，再按 ID 键集分页）。
func (r *releaseRepo) Watching(ctx context.Context, afterID string, limit int) ([]*biz.Release, error) {
	return r.list(ctx, "SELECT "+releaseColumns+` FROM cicd_release r
		 WHERE r.watch_until IS NOT NULL AND r.watch_until > now() AND r.status = `+sqlReleaseSucceeded+` AND r.auto_rollback_note IS NULL
		   AND ($1::uuid IS NULL OR r.id > $1::uuid)
		 ORDER BY r.id LIMIT $2`, dbx.NilIfEmpty(afterID), limit)
}

// ByRequest implements biz.AutoRollbackRepo.
func (r *releaseRepo) ByRequest(ctx context.Context, actor, requestID string) (*biz.Release, error) {
	items, err := r.list(ctx, "SELECT "+releaseColumns+" FROM cicd_release r WHERE r.actor = $1 AND r.request_id = $2::varchar LIMIT 1", actor, requestID)
	if err != nil || len(items) == 0 {
		return nil, err
	}
	return items[0], nil
}

// FailedCandidates implements biz.AutoRollbackRepo（走部分索引 idx_cicd_release_failed_finish）。
func (r *releaseRepo) FailedCandidates(ctx context.Context, lookbackS, limit int) ([]*biz.Release, error) {
	return r.list(ctx, "SELECT "+releaseColumns+` FROM cicd_release r JOIN cicd_environment e ON e.id = r.env_id
		 WHERE r.status = `+sqlReleaseFailed+` AND r.finish_time > now() - make_interval(secs => $1::int)
		   AND r.kind IN (`+sqlAutoRollbackKind+`) AND r.auto_rollback_note IS NULL AND r.rolled_back_by IS NULL AND r.auto_rollback_of IS NULL AND r.train_id IS NULL
		   AND e.auto_rollback >= `+fmt.Sprint(cc.AutoRollbackFailure)+` AND e.delete_time IS NULL
		 ORDER BY r.finish_time LIMIT $2`, lookbackS, limit)
}

// MarkTx implements biz.AutoRollbackRepo.
func (r *releaseRepo) MarkTx(ctx context.Context, tx biz.Tx, releaseID, rollbackID, note string) (bool, error) {
	n, err := tx.Exec(ctx,
		"UPDATE cicd_release SET auto_rollback_note = $3, rolled_back_by = $2, watch_until = NULL WHERE id = $1 AND auto_rollback_note IS NULL",
		releaseID, dbx.NilIfEmpty(rollbackID), note)
	if err != nil {
		return false, fmt.Errorf("mark cicd release auto rollback: %w", err)
	}
	if n == 0 || rollbackID == "" {
		return n == 1, nil
	}
	if _, err := tx.Exec(ctx, "UPDATE cicd_release SET auto_rollback_of = $2 WHERE id = $1 AND auto_rollback_of IS NULL", rollbackID, releaseID); err != nil {
		return false, fmt.Errorf("link cicd auto rollback release: %w", err)
	}
	return true, nil
}
