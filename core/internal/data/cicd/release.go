package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
)

var (
	_ biz.ReleaseRepo = (*releaseRepo)(nil)
	_ biz.BatchRepo   = (*releaseRepo)(nil)
)

type releaseRepo struct {
	data *basedata.Data
}

// NewReleaseRepo new a releaseRepo.
func NewReleaseRepo(data *basedata.Data) *releaseRepo { return &releaseRepo{data: data} }

const releaseColumns = `r.id::text, r.project_id::text, r.app_id::text, r.env_id::text, r.version_id::text, r.kind, r.trigger, r.actor::text, r.config, r.status, r.error,
	COALESCE(r.ticket_id::text, ''), r.ticket_number, r.change_ids, COALESCE(r.run_id::text, ''), COALESCE(r.previous_release_id::text, ''), COALESCE(r.request_id, ''),
	COALESCE(r.train_id::text, ''), r.batch, r.create_time, r.start_time, r.finish_time,
	COALESCE(r.auto_rollback_of::text, ''), COALESCE(r.rolled_back_by::text, ''), COALESCE(r.auto_rollback_note, ''), r.watch_until, r.gitops_commits`

func scanRelease(scan func(dest ...any) error) (*biz.Release, error) {
	var r biz.Release
	var cfg []byte
	var gitops []string
	if err := scan(&r.ID, &r.ProjectID, &r.AppID, &r.EnvID, &r.VersionID, &r.Kind, &r.Trigger, &r.Actor, &cfg, &r.Status, &r.Error,
		&r.TicketID, &r.TicketNumber, &r.ChangeIDs, &r.RunID, &r.PreviousReleaseID, &r.RequestID, &r.TrainID, &r.Batch, &r.CreateTime, &r.StartTime, &r.FinishTime,
		&r.AutoRollbackOf, &r.RolledBackBy, &r.AutoRollbackNote, &r.WatchUntil, &gitops); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(cfg, &r.Config); err != nil {
		return nil, fmt.Errorf("decode cicd release config: %w", err)
	}
	r.Image = r.Config.Image
	r.GitOpsCommits = gitopsCommits(gitops)
	return &r, nil
}

func releaseCond(filter biz.ReleaseFilter) *dbx.Cond {
	cond := dbx.Where().UUIDs("r.project_id", filter.ProjectIDs)
	if filter.ProjectID != "" {
		cond.And("r.project_id = ?", filter.ProjectID)
	}
	if filter.AppID != "" {
		cond.And("r.app_id = ?", filter.AppID)
	}
	if filter.EnvID != "" {
		cond.And("r.env_id = ?", filter.EnvID)
	}
	if len(filter.Statuses) > 0 {
		cond.And("r.status = ANY(?::smallint[])", filter.Statuses)
	}
	if filter.Actor != "" {
		cond.And("r.actor = ?", filter.Actor)
	}
	if filter.StartTime != nil {
		cond.And("r.create_time >= ?", *filter.StartTime)
	}
	if filter.EndTime != nil {
		cond.And("r.create_time < ?", *filter.EndTime)
	}
	return cond
}

// List implements biz.ReleaseRepo.
func (r *releaseRepo) List(ctx context.Context, filter biz.ReleaseFilter, page, pageSize int64) ([]*biz.Release, int64, error) {
	items := make([]*biz.Release, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "cicd releases", Select: releaseColumns, From: "cicd_release r", Where: releaseCond(filter), Sort: dbx.Sort{"": "r.create_time DESC, r.id DESC"},
		Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			rel, err := scanRelease(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, rel)
			return nil
		},
	})
	return items, total, err
}

// Get implements biz.ReleaseRepo.
func (r *releaseRepo) Get(ctx context.Context, id string) (*biz.Release, error) {
	rel, err := scanRelease(r.data.Pool.QueryRow(ctx, "SELECT "+releaseColumns+" FROM cicd_release r WHERE r.id = $1", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrReleaseNotFound, "get cicd release")
	}
	return rel, nil
}

// VersionIDs implements biz.ReleaseRepo.
func (r *releaseRepo) VersionIDs(ctx context.Context, ids []string) (map[string]string, error) {
	out := map[string]string{}
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := r.data.Pool.Query(ctx, "SELECT id::text, version_id::text FROM cicd_release WHERE id = ANY($1::uuid[])", ids)
	if err != nil {
		return nil, fmt.Errorf("list cicd release versions: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, vid string
		if err := rows.Scan(&id, &vid); err != nil {
			return nil, err
		}
		out[id] = vid
	}
	return out, rows.Err()
}

// GetTx implements biz.ReleaseRepo.
func (r *releaseRepo) GetTx(ctx context.Context, tx biz.Tx, id string) (*biz.Release, error) {
	rel, err := scanRelease(tx.QueryRow(ctx, "SELECT "+releaseColumns+" FROM cicd_release r WHERE r.id = $1 FOR UPDATE", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrReleaseNotFound, "get cicd release")
	}
	return rel, nil
}

// CreateTx implements biz.ReleaseRepo.
func (r *releaseRepo) CreateTx(ctx context.Context, tx biz.Tx, rel *biz.Release) (string, bool, error) {
	cfg, err := jsonObject(rel.Config)
	if err != nil {
		return "", false, err
	}
	if rel.RequestID != "" {
		var existing string
		err := tx.QueryRow(ctx, "SELECT id::text FROM cicd_release WHERE actor = $1 AND request_id = $2", rel.Actor, rel.RequestID).Scan(&existing)
		if err == nil {
			return existing, false, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return "", false, fmt.Errorf("find cicd release by request id: %w", err)
		}
	}
	_, err = tx.Exec(ctx,
		`INSERT INTO cicd_release (id, project_id, app_id, env_id, version_id, kind, trigger, actor, config, status, previous_release_id, request_id, train_id, batch)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)`,
		rel.ID, rel.ProjectID, rel.AppID, rel.EnvID, rel.VersionID, rel.Kind, rel.Trigger, rel.Actor, cfg, rel.Status, dbx.NilIfEmpty(rel.PreviousReleaseID), dbx.NilIfEmpty(rel.RequestID),
		dbx.NilIfEmpty(rel.TrainID), rel.Batch)
	if err != nil {
		if dbx.IsUniqueViolation(err, "uk_cicd_release_active") {
			return "", false, biz.ErrReleaseConflict
		}
		if dbx.IsUniqueViolation(err, "uk_cicd_release_request") {
			var existing string
			if e := tx.QueryRow(ctx, "SELECT id::text FROM cicd_release WHERE actor = $1 AND request_id = $2", rel.Actor, rel.RequestID).Scan(&existing); e == nil {
				return existing, false, nil
			}
		}
		return "", false, fmt.Errorf("insert cicd release: %w", err)
	}
	return rel.ID, true, nil
}

// SetTicketTx implements biz.ReleaseRepo.
func (r *releaseRepo) SetTicketTx(ctx context.Context, tx biz.Tx, id, ticketID, number string) error {
	if _, err := tx.Exec(ctx, "UPDATE cicd_release SET ticket_id = $2, ticket_number = $3 WHERE id = $1", id, dbx.NilIfEmpty(ticketID), number); err != nil {
		return fmt.Errorf("set cicd release ticket: %w", err)
	}
	return nil
}

// SetRunTx implements biz.ReleaseRepo.
func (r *releaseRepo) SetRunTx(ctx context.Context, tx biz.Tx, id, runID string) error {
	if _, err := tx.Exec(ctx, "UPDATE cicd_release SET run_id = $2 WHERE id = $1", id, runID); err != nil {
		return fmt.Errorf("set cicd release run: %w", err)
	}
	return nil
}

// CancelTx implements biz.ReleaseRepo.
func (r *releaseRepo) CancelTx(ctx context.Context, tx biz.Tx, id, errMsg string) (bool, error) {
	n, err := tx.Exec(ctx,
		`UPDATE cicd_release SET status = $2, error = $3, finish_time = now() WHERE id = $1 AND status IN (`+cc.SQLActiveReleaseStatuses+`)`,
		id, cc.ReleaseCancelled, errMsg)
	if err != nil {
		return false, fmt.Errorf("cancel cicd release: %w", err)
	}
	return n == 1, nil
}

// SetStatusTx implements biz.ReleaseRepo.
func (r *releaseRepo) SetStatusTx(ctx context.Context, tx biz.Tx, id string, status int32, errMsg string) error {
	if len([]rune(errMsg)) > 1024 {
		errMsg = string([]rune(errMsg)[:1024])
	}
	if _, err := tx.Exec(ctx,
		`UPDATE cicd_release SET status = $2::smallint, error = $3,
		   start_time = CASE WHEN $2::smallint = `+fmt.Sprint(cc.ReleaseRunning)+` THEN COALESCE(start_time, now()) ELSE start_time END,
		   finish_time = CASE WHEN $2::smallint >= `+fmt.Sprint(cc.ReleaseSucceeded)+` THEN now() ELSE NULL END
		 WHERE id = $1`, id, status, errMsg); err != nil {
		return fmt.Errorf("set cicd release status: %w", err)
	}
	return nil
}

// AddChangeTx implements biz.ReleaseRepo.
func (r *releaseRepo) AddChangeTx(ctx context.Context, tx biz.Tx, id, changeID string) error {
	if _, err := tx.Exec(ctx, "UPDATE cicd_release SET change_ids = array_append(change_ids, $2) WHERE id = $1 AND NOT ($2 = ANY(change_ids))", id, changeID); err != nil {
		return fmt.Errorf("add cicd release change: %w", err)
	}
	return nil
}

// PendingByTicketTx implements biz.ReleaseRepo.
func (r *releaseRepo) PendingByTicketTx(ctx context.Context, tx biz.Tx, ticketID string) (*biz.Release, error) {
	rel, err := scanRelease(tx.QueryRow(ctx, "SELECT "+releaseColumns+" FROM cicd_release r WHERE r.ticket_id = $1 AND r.status = $2 FOR UPDATE", ticketID, cc.ReleasePendingApproval).Scan)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("find cicd release by ticket: %w", err)
	}
	return rel, nil
}

func (r *releaseRepo) byEnv(ctx context.Context, query string, args ...any) (map[string]*biz.Release, error) {
	rows, err := r.data.Pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list cicd releases by env: %w", err)
	}
	defer rows.Close()
	out := map[string]*biz.Release{}
	for rows.Next() {
		rel, err := scanRelease(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan cicd release: %w", err)
		}
		out[rel.EnvID] = rel
	}
	return out, rows.Err()
}

// Current implements biz.ReleaseRepo：各环境的当前发布 = 绑定记下的 current_release_id。
func (r *releaseRepo) Current(ctx context.Context, appID string) (map[string]*biz.Release, error) {
	return r.byEnv(ctx, "SELECT "+releaseColumns+" FROM cicd_release r JOIN cicd_app_env b ON b.current_release_id = r.id WHERE b.app_id = $1", appID)
}

// Active implements biz.ReleaseRepo.
func (r *releaseRepo) Active(ctx context.Context, appID string) (map[string]*biz.Release, error) {
	return r.byEnv(ctx, "SELECT "+releaseColumns+" FROM cicd_release r WHERE r.app_id = $1 AND r.status IN ("+cc.SQLActiveReleaseStatuses+")", appID)
}

func (r *releaseRepo) list(ctx context.Context, query string, args ...any) ([]*biz.Release, error) {
	rows, err := r.data.Pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list cicd releases: %w", err)
	}
	defer rows.Close()
	var items []*biz.Release
	for rows.Next() {
		rel, err := scanRelease(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan cicd release: %w", err)
		}
		items = append(items, rel)
	}
	return items, rows.Err()
}

// History implements biz.ReleaseRepo.
func (r *releaseRepo) History(ctx context.Context, appID, envID string, limit int) ([]*biz.Release, error) {
	return r.list(ctx, "SELECT "+releaseColumns+" FROM cicd_release r WHERE r.app_id = $1 AND r.env_id = $2 AND r.status = $3 ORDER BY r.finish_time DESC LIMIT $4", appID, envID, cc.ReleaseSucceeded, limit)
}

// PendingApprovals implements biz.ReleaseRepo.
func (r *releaseRepo) PendingApprovals(ctx context.Context, projectIDs []string, limit int) ([]*biz.Release, error) {
	where, args := dbx.Where().UUIDs("r.project_id", projectIDs).And("r.status = ?", cc.ReleasePendingApproval).Build()
	return r.list(ctx, "SELECT "+releaseColumns+" FROM cicd_release r WHERE "+where+" ORDER BY r.create_time DESC LIMIT "+fmt.Sprint(limit), args...)
}

// RecentByActor implements biz.ReleaseRepo.
func (r *releaseRepo) RecentByActor(ctx context.Context, actor string, limit int) ([]*biz.Release, error) {
	return r.list(ctx, "SELECT "+releaseColumns+" FROM cicd_release r WHERE r.actor = $1 ORDER BY r.create_time DESC LIMIT $2", actor, limit)
}

// ListWindow implements biz.ReleaseRepo.
func (r *releaseRepo) ListWindow(ctx context.Context, appIDs []string, from, to time.Time, limit int) ([]*biz.Release, error) {
	where, args := dbx.Where().UUIDs("r.app_id", appIDs).And("r.create_time >= ? AND r.create_time < ?", from, to).Build()
	return r.list(ctx, "SELECT "+releaseColumns+" FROM cicd_release r WHERE "+where+" ORDER BY r.create_time DESC LIMIT "+fmt.Sprint(limit), args...)
}

// sqlBatchWaitingJoin 发布 → 其运行里正在批间等待（external_ref = batch:<n>）的平台作业。
var sqlBatchWaitingJoin = `JOIN cicd_run_job j ON j.run_id = r.run_id AND j.kind = ` + sqlJobKindPlat + ` AND j.status = ` + sqlJobWaitingX + ` AND j.external_ref LIKE 'batch:%'`

// WaitingByRelease implements biz.BatchRepo.
func (r *releaseRepo) WaitingByRelease(ctx context.Context, releaseIDs []string) (map[string]int32, error) {
	out := map[string]int32{}
	if len(releaseIDs) == 0 {
		return out, nil
	}
	rows, err := r.data.Pool.Query(ctx,
		"SELECT r.id::text, COALESCE(NULLIF(substr(j.external_ref, 7), '')::int, 0) FROM cicd_release r "+sqlBatchWaitingJoin+" WHERE r.id = ANY($1::uuid[])", releaseIDs)
	if err != nil {
		return nil, fmt.Errorf("list cicd batch waiting releases: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var batch int32
		if err := rows.Scan(&id, &batch); err != nil {
			return nil, err
		}
		out[id] = batch
	}
	return out, rows.Err()
}

// WaitingReleases implements biz.BatchRepo.
func (r *releaseRepo) WaitingReleases(ctx context.Context, actor string, limit int) ([]*biz.Release, error) {
	items, err := r.list(ctx, "SELECT "+releaseColumns+" FROM cicd_release r "+sqlBatchWaitingJoin+" WHERE r.actor = $1 AND r.status = $2 ORDER BY r.create_time DESC LIMIT $3",
		actor, cc.ReleaseRunning, limit)
	for _, it := range items {
		it.BatchWaiting = true
	}
	return items, err
}
