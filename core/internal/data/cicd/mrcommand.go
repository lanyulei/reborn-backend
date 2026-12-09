package data

import (
	"context"
	"errors"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
)

var _ biz.MRCommandRepo = (*mrCommandRepo)(nil)

type mrCommandRepo struct {
	data *basedata.Data
}

// NewMRCommandRepo new a mrCommandRepo.
func NewMRCommandRepo(data *basedata.Data) *mrCommandRepo { return &mrCommandRepo{data: data} }

// Create implements biz.MRCommandRepo.
func (r *mrCommandRepo) Create(ctx context.Context, c *biz.MRCommand) (bool, error) {
	tag, err := r.data.Pool.Exec(ctx,
		`INSERT INTO cicd_mr_command (id, source_id, repo, mr_iid, note_id, command, args, author, result, message)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) ON CONFLICT (source_id, repo, note_id) DO NOTHING`,
		c.ID, c.SourceID, c.Repo, c.MRIID, c.NoteID, c.Command, c.Args, c.Author, c.Result, c.Message)
	if err != nil {
		return false, fmt.Errorf("insert cicd mr command: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// Finish implements biz.MRCommandRepo.
func (r *mrCommandRepo) Finish(ctx context.Context, c *biz.MRCommand) error {
	if _, err := r.data.Pool.Exec(ctx, "UPDATE cicd_mr_command SET user_id = $2, result = $3, message = $4, run_id = $5, release_id = $6, author = $7 WHERE id = $1",
		c.ID, dbx.NilIfEmpty(c.UserID), c.Result, c.Message, dbx.NilIfEmpty(c.RunID), dbx.NilIfEmpty(c.ReleaseID), c.Author); err != nil {
		return fmt.Errorf("update cicd mr command: %w", err)
	}
	return nil
}

// List implements biz.MRCommandRepo.
func (r *mrCommandRepo) List(ctx context.Context, filter biz.MRCommandFilter, page, pageSize int64) ([]*biz.MRCommand, int64, error) {
	cond := dbx.Where()
	if filter.Repo != "" {
		cond.And("c.repo ILIKE ?", dbx.LikeContains(filter.Repo))
	}
	if filter.Result != "" {
		cond.And("c.result = ?", filter.Result)
	}
	items := make([]*biz.MRCommand, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "cicd mr commands", From: "cicd_mr_command c", Where: cond, Sort: dbx.Sort{"": "c.create_time DESC, c.id DESC"}, Page: page, Size: pageSize,
		Select: `c.id::text, c.source_id::text, c.repo, c.mr_iid, c.note_id, c.command, c.args, c.author, COALESCE(c.user_id::text, ''), c.result, c.message,
			COALESCE(c.run_id::text, ''), COALESCE(c.release_id::text, ''), c.create_time`,
		Scan: func(rows pgx.Rows) error {
			var c biz.MRCommand
			if err := rows.Scan(&c.ID, &c.SourceID, &c.Repo, &c.MRIID, &c.NoteID, &c.Command, &c.Args, &c.Author, &c.UserID, &c.Result, &c.Message,
				&c.RunID, &c.ReleaseID, &c.CreateTime); err != nil {
				return err
			}
			items = append(items, &c)
			return nil
		},
	})
	return items, total, err
}

// Sweep implements biz.MRCommandRepo：先把停在「处理中」的旧记录收口，再分批删除过期记录。
func (r *mrCommandRepo) Sweep(ctx context.Context, s biz.MRCommandSweep) (int, error) {
	if _, err := r.data.Pool.Exec(ctx,
		`UPDATE cicd_mr_command SET result = $1, message = $2
		 WHERE result = $3 AND message = $4 AND create_time < now() - make_interval(secs => $5::float8)`,
		cc.MRCommandRejected, s.InterruptedMessage, cc.MRCommandIgnored, s.ProcessingMessage, s.StuckAfter.Seconds()); err != nil {
		return 0, fmt.Errorf("close stuck cicd mr commands: %w", err)
	}
	tag, err := r.data.Pool.Exec(ctx,
		"DELETE FROM cicd_mr_command WHERE id IN (SELECT id FROM cicd_mr_command WHERE create_time < now() - make_interval(secs => $1::float8) LIMIT $2)",
		s.Retention.Seconds(), s.Limit)
	if err != nil {
		return 0, fmt.Errorf("purge cicd mr commands: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// BoundUser implements biz.MRCommandRepo：只认手动 / 授权绑定（manual）。先按代码平台上不可变的用户 ID 找，再按登录名找。
func (r *mrCommandRepo) BoundUser(ctx context.Context, sourceID, login, externalID string) (*biz.Identity, error) {
	if login == "" {
		return nil, nil
	}
	it := biz.Identity{SourceID: sourceID, Manual: true}
	err := r.data.Pool.QueryRow(ctx,
		`SELECT login, user_id::text, verified, COALESCE(external_id, '') FROM cicd_identity
		 WHERE source_id = $1 AND manual AND (login = $2 OR ($3 <> '' AND external_id = $3))
		 ORDER BY ($3 <> '' AND external_id IS NOT DISTINCT FROM $3) DESC, verified DESC LIMIT 1`, sourceID, login, externalID).
		Scan(&it.Login, &it.UserID, &it.Verified, &it.ExternalID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("find bound cicd identity: %w", err)
	}
	return &it, nil
}

// PinIdentity implements biz.MRCommandRepo：只在尚未记过时写入；返回写入后的值（并发时以先写入的为准）。
func (r *mrCommandRepo) PinIdentity(ctx context.Context, sourceID, login, userID, externalID string) (string, error) {
	var pinned string
	err := r.data.Pool.QueryRow(ctx,
		`UPDATE cicd_identity SET external_id = COALESCE(external_id, $4::varchar)
		 WHERE source_id = $1 AND login = $2 AND user_id = $3 AND manual RETURNING external_id`, sourceID, login, userID, externalID).Scan(&pinned)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("pin cicd identity: %w", err)
	}
	return pinned, nil
}

// MRRuns implements biz.MRCommandRepo（走 idx_cicd_run_app，再按触发来源与合并请求号过滤）。
func (r *mrCommandRepo) MRRuns(ctx context.Context, appIDs []string, iid int64, limit int) ([]*biz.Run, error) {
	if len(appIDs) == 0 {
		return nil, nil
	}
	rows, err := r.data.Pool.Query(ctx, "SELECT "+runColumns+` FROM cicd_run r
		 WHERE r.app_id = ANY($1::uuid[]) AND r.trigger = `+fmt.Sprint(cc.TriggerMergeRequest)+` AND r.event->'mr'->>'iid' = $2::text
		   AND r.create_time > now() - interval '30 days'
		 ORDER BY r.create_time DESC, r.id DESC LIMIT $3`, appIDs, fmt.Sprint(iid), limit)
	if err != nil {
		return nil, fmt.Errorf("list cicd merge request runs: %w", err)
	}
	defer rows.Close()
	var items []*biz.Run
	for rows.Next() {
		run, err := scanRun(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan cicd run: %w", err)
		}
		items = append(items, run)
	}
	return items, rows.Err()
}
