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

var _ biz.TrainRepo = (*trainRepo)(nil)

// trainRepo 发布单（cicd_release_train / cicd_release_train_item）。
type trainRepo struct {
	data *basedata.Data
}

// NewTrainRepo new a trainRepo.
func NewTrainRepo(data *basedata.Data) *trainRepo { return &trainRepo{data: data} }

const trainColumns = `t.id::text, t.project_id::text, t.env_id::text, t.title, t.description, t.status, t.error, t.actor::text, COALESCE(t.ticket_id::text, ''), t.ticket_number,
	t.current_batch, t.pause_between, COALESCE(t.request_id, ''), t.create_time, t.start_time, t.finish_time, t.update_time`

func scanTrain(scan func(dest ...any) error) (*biz.Train, error) {
	var t biz.Train
	if err := scan(&t.ID, &t.ProjectID, &t.EnvID, &t.Title, &t.Description, &t.Status, &t.Error, &t.Actor, &t.TicketID, &t.TicketNumber,
		&t.CurrentBatch, &t.PauseBetween, &t.RequestID, &t.CreateTime, &t.StartTime, &t.FinishTime, &t.UpdateTime); err != nil {
		return nil, err
	}
	return &t, nil
}

const trainItemColumns = `i.train_id::text, i.app_id::text, i.version_id::text, i.batch, i.position, COALESCE(i.release_id::text, ''), i.status, i.error`

func scanTrainItem(scan func(dest ...any) error) (*biz.TrainItem, error) {
	var it biz.TrainItem
	if err := scan(&it.TrainID, &it.AppID, &it.VersionID, &it.Batch, &it.Position, &it.ReleaseID, &it.Status, &it.Error); err != nil {
		return nil, err
	}
	return &it, nil
}

// List implements biz.TrainRepo.
func (r *trainRepo) List(ctx context.Context, filter biz.TrainFilter, page, pageSize int64) ([]*biz.Train, int64, error) {
	cond := dbx.Where().UUIDs("t.project_id", filter.ProjectIDs)
	if filter.ProjectID != "" {
		cond.And("t.project_id = ?", filter.ProjectID)
	}
	if filter.EnvID != "" {
		cond.And("t.env_id = ?", filter.EnvID)
	}
	if len(filter.Statuses) > 0 {
		cond.And("t.status = ANY(?::smallint[])", filter.Statuses)
	}
	if filter.Actor != "" {
		cond.And("t.actor = ?", filter.Actor)
	}
	items := make([]*biz.Train, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "cicd release trains", Select: trainColumns, From: "cicd_release_train t", Where: cond, Sort: dbx.Sort{"": "t.create_time DESC, t.id DESC"},
		Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			t, err := scanTrain(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, t)
			return nil
		},
	})
	return items, total, err
}

// Get implements biz.TrainRepo.
func (r *trainRepo) Get(ctx context.Context, id string) (*biz.Train, error) {
	t, err := scanTrain(r.data.Pool.QueryRow(ctx, "SELECT "+trainColumns+" FROM cicd_release_train t WHERE t.id = $1", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrTrainNotFound, "get cicd release train")
	}
	return t, nil
}

// GetTx implements biz.TrainRepo.
func (r *trainRepo) GetTx(ctx context.Context, tx biz.Tx, id string) (*biz.Train, error) {
	t, err := scanTrain(tx.QueryRow(ctx, "SELECT "+trainColumns+" FROM cicd_release_train t WHERE t.id = $1 FOR UPDATE", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrTrainNotFound, "get cicd release train")
	}
	return t, nil
}

func collectTrainItems(rows pgx.Rows) ([]*biz.TrainItem, error) {
	defer rows.Close()
	items := make([]*biz.TrainItem, 0, 8)
	for rows.Next() {
		it, err := scanTrainItem(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan cicd release train item: %w", err)
		}
		items = append(items, it)
	}
	return items, rows.Err()
}

const sqlTrainItems = "SELECT " + trainItemColumns + " FROM cicd_release_train_item i WHERE i.train_id = $1 ORDER BY i.batch, i.position"

// Items implements biz.TrainRepo.
func (r *trainRepo) Items(ctx context.Context, trainID string) ([]*biz.TrainItem, error) {
	rows, err := r.data.Pool.Query(ctx, sqlTrainItems, trainID)
	if err != nil {
		return nil, fmt.Errorf("list cicd release train items: %w", err)
	}
	return collectTrainItems(rows)
}

// ItemsTx implements biz.TrainRepo（多行结果集：须 pgx 事务）。
func (r *trainRepo) ItemsTx(ctx context.Context, tx biz.Tx, trainID string) ([]*biz.TrainItem, error) {
	ptx, err := pgxTx(tx)
	if err != nil {
		return nil, err
	}
	rows, err := ptx.Query(ctx, sqlTrainItems, trainID)
	if err != nil {
		return nil, fmt.Errorf("list cicd release train items: %w", err)
	}
	return collectTrainItems(rows)
}

func insertTrainItems(ctx context.Context, tx biz.Tx, trainID string, items []*biz.TrainItem) error {
	for _, it := range items {
		if _, err := tx.Exec(ctx,
			"INSERT INTO cicd_release_train_item (train_id, app_id, version_id, batch, position) VALUES ($1, $2, $3, $4, $5)",
			trainID, it.AppID, it.VersionID, it.Batch, it.Position); err != nil {
			if dbx.IsForeignKeyViolation(err) {
				return fmt.Errorf("%w: application or version does not exist", biz.ErrTrainInvalid)
			}
			return fmt.Errorf("insert cicd release train item: %w", err)
		}
	}
	return nil
}

// CreateTx implements biz.TrainRepo.
func (r *trainRepo) CreateTx(ctx context.Context, tx biz.Tx, t *biz.Train, items []*biz.TrainItem) (string, bool, error) {
	if t.RequestID != "" {
		var existing string
		err := tx.QueryRow(ctx, "SELECT id::text FROM cicd_release_train WHERE actor = $1 AND request_id = $2", t.Actor, t.RequestID).Scan(&existing)
		if err == nil {
			return existing, false, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return "", false, fmt.Errorf("find cicd release train by request id: %w", err)
		}
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO cicd_release_train (id, project_id, env_id, title, description, status, actor, pause_between, request_id)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
		t.ID, t.ProjectID, t.EnvID, t.Title, t.Description, t.Status, t.Actor, t.PauseBetween, dbx.NilIfEmpty(t.RequestID)); err != nil {
		if dbx.IsUniqueViolation(err, "uk_cicd_release_train_request") {
			var existing string
			if e := tx.QueryRow(ctx, "SELECT id::text FROM cicd_release_train WHERE actor = $1 AND request_id = $2", t.Actor, t.RequestID).Scan(&existing); e == nil {
				return existing, false, nil
			}
		}
		if dbx.IsForeignKeyViolation(err) {
			return "", false, biz.ErrEnvNotFound
		}
		return "", false, fmt.Errorf("insert cicd release train: %w", err)
	}
	if err := insertTrainItems(ctx, tx, t.ID, items); err != nil {
		return "", false, err
	}
	return t.ID, true, nil
}

// UpdateTx implements biz.TrainRepo.
func (r *trainRepo) UpdateTx(ctx context.Context, tx biz.Tx, t *biz.Train, items []*biz.TrainItem) error {
	if _, err := tx.Exec(ctx,
		"UPDATE cicd_release_train SET env_id = $2, title = $3, description = $4, pause_between = $5, update_time = now() WHERE id = $1",
		t.ID, t.EnvID, t.Title, t.Description, t.PauseBetween); err != nil {
		return fmt.Errorf("update cicd release train: %w", err)
	}
	if _, err := tx.Exec(ctx, "DELETE FROM cicd_release_train_item WHERE train_id = $1", t.ID); err != nil {
		return fmt.Errorf("delete cicd release train items: %w", err)
	}
	return insertTrainItems(ctx, tx, t.ID, items)
}

// SetStatusTx implements biz.TrainRepo.
func (r *trainRepo) SetStatusTx(ctx context.Context, tx biz.Tx, id string, status int32, errMsg string) error {
	if len([]rune(errMsg)) > 1024 {
		errMsg = string([]rune(errMsg)[:1024])
	}
	if _, err := tx.Exec(ctx,
		`UPDATE cicd_release_train SET status = $2::smallint, error = $3, update_time = now(),
		   start_time = CASE WHEN $2::smallint = `+fmt.Sprint(cc.TrainRunning)+` THEN COALESCE(start_time, now()) ELSE start_time END,
		   finish_time = CASE WHEN $2::smallint >= `+fmt.Sprint(cc.TrainSucceeded)+` THEN now() ELSE NULL END
		 WHERE id = $1`, id, status, errMsg); err != nil {
		return fmt.Errorf("set cicd release train status: %w", err)
	}
	return nil
}

// SetTicketTx implements biz.TrainRepo.
func (r *trainRepo) SetTicketTx(ctx context.Context, tx biz.Tx, id, ticketID, number string) error {
	if _, err := tx.Exec(ctx, "UPDATE cicd_release_train SET ticket_id = $2, ticket_number = $3, update_time = now() WHERE id = $1", id, dbx.NilIfEmpty(ticketID), number); err != nil {
		return fmt.Errorf("set cicd release train ticket: %w", err)
	}
	return nil
}

// SetBatchTx implements biz.TrainRepo.
func (r *trainRepo) SetBatchTx(ctx context.Context, tx biz.Tx, id string, batch int32) error {
	if _, err := tx.Exec(ctx, "UPDATE cicd_release_train SET current_batch = $2, update_time = now() WHERE id = $1", id, batch); err != nil {
		return fmt.Errorf("set cicd release train batch: %w", err)
	}
	return nil
}

// SetItemTx implements biz.TrainRepo.
func (r *trainRepo) SetItemTx(ctx context.Context, tx biz.Tx, trainID, appID, releaseID string, status int32, errMsg string) error {
	if len([]rune(errMsg)) > 1024 {
		errMsg = string([]rune(errMsg)[:1024])
	}
	if _, err := tx.Exec(ctx,
		"UPDATE cicd_release_train_item SET release_id = COALESCE($3, release_id), status = $4, error = $5 WHERE train_id = $1 AND app_id = $2",
		trainID, appID, dbx.NilIfEmpty(releaseID), status, errMsg); err != nil {
		return fmt.Errorf("set cicd release train item: %w", err)
	}
	return nil
}

// ClaimRunningTx implements biz.TrainRepo.
func (r *trainRepo) ClaimRunningTx(ctx context.Context, tx biz.Tx, exclude []string) (*biz.Train, error) {
	if exclude == nil {
		exclude = []string{}
	}
	// 领取时推后 update_time：advance 在本批未结束时不写发布单，否则同一批发布单总排在前面，超过一轮批量的其它发布单会饿死。
	t, err := scanTrain(tx.QueryRow(ctx,
		`UPDATE cicd_release_train t SET update_time = now() WHERE t.id = (
		   SELECT id FROM cicd_release_train WHERE status = $1 AND id <> ALL($2::uuid[]) ORDER BY update_time FOR UPDATE SKIP LOCKED LIMIT 1)
		 RETURNING `+trainColumns,
		cc.TrainRunning, exclude).Scan)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("claim cicd release train: %w", err)
	}
	return t, nil
}

// PendingByTicketTx implements biz.TrainRepo.
func (r *trainRepo) PendingByTicketTx(ctx context.Context, tx biz.Tx, ticketID string) (*biz.Train, error) {
	t, err := scanTrain(tx.QueryRow(ctx, "SELECT "+trainColumns+" FROM cicd_release_train t WHERE t.ticket_id = $1 AND t.status = $2 FOR UPDATE", ticketID, cc.TrainPendingApproval).Scan)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("find cicd release train by ticket: %w", err)
	}
	return t, nil
}
