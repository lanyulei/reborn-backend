package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
)

const (
	savedQueryColumns = `id::text, owner_id::text, shared, signal, name, COALESCE(datasource_id::text, ''), query, create_time, update_time`
	// maxListedSavedQueries 一次返回的保存的查询上限（每人的个人查询至多 100 个，其余是公共查询）。
	maxListedSavedQueries = 500
)

func scanSavedQuery(scan func(dest ...any) error) (*biz.SavedQuery, error) {
	var q biz.SavedQuery
	var query []byte
	if err := scan(&q.ID, &q.OwnerID, &q.Shared, &q.Signal, &q.Name, &q.DatasourceID, &query, &q.CreateTime, &q.UpdateTime); err != nil {
		return nil, err
	}
	q.Query = json.RawMessage(query)
	return &q, nil
}

// savedQueryRepo implements biz.SavedQueryRepo（表 telemetry_saved_query）。
type savedQueryRepo struct {
	data *basedata.Data
}

// NewSavedQueryRepo new a savedQueryRepo.
func NewSavedQueryRepo(data *basedata.Data) *savedQueryRepo { return &savedQueryRepo{data: data} }

// List implements biz.SavedQueryRepo：公共在前，其余按名称。
func (r *savedQueryRepo) List(ctx context.Context, ownerID string, signal int32) ([]*biz.SavedQuery, error) {
	rows, err := r.data.Pool.Query(ctx, "SELECT "+savedQueryColumns+` FROM telemetry_saved_query
		 WHERE (shared OR owner_id = $1) AND ($2::int = 0 OR signal = $2::int) ORDER BY shared DESC, name, id LIMIT $3`,
		ownerID, signal, maxListedSavedQueries)
	if err != nil {
		return nil, fmt.Errorf("list telemetry saved queries: %w", err)
	}
	defer rows.Close()
	items := make([]*biz.SavedQuery, 0, 16)
	for rows.Next() {
		q, err := scanSavedQuery(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan telemetry saved query: %w", err)
		}
		items = append(items, q)
	}
	return items, rows.Err()
}

// CountPersonal implements biz.SavedQueryRepo.
func (r *savedQueryRepo) CountPersonal(ctx context.Context, ownerID string) (int64, error) {
	var n int64
	err := r.data.Pool.QueryRow(ctx, "SELECT count(*) FROM telemetry_saved_query WHERE owner_id = $1 AND NOT shared", ownerID).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("count telemetry saved queries: %w", err)
	}
	return n, nil
}

// Get implements biz.SavedQueryRepo.
func (r *savedQueryRepo) Get(ctx context.Context, id string) (*biz.SavedQuery, error) {
	q, err := scanSavedQuery(r.data.Pool.QueryRow(ctx, "SELECT "+savedQueryColumns+" FROM telemetry_saved_query WHERE id = $1", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrNotFound, "get telemetry saved query")
	}
	return q, nil
}

func savedQueryWriteErr(err error, what string) error {
	if dbx.IsUniqueViolation(err, "uk_telemetry_saved_query_personal", "uk_telemetry_saved_query_shared") {
		return biz.ErrNameExists
	}
	return fmt.Errorf("%s telemetry saved query: %w", what, err)
}

// Create implements biz.SavedQueryRepo。回填时间。
func (r *savedQueryRepo) Create(ctx context.Context, q *biz.SavedQuery) error {
	err := r.data.Pool.QueryRow(ctx,
		`INSERT INTO telemetry_saved_query (id, owner_id, shared, signal, name, datasource_id, query)
		 VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb) RETURNING create_time, update_time`,
		q.ID, q.OwnerID, q.Shared, q.Signal, q.Name, dbx.NilIfEmpty(q.DatasourceID), string(q.Query)).Scan(&q.CreateTime, &q.UpdateTime)
	if err != nil {
		return savedQueryWriteErr(err, "insert")
	}
	return nil
}

// Update implements biz.SavedQueryRepo。owner / signal 不变：以它们围栏，判定权限所依据的内容若被并发改动
// （不会发生：这两列不可改）写入不命中。回填更新时间。
func (r *savedQueryRepo) Update(ctx context.Context, q *biz.SavedQuery) error {
	err := r.data.Pool.QueryRow(ctx,
		`UPDATE telemetry_saved_query SET shared = $4, name = $5, datasource_id = $6, query = $7::jsonb, update_time = now()
		 WHERE id = $1 AND owner_id = $2 AND signal = $3 RETURNING update_time`,
		q.ID, q.OwnerID, q.Signal, q.Shared, q.Name, dbx.NilIfEmpty(q.DatasourceID), string(q.Query)).Scan(&q.UpdateTime)
	if errors.Is(err, pgx.ErrNoRows) {
		return biz.ErrNotFound
	}
	if err != nil {
		return savedQueryWriteErr(err, "update")
	}
	return nil
}

// Delete implements biz.SavedQueryRepo.
func (r *savedQueryRepo) Delete(ctx context.Context, id string) error {
	tag, err := r.data.Pool.Exec(ctx, "DELETE FROM telemetry_saved_query WHERE id = $1", id)
	if err != nil {
		return fmt.Errorf("delete telemetry saved query: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrNotFound
	}
	return nil
}
