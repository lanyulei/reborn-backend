package data

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/idgen"
)

// pushSnapshotRepo 控制面写入 cmdb_sync_push 的快照（容器平台采集源）；表由数据面（cmdb_sync_role）拥有并消费，
// 写法与数据面的推送入口一致：新快照作废同源尚未消费的旧快照。
type pushSnapshotRepo struct {
	data *basedata.Data
}

// NewPushSnapshotRepo new a pushSnapshotRepo.
func NewPushSnapshotRepo(data *basedata.Data) *pushSnapshotRepo { return &pushSnapshotRepo{data: data} }

// LatestSnapshotTime implements biz.SnapshotStore.
func (r *pushSnapshotRepo) LatestSnapshotTime(ctx context.Context, sourceID string) (time.Time, bool, error) {
	var t time.Time
	err := r.data.Pool.QueryRow(ctx,
		"SELECT received_time FROM cmdb_sync_push WHERE source_id = $1 ORDER BY received_time DESC LIMIT 1", sourceID).Scan(&t)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, fmt.Errorf("latest cmdb snapshot: %w", err)
	}
	return t, true, nil
}

// StoreSnapshot implements biz.SnapshotStore.
func (r *pushSnapshotRepo) StoreSnapshot(ctx context.Context, sourceID string, resources []cmdbcontract.PluginResource) error {
	payload, err := biz.EncodeSnapshot(resources)
	if err != nil {
		return err
	}
	id, err := idgen.NewID()
	if err != nil {
		return err
	}
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "DELETE FROM cmdb_sync_push WHERE source_id = $1 AND consumed_time IS NULL", sourceID); err != nil {
			return fmt.Errorf("drop superseded cmdb snapshots: %w", err)
		}
		if _, err := tx.Exec(ctx,
			"INSERT INTO cmdb_sync_push (id, source_id, resource_count, payload, received_time) VALUES ($1, $2, $3, $4, now())",
			id, sourceID, int32(len(resources)), payload); err != nil {
			return fmt.Errorf("store cmdb snapshot: %w", err)
		}
		return nil
	})
}
