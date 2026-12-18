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

// StoreSnapshot implements biz.SnapshotStore。权威范围列（迁移 0201）只在调用方声明了范围时才写：不声明的快照
// （容器平台同步）用的语句与加列之前一样，库还没升级时不受影响；声明了而列不存在时这次写入失败，由调用方重试。
// 同一份快照重复写入是幂等的：每次都先作废尚未消费的旧快照，消费端对同样的内容对账结果相同。
func (r *pushSnapshotRepo) StoreSnapshot(ctx context.Context, sourceID string, resources []cmdbcontract.PluginResource, authoritative []string) error {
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
		if len(authoritative) > 0 {
			if _, err := tx.Exec(ctx,
				"INSERT INTO cmdb_sync_push (id, source_id, resource_count, payload, received_time, "+cmdbcontract.PushAuthoritativeColumn+
					") VALUES ($1, $2, $3, $4, now(), $5::text[])",
				id, sourceID, len(resources), payload, authoritative); err != nil {
				return fmt.Errorf("store authoritative cmdb snapshot: %w", err)
			}
			return nil
		}
		if _, err := tx.Exec(ctx,
			"INSERT INTO cmdb_sync_push (id, source_id, resource_count, payload, received_time) VALUES ($1, $2, $3, $4, now())",
			id, sourceID, len(resources), payload); err != nil {
			return fmt.Errorf("store cmdb snapshot: %w", err)
		}
		return nil
	})
}

var _ biz.MergeSnapshotStore = (*pushSnapshotRepo)(nil)

// StoreMergeSnapshot implements biz.MergeSnapshotStore。增量快照不作废别的快照；同一采集源未消费的增量达到
// cmdbcontract.PushMaxPendingMerges 时拒绝（与数据面推送入口同一上限，条件写在插入语句里）。
func (r *pushSnapshotRepo) StoreMergeSnapshot(ctx context.Context, sourceID string, resources []cmdbcontract.PluginResource) error {
	if len(resources) == 0 {
		return nil
	}
	payload, err := biz.EncodeSnapshot(resources)
	if err != nil {
		return err
	}
	id, err := idgen.NewID()
	if err != nil {
		return err
	}
	tag, err := r.data.Pool.Exec(ctx,
		// 模式参数显式转型：INSERT ... SELECT 的列表里按目标列推成 varchar，比较处会推成 text，不转的话数据库报
		// 「参数类型不一致」。上限是软限制：并发推送可能各多出一份，消费端照常按批取走。
		`INSERT INTO cmdb_sync_push (id, source_id, resource_count, payload, received_time, mode)
		 SELECT $1, $2, $3::int4, $4, now(), $5::varchar
		  WHERE (SELECT count(*) FROM cmdb_sync_push WHERE source_id = $2 AND consumed_time IS NULL AND mode = $5::varchar) < $6`,
		id, sourceID, len(resources), payload, cmdbcontract.PushModeMerge, cmdbcontract.PushMaxPendingMerges)
	if err != nil {
		return fmt.Errorf("store cmdb merge snapshot: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("store cmdb merge snapshot: too many pending merge snapshots for source %s", sourceID)
	}
	return nil
}
