package biz

import (
	"context"

	bizcmdb "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	bizprovision "github.com/lanyulei/reborn/backend/core/internal/biz/provision"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

// provisionInventory 以资源管理域的采集源用例满足资源编排域的 Inventory 端口：云账号关联采集源时确认它存在，
// 执行成功后请求它同步一次。
type provisionInventory struct {
	sync *bizcmdb.SyncUsecase
}

// NewProvisionInventory 构造资源编排域对资源管理的对接端口。
func NewProvisionInventory(sync *bizcmdb.SyncUsecase) bizprovision.Inventory {
	return provisionInventory{sync: sync}
}

// SourceExists implements bizprovision.Inventory.
func (a provisionInventory) SourceExists(ctx context.Context, sourceID string) (bool, error) {
	_, err := a.sync.Get(ctx, sourceID)
	if kerrors.Is(err, bizcmdb.ErrSourceNotFound) {
		return false, nil
	}
	return err == nil, err
}

// RequestSync implements bizprovision.Inventory。同一个采集源已有在途的同步时是空操作（那次同步会带回新资源，
// 或在它之后按周期再同步）。
func (a provisionInventory) RequestSync(ctx context.Context, sourceID string) error {
	_, err := a.sync.Trigger(ctx, bizcmdb.Actor{}, sourceID)
	if kerrors.Is(err, bizcmdb.ErrSyncBusy) {
		return nil
	}
	return err
}
