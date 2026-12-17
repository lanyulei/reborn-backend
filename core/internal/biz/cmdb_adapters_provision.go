package biz

import (
	"context"

	bizcmdb "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	bizprovision "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
)

// cmdbManagedLookup 以资源编排域的受管标记查询满足资源管理域的 ManagedLookup 端口：资源详情显示所属的栈，
// 受管的资源不能在资源管理里直接删除。
type cmdbManagedLookup struct {
	managed *bizprovision.ManagedUsecase
}

// NewCmdbManagedLookup 构造资源管理域对资源编排的对接端口。
func NewCmdbManagedLookup(managed *bizprovision.ManagedUsecase) bizcmdb.ManagedLookup {
	return cmdbManagedLookup{managed: managed}
}

// ManagedBy implements bizcmdb.ManagedLookup.
func (a cmdbManagedLookup) ManagedBy(ctx context.Context, userID, externalID, sourceID string) (*bizcmdb.ManagedRef, error) {
	m, err := a.managed.Find(ctx, userID, externalID, sourceID)
	if err != nil || m == nil {
		return nil, err
	}
	return &bizcmdb.ManagedRef{StackID: m.StackID, StackName: m.StackName, Address: m.Address}, nil
}
