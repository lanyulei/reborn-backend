package biz

import (
	"context"

	bizcmdb "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	bizprovision "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"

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

// provisionManagedInventory 以资源管理域的平台采集源用例满足资源编排域的 ManagedInventory 端口（登记兜底）。
type provisionManagedInventory struct {
	sources *bizcmdb.PlatformSourceUsecase
}

// NewProvisionManagedInventory 构造资源编排域的登记兜底端口。
func NewProvisionManagedInventory(sources *bizcmdb.PlatformSourceUsecase) bizprovision.ManagedInventory {
	return provisionManagedInventory{sources: sources}
}

// EnsureSource implements bizprovision.ManagedInventory.
func (a provisionManagedInventory) EnsureSource(ctx context.Context, name string, models []string) (string, error) {
	return a.sources.Ensure(ctx, name, models)
}

// Push implements bizprovision.ManagedInventory。属性只有资源编排知道的三项：云厂商、云上标识、地域。
func (a provisionManagedInventory) Push(ctx context.Context, sourceID string, resources []bizprovision.InventoryResource, full bool, authoritative []string) error {
	out := make([]cmdbcontract.PluginResource, 0, len(resources))
	for i := range resources {
		r := &resources[i]
		attrs := map[string]any{"provider": r.Provider, "instance_id": r.ExternalID}
		if r.Region != "" {
			attrs["region"] = r.Region
		}
		out = append(out, cmdbcontract.PluginResource{ModelCode: r.ModelCode, ExternalID: r.ExternalID, Name: r.Name, Attrs: attrs})
	}
	return a.sources.Push(ctx, sourceID, out, full, authoritative)
}

// provisionInventoryIndex 以资源管理域的外部标识索引与栈标签索引满足资源编排域的 InventoryIndex 端口。
type provisionInventoryIndex struct {
	external bizcmdb.ExternalIndex
	tags     bizcmdb.StackTagIndex
}

// NewProvisionInventoryIndex 构造资源编排域对资源管理登记的只读查询端口。
func NewProvisionInventoryIndex(external bizcmdb.ExternalIndex, tags bizcmdb.StackTagIndex) bizprovision.InventoryIndex {
	return provisionInventoryIndex{external: external, tags: tags}
}

// Registered implements bizprovision.InventoryIndex.
func (a provisionInventoryIndex) Registered(ctx context.Context, externalIDs []string) (map[string]string, error) {
	items, err := a.external.ByExternalIDs(ctx, externalIDs)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(items))
	for i := range items {
		if _, ok := out[items[i].ExternalID]; !ok {
			out[items[i].ExternalID] = items[i].ID
		}
	}
	return out, nil
}

// StackTagged implements bizprovision.InventoryIndex.
func (a provisionInventoryIndex) StackTagged(ctx context.Context, sourceID, after string, limit int) ([]bizprovision.TaggedResource, error) {
	items, err := a.tags.ListStackTagged(ctx, cmdbcontract.SourceOf(sourceID), after, limit)
	if err != nil {
		return nil, err
	}
	out := make([]bizprovision.TaggedResource, 0, len(items))
	for i := range items {
		c := &items[i]
		out = append(out, bizprovision.TaggedResource{CIID: c.ID, ModelCode: c.ModelCode, Name: c.Name, ExternalID: c.ExternalID, StackID: c.StackID})
	}
	return out, nil
}
