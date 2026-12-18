package biz

import (
	"context"
	"encoding/json"

	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

// PlatformSourceUsecase 平台自己的别的域（资源编排）持有的推送型采集源：没有外部系统往里推，快照由控制面写入
// cmdb_sync_push，数据面按推送型的路径消费。这里只做「找到或建出采集源」「写一份快照」两件事，不含任何业务规则。
type PlatformSourceUsecase struct {
	sync    *SyncUsecase
	sources SyncSourceRepo
	snaps   SnapshotStore
	merges  MergeSnapshotStore
}

// NewPlatformSourceUsecase new a PlatformSourceUsecase.
func NewPlatformSourceUsecase(sync *SyncUsecase, sources SyncSourceRepo, snaps SnapshotStore, merges MergeSnapshotStore) *PlatformSourceUsecase {
	return &PlatformSourceUsecase{sync: sync, sources: sources, snaps: snaps, merges: merges}
}

// platformSourcePage 按名称找采集源时一页的大小（关键字是完整名称，同名前缀的不会多）。
const platformSourcePage = 50

// platformSourceIntervalSeconds 平台自己建的推送型采集源的同步周期（7 天）。推送型采集源不按周期同步，这个值只用来
// 判断资源是否陈旧（数据面每分钟把「采集源周期 × 3 内没有被同步到」的资源标成陈旧并提醒负责人）：平台只在执行改动
// 过资源之后才推送，没有固定节奏，用缺省的一小时的话平台三小时没执行，这些资源就会全部被标成陈旧。
const platformSourceIntervalSeconds = 7 * 24 * 3600

// Ensure 找到名为 name 的推送型采集源，没有就建一个（登记 models 这些资源类型，启用，不开回调入口）。
// 调用方须保证同一个 name 不会被两个事务同时 Ensure（资源编排在云账号行锁内调用）；名称唯一约束是最后防线。
func (uc *PlatformSourceUsecase) Ensure(ctx context.Context, name string, models []string) (string, error) {
	found, _, err := uc.sources.List(ctx, SyncSourceFilter{Keyword: name, Provider: cmdbcontract.ProviderPush}, 1, platformSourcePage)
	if err != nil {
		return "", err
	}
	for _, s := range found {
		if s.Name == name {
			return s.ID, nil
		}
	}
	cfg, err := json.Marshal(cmdbcontract.PushConfig{Models: models})
	if err != nil {
		return "", err
	}
	src, err := uc.sync.Create(ctx, Actor{}, &SyncSource{
		Name: name, Provider: cmdbcontract.ProviderPush, Config: cfg, Enabled: true,
		// 宽限期取缺省（一天）：全量快照里不再列出的资源（栈销毁了）过一天退役。
		GracePeriodSeconds: -1, IntervalSeconds: platformSourceIntervalSeconds,
	}, "")
	if err != nil {
		return "", err
	}
	return src.ID, nil
}

// Push 写入一份快照。full 为真 = 这就是采集源此刻的全部资源（没列出的按消失处理，作废尚未消费的旧快照）；
// 否则按增量合并（只更新 / 新建列出的资源）。
//
// authoritative 是全量快照的权威范围：调用方声明这份快照对这些资源类型是权威的，包括结果为空——数据面对它们
// 即使一条都没有也做消失判定（不声明时空快照、某一类清零都受空集保护，不起作用）。只有「清单是自己算出来的、
// 为空就是真的没有了」的调用方才可以声明；增量不做消失判定，authoritative 被忽略。
func (uc *PlatformSourceUsecase) Push(ctx context.Context, sourceID string, resources []cmdbcontract.PluginResource, full bool, authoritative []string) error {
	if full {
		return uc.snaps.StoreSnapshot(ctx, sourceID, resources, authoritative)
	}
	return uc.merges.StoreMergeSnapshot(ctx, sourceID, resources)
}
