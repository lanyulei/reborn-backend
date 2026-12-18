package biz

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

// 容器平台采集源（提供方 container）：集群与节点来自本平台的容器管理（k8s 域），不走数据面的采集器——控制面按采集源的
// 同步周期把「集群登记 + 各集群的节点列表」做成一份全量快照写入 cmdb_sync_push，数据面像推送型采集源一样消费、
// 对账、判消失。快照生成失败（某个集群不可达）整份不写：把拿不到的集群当成「没有节点」会让节点被判消失。

// ContainerCluster 容器管理里的一个集群（快照输入）。
type ContainerCluster struct {
	ID          string
	Name        string
	DisplayName string
	Env         string
	// AccessMode 1 = Agent，2 = 直连。
	AccessMode  int32
	APIServer   string
	Enabled     bool
	Description string
	// Status 0 = 未知，1 = 在线，2 = 不可达。
	Status     int32
	K8sVersion string
	NodeTotal  int32
	NodeReady  int32
}

// ContainerNode 集群里的一个节点（快照输入）。
type ContainerNode struct {
	Name           string
	InternalIP     string
	Roles          []string
	Ready          string // ready / not_ready / unknown
	Schedulable    bool
	KubeletVersion string
	Runtime        string
	OS             string
	Kernel         string
	Arch           string
	CPUMilli       int64
	MemoryBytes    int64
	Pods           int64
	Taints         []string
	CreateTime     time.Time
}

// ContainerPlatform 容器管理的只读视图（k8s 域适配器实现）。
type ContainerPlatform interface {
	// Clusters 全部未删除的集群（含停用的；停用的不进快照）。
	Clusters(ctx context.Context) ([]ContainerCluster, error)
	// Nodes 一个集群的全部节点；集群不可达返回错误。
	Nodes(ctx context.Context, clusterID string) ([]ContainerNode, error)
}

// SnapshotStore 快照仓储（cmdb_sync_push；数据面消费）。
type SnapshotStore interface {
	// LatestSnapshotTime 该采集源最近一份快照（不论是否已消费）的写入时间；没有返回 ok=false。
	LatestSnapshotTime(ctx context.Context, sourceID string) (t time.Time, ok bool, err error)
	// StoreSnapshot 写入一份新的全量快照并作废该采集源尚未消费的旧快照。authoritative 是权威范围
	// （cmdbcontract.PushAuthoritativeColumn）：非空 = 写入方声明这份快照对这些资源类型是权威的、包括结果为空，
	// 数据面据此越过空集保护做消失判定；nil = 不声明（容器平台同步恒为 nil，集群连不上时的空快照要受保护）。
	StoreSnapshot(ctx context.Context, sourceID string, resources []cmdbcontract.PluginResource, authoritative []string) error
}

// ContainerSyncUsecase 按周期为容器平台采集源生成快照。
type ContainerSyncUsecase struct {
	sources  SyncSourceRepo
	snaps    SnapshotStore
	platform ContainerPlatform
	now      func() time.Time
	log      *slog.Logger
}

// NewContainerSyncUsecase new a ContainerSyncUsecase。platform 为 nil 时 Run 什么也不做（容器管理未装配）。
func NewContainerSyncUsecase(sources SyncSourceRepo, snaps SnapshotStore, platform ContainerPlatform, logger *slog.Logger) *ContainerSyncUsecase {
	return &ContainerSyncUsecase{sources: sources, snaps: snaps, platform: platform, now: time.Now, log: logger}
}

// containerSourcePage 一轮处理的采集源上限（容器平台采集源通常只有一两个）。
const containerSourcePage = 200

// Run 为到期的容器平台采集源各生成一份快照：上一份快照距今不足同步周期的跳过。返回写入的快照数；单个采集源失败
// 只记日志，不影响其它采集源。多实例部署由调用方选主。
func (uc *ContainerSyncUsecase) Run(ctx context.Context) (int, error) {
	if uc.platform == nil {
		return 0, nil
	}
	sources, _, err := uc.sources.List(ctx, SyncSourceFilter{Provider: cmdbcontract.ProviderContainer}, 1, containerSourcePage)
	if err != nil {
		return 0, err
	}
	now := uc.now()
	var clusters []ContainerCluster
	loaded := false
	written := 0
	for _, src := range sources {
		if !src.Enabled {
			continue
		}
		last, ok, err := uc.snaps.LatestSnapshotTime(ctx, src.ID)
		if err != nil {
			return written, err
		}
		if ok && now.Sub(last) < time.Duration(src.IntervalSeconds)*time.Second {
			continue
		}
		if !loaded {
			if clusters, err = uc.platform.Clusters(ctx); err != nil {
				return written, fmt.Errorf("list container clusters: %w", err)
			}
			loaded = true
		}
		resources, err := uc.snapshot(ctx, src, clusters)
		if err != nil {
			uc.log.Warn("container snapshot skipped", "source", src.ID, "error", err)
			continue
		}
		if err := uc.snaps.StoreSnapshot(ctx, src.ID, resources, nil); err != nil {
			return written, fmt.Errorf("store container snapshot for %s: %w", src.ID, err)
		}
		written++
	}
	return written, nil
}

// snapshot 一个采集源的全量快照：配置圈定的（或全部）已启用集群及其节点。
func (uc *ContainerSyncUsecase) snapshot(ctx context.Context, src *SyncSource, clusters []ContainerCluster) ([]cmdbcontract.PluginResource, error) {
	cfg, err := cmdbcontract.DecodeConfig(cmdbcontract.ProviderContainer, src.Config)
	if err != nil {
		return nil, err
	}
	selected := selectContainerClusters(clusters, cfg.(*cmdbcontract.ContainerConfig).ClusterIDs)
	out := make([]cmdbcontract.PluginResource, 0, len(selected)*8)
	for i := range selected {
		c := &selected[i]
		nodes, err := uc.platform.Nodes(ctx, c.ID)
		if err != nil {
			return nil, fmt.Errorf("list nodes of cluster %s: %w", c.Name, err)
		}
		out = append(out, ContainerClusterResource(c))
		for j := range nodes {
			out = append(out, ContainerNodeResource(c, &nodes[j]))
		}
	}
	return out, nil
}

// selectContainerClusters 已启用的集群里取配置圈定的那些（空 = 全部），按名称排序。配置里圈定但已删除 / 停用的
// 集群不进快照：数据面会把它的集群与节点按消失处理（宽限期后退役），与云上删掉资源一致。
func selectContainerClusters(clusters []ContainerCluster, ids []string) []ContainerCluster {
	want := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		want[id] = struct{}{}
	}
	out := make([]ContainerCluster, 0, len(clusters))
	for _, c := range clusters {
		if !c.Enabled {
			continue
		}
		if _, ok := want[c.ID]; len(ids) > 0 && !ok {
			continue
		}
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// ContainerClusterResource 集群 → container_cluster 资源。
func ContainerClusterResource(c *ContainerCluster) cmdbcontract.PluginResource {
	attrs := map[string]any{
		"cluster_id": c.ID, "cluster_name": c.Name, "node_total": c.NodeTotal, "node_ready": c.NodeReady,
	}
	switch c.AccessMode {
	case 1:
		attrs["access_mode"] = "agent"
	case 2:
		attrs["access_mode"] = "direct"
		if c.APIServer != "" {
			attrs["api_server"] = c.APIServer
		}
	}
	switch c.Status {
	case 1:
		attrs["status"] = "online"
	case 2:
		attrs["status"] = "offline"
	default:
		attrs["status"] = "unknown"
	}
	if c.K8sVersion != "" {
		attrs["k8s_version"] = c.K8sVersion
	}
	if c.Description != "" {
		attrs["description"] = c.Description
	}
	name := c.DisplayName
	if name == "" {
		name = c.Name
	}
	return cmdbcontract.PluginResource{ModelCode: cmdbcontract.ModelContainerCluster, ExternalID: c.ID, Name: name, Attrs: attrs}
}

// ContainerNodeResource 节点 → container_node 资源，带「所属集群」关系。
func ContainerNodeResource(c *ContainerCluster, n *ContainerNode) cmdbcontract.PluginResource {
	attrs := map[string]any{
		"cluster_id": c.ID, "cluster_name": c.Name, "node_name": n.Name, "schedulable": n.Schedulable,
		"cpu_cores": int64(math.Ceil(float64(n.CPUMilli) / 1000)), "memory_gb": n.MemoryBytes >> 30, "pod_capacity": n.Pods,
	}
	switch n.Ready {
	case "ready", "not_ready":
		attrs["status"] = n.Ready
	default:
		attrs["status"] = "unknown"
	}
	setIf := func(key, v string) {
		if v != "" {
			attrs[key] = v
		}
	}
	setIf("internal_ip", n.InternalIP)
	setIf("roles", strings.Join(n.Roles, ","))
	setIf("kubelet_version", n.KubeletVersion)
	setIf("container_runtime", n.Runtime)
	setIf("os", n.OS)
	setIf("kernel", n.Kernel)
	setIf("taints", strings.Join(n.Taints, ","))
	switch n.Arch {
	case "":
	case "amd64", "x86_64":
		attrs["arch"] = "x86_64"
	case "arm64", "aarch64":
		attrs["arch"] = "arm64"
	default:
		attrs["arch"] = "other"
	}
	if !n.CreateTime.IsZero() {
		attrs["created_at"] = n.CreateTime.UTC().Format(time.RFC3339)
	}
	return cmdbcontract.PluginResource{
		ModelCode: cmdbcontract.ModelContainerNode, ExternalID: cmdbcontract.ContainerNodeExternalID(c.ID, n.Name), Name: n.Name, Attrs: attrs,
		Relations: []cmdbcontract.StagingRelation{{
			Type: cmdbcontract.RelationClusterHasNode, Direction: cmdbcontract.DirectionIncoming,
			PeerModel: cmdbcontract.ModelContainerCluster, PeerExternalID: c.ID,
		}},
	}
}

// EncodeSnapshot 快照的落库形式（与推送型采集源的请求体里的 resources 同形）。
func EncodeSnapshot(resources []cmdbcontract.PluginResource) ([]byte, error) {
	return json.Marshal(resources)
}
