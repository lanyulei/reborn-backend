package biz

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

type fakeContainerPlatform struct {
	clusters []ContainerCluster
	nodes    map[string][]ContainerNode
	nodeErr  map[string]error
}

func (f *fakeContainerPlatform) Clusters(context.Context) ([]ContainerCluster, error) {
	return f.clusters, nil
}

func (f *fakeContainerPlatform) Nodes(_ context.Context, id string) ([]ContainerNode, error) {
	if err := f.nodeErr[id]; err != nil {
		return nil, err
	}
	return f.nodes[id], nil
}

type fakeSnapshotStore struct {
	latest map[string]time.Time
	stored map[string][]cmdbcontract.PluginResource
}

func (f *fakeSnapshotStore) LatestSnapshotTime(_ context.Context, id string) (time.Time, bool, error) {
	t, ok := f.latest[id]
	return t, ok, nil
}

func (f *fakeSnapshotStore) StoreSnapshot(_ context.Context, id string, res []cmdbcontract.PluginResource, _ []string) error {
	if f.stored == nil {
		f.stored = map[string][]cmdbcontract.PluginResource{}
	}
	f.stored[id] = res
	return nil
}

type containerSources struct {
	SyncSourceRepo
	items []*SyncSource
}

func (s containerSources) List(context.Context, SyncSourceFilter, int64, int64) ([]*SyncSource, int64, error) {
	return s.items, int64(len(s.items)), nil
}

// 快照：圈定的已启用集群 + 节点；到期才生成；某个集群拿不到节点整份不写。
func TestContainerSyncUsecase_Run(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	platform := &fakeContainerPlatform{
		clusters: []ContainerCluster{
			{ID: "c1", Name: "prod-a", DisplayName: "生产 A", Enabled: true, AccessMode: 2, APIServer: "https://10.0.0.1:6443", Status: 1, K8sVersion: "v1.31.2", NodeTotal: 2, NodeReady: 1},
			{ID: "c2", Name: "disabled", Enabled: false},
			{ID: "c3", Name: "test", Enabled: true, AccessMode: 1},
		},
		nodes: map[string][]ContainerNode{
			"c1": {
				{Name: "node-1", InternalIP: "10.0.0.11", Roles: []string{"control-plane"}, Ready: "ready", Schedulable: true, KubeletVersion: "v1.31.2", Arch: "amd64", CPUMilli: 7910, MemoryBytes: 32 << 30, Pods: 110, CreateTime: now.Add(-time.Hour)},
				{Name: "node-2", Ready: "not_ready", Arch: "arm64", CPUMilli: 4000},
			},
			"c3": {{Name: "n", Ready: "ready", Schedulable: true}},
		},
		nodeErr: map[string]error{"c3": errors.New("cluster offline")},
	}
	store := &fakeSnapshotStore{latest: map[string]time.Time{"fresh": now.Add(-time.Minute)}}
	sources := containerSources{items: []*SyncSource{
		{ID: "all", Provider: cmdbcontract.ProviderContainer, Config: []byte(`{}`), Enabled: true, IntervalSeconds: 3600},
		{ID: "fresh", Provider: cmdbcontract.ProviderContainer, Config: []byte(`{}`), Enabled: true, IntervalSeconds: 3600},
		{ID: "off", Provider: cmdbcontract.ProviderContainer, Config: []byte(`{}`), Enabled: false, IntervalSeconds: 3600},
		{ID: "one", Provider: cmdbcontract.ProviderContainer, Config: []byte(`{"cluster_ids":["c1"]}`), Enabled: true, IntervalSeconds: 3600},
	}}
	uc := NewContainerSyncUsecase(sources, store, platform, slog.Default())
	uc.now = func() time.Time { return now }

	n, err := uc.Run(context.Background())
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	// all：c3 拿不到节点 → 整份跳过；fresh 未到期；off 停用；one 只有 c1。
	if n != 1 {
		t.Fatalf("Run() = %d snapshots, want 1 (stored %v)", n, store.stored)
	}
	if _, ok := store.stored["all"]; ok {
		t.Fatalf("source all should be skipped when a cluster is unreachable")
	}
	res := store.stored["one"]
	if len(res) != 3 {
		t.Fatalf("snapshot = %d resources, want cluster + 2 nodes: %+v", len(res), res)
	}
	cluster := res[0]
	if cluster.ModelCode != cmdbcontract.ModelContainerCluster || cluster.ExternalID != "c1" || cluster.Name != "生产 A" {
		t.Fatalf("cluster resource = %+v", cluster)
	}
	if cluster.Attrs["access_mode"] != "direct" || cluster.Attrs["status"] != "online" || cluster.Attrs["k8s_version"] != "v1.31.2" || cluster.Attrs["api_server"] != "https://10.0.0.1:6443" {
		t.Fatalf("cluster attrs = %v", cluster.Attrs)
	}
	node := res[1]
	if node.ModelCode != cmdbcontract.ModelContainerNode || node.ExternalID != "c1/node-1" || node.Name != "node-1" {
		t.Fatalf("node resource = %+v", node)
	}
	for key, want := range map[string]any{
		"cluster_id": "c1", "cluster_name": "prod-a", "node_name": "node-1", "internal_ip": "10.0.0.11", "roles": "control-plane",
		"status": "ready", "schedulable": true, "kubelet_version": "v1.31.2", "arch": "x86_64",
		"cpu_cores": int64(8), "memory_gb": int64(32), "pod_capacity": int64(110), "created_at": "2026-12-14T09:00:00Z",
	} {
		if got := node.Attrs[key]; got != want {
			t.Errorf("node attr %s = %v (%T), want %v", key, got, got, want)
		}
	}
	if len(node.Relations) != 1 || node.Relations[0].Type != cmdbcontract.RelationClusterHasNode || node.Relations[0].PeerExternalID != "c1" || node.Relations[0].Direction != cmdbcontract.DirectionIncoming {
		t.Fatalf("node relations = %+v", node.Relations)
	}
	if res[2].Attrs["status"] != "not_ready" || res[2].Attrs["arch"] != "arm64" || res[2].Attrs["cpu_cores"] != int64(4) {
		t.Fatalf("node-2 attrs = %v", res[2].Attrs)
	}
	for _, r := range res {
		if err := r.Validate(); err != nil {
			t.Errorf("%s: %v", r.ExternalID, err)
		}
	}
}
