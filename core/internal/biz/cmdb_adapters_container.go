package biz

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	bizcmdb "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	bizk8s "github.com/lanyulei/reborn/backend/core/internal/biz/k8s"
	kc "github.com/lanyulei/reborn/backend/kit/k8scontract"
)

// cmdbContainerPlatform 容器管理 → CMDB 的只读适配：集群登记直接读 k8s 域，节点经数据面的资源列表接口取；
// 单向依赖 cmdb → k8s。以平台身份（而非某个用户）调用数据面：只读操作、不进审计的用户维度，集群范围检查对
// 管理员身份放行。
type cmdbContainerPlatform struct {
	clusters bizk8s.ClusterReader
	plane    bizk8s.Plane
}

// NewCmdbContainerPlatform 构造容器平台视图。
func NewCmdbContainerPlatform(clusters bizk8s.ClusterReader, plane bizk8s.Plane) bizcmdb.ContainerPlatform {
	return &cmdbContainerPlatform{clusters: clusters, plane: plane}
}

// cmdbSystemUserID 平台自身的用户 ID（数据面审计列是 uuid；只读列表不落审计，这里只是形状要求）。
const cmdbSystemUserID = "00000000-0000-0000-0000-000000000000"

// containerClusterPage 一次读取的集群数（分页取尽）。
const containerClusterPage = 200

// Clusters implements bizcmdb.ContainerPlatform。
func (p *cmdbContainerPlatform) Clusters(ctx context.Context) ([]bizcmdb.ContainerCluster, error) {
	var out []bizcmdb.ContainerCluster
	for page := int64(1); ; page++ {
		items, total, err := p.clusters.List(ctx, bizk8s.ClusterFilter{}, page, containerClusterPage)
		if err != nil {
			return nil, err
		}
		for _, c := range items {
			out = append(out, bizcmdb.ContainerCluster{
				ID: c.ID, Name: c.Name, DisplayName: c.DisplayName, Env: c.Env, AccessMode: c.AccessMode, APIServer: c.APIServer,
				Enabled: c.Enabled, Description: c.Description, Status: c.Runtime.Status, K8sVersion: c.Runtime.K8sVersion,
				NodeTotal: c.Runtime.NodeTotal, NodeReady: c.Runtime.NodeReady,
			})
		}
		if len(items) == 0 || int64(len(out)) >= total {
			return out, nil
		}
	}
}

// Nodes implements bizcmdb.ContainerPlatform：分页取尽节点列表（数据面单页上限 200）。
func (p *cmdbContainerPlatform) Nodes(ctx context.Context, clusterID string) ([]bizcmdb.ContainerNode, error) {
	const pageSize = 200
	var out []bizcmdb.ContainerNode
	for page := 1; ; page++ {
		id := kc.Identity{UserID: cmdbSystemUserID, Username: "system", RoleIDs: []string{}, IsAdmin: true, IssuedAt: time.Now().Unix()}
		raw, err := p.plane.Call(ctx, id, clusterID, kc.OpList, kc.ListRequest{Version: "v1", Resource: "nodes", Page: page, PageSize: pageSize})
		if err != nil {
			return nil, err
		}
		var resp kc.ListResponse
		if err := json.Unmarshal(raw, &resp); err != nil {
			return nil, fmt.Errorf("decode node list: %w", err)
		}
		for i := range resp.Rows {
			out = append(out, containerNodeOf(&resp.Rows[i]))
		}
		if len(resp.Rows) < pageSize || (resp.Total >= 0 && int64(len(out)) >= resp.Total) {
			return out, nil
		}
	}
}

// containerNodeOf 把数据面节点列表的一行转成快照输入（列键见 k8s 数据面的 fillNode）。
func containerNodeOf(row *kc.Row) bizcmdb.ContainerNode {
	n := bizcmdb.ContainerNode{Name: row.Name, CreateTime: row.CreateTime, Schedulable: true}
	cells := row.Cells
	n.InternalIP = cellString(cells, "internalIP")
	n.Roles = cellStrings(cells, "roles")
	n.Taints = cellStrings(cells, "taints")
	n.KubeletVersion = cellString(cells, "version")
	n.Runtime = cellString(cells, "runtime")
	n.OS = cellString(cells, "os")
	n.Kernel = cellString(cells, "kernel")
	n.Arch = cellString(cells, "arch")
	n.CPUMilli = parseMilliCPU(cellString(cells, "cpu"))
	n.MemoryBytes = parseQuantityBytes(cellString(cells, "memory"))
	if v, ok := cells["pods"]; ok {
		switch x := v.(type) {
		case float64:
			n.Pods = int64(x)
		case int64:
			n.Pods = x
		}
	}
	switch state := row.State; {
	case state == "" || strings.HasPrefix(state, "Unknown"):
		n.Ready = "unknown"
	case strings.HasPrefix(state, "NotReady"):
		n.Ready = "not_ready"
		n.Schedulable = !strings.Contains(state, "SchedulingDisabled")
	default:
		n.Ready = "ready"
		n.Schedulable = !strings.Contains(state, "SchedulingDisabled")
	}
	return n
}

func cellString(cells map[string]any, key string) string {
	s, _ := cells[key].(string)
	return s
}

func cellStrings(cells map[string]any, key string) []string {
	switch v := cells[key].(type) {
	case []string:
		return v
	case []any:
		out := make([]string, 0, len(v))
		for _, x := range v {
			if s, ok := x.(string); ok && s != "" {
				out = append(out, s)
			}
		}
		return out
	}
	return nil
}

// parseMilliCPU Kubernetes 的 CPU 量（"8"、"7910m"）→ 毫核；解析不了返回 0。
func parseMilliCPU(s string) int64 {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0
	}
	if m, ok := strings.CutSuffix(s, "m"); ok {
		v, err := strconv.ParseInt(m, 10, 64)
		if err != nil {
			return 0
		}
		return v
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0
	}
	return int64(v * 1000)
}

// parseQuantityBytes 数据面展示用的内存量（"31.2Gi"、"512Mi"、纯字节数或原始的 "32614860Ki"）→ 字节；解析不了返回 0。
func parseQuantityBytes(s string) int64 {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0
	}
	units := []struct {
		suffix string
		mul    float64
	}{{"Ti", 1 << 40}, {"Gi", 1 << 30}, {"Mi", 1 << 20}, {"Ki", 1 << 10}, {"T", 1e12}, {"G", 1e9}, {"M", 1e6}, {"k", 1e3}}
	mul := 1.0
	for _, u := range units {
		if n, ok := strings.CutSuffix(s, u.suffix); ok {
			s, mul = n, u.mul
			break
		}
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0
	}
	return int64(v * mul)
}
