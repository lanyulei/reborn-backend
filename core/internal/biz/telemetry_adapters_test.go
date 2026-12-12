package biz

import (
	"reflect"
	"testing"

	bizk8s "github.com/lanyulei/reborn/backend/core/internal/biz/k8s"
	biztelemetry "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
)

// 容器平台授权行 → 日志链路域的集群范围：按集群名称合并，"*" 表示全部命名空间，没有授权就是空（不是全部）。
func TestK8sScopesOf(t *testing.T) {
	t.Parallel()
	if got := k8sScopesOf(nil); len(got) != 0 {
		t.Fatalf("no grants must yield no scope, got %+v", got)
	}
	got := k8sScopesOf([]*bizk8s.RoleScope{
		{ClusterID: "2", ClusterName: "prod", Namespace: "pay", Level: 1},
		{ClusterID: "2", ClusterName: "prod", Namespace: "app", Level: 2},
		{ClusterID: "2", ClusterName: "prod", Namespace: "pay", Level: 3},
		{ClusterID: "1", ClusterName: "dev", Namespace: "*", Level: 1},
		{ClusterID: "1", ClusterName: "dev", Namespace: "tools", Level: 2},
		{ClusterID: "3", ClusterName: "", Namespace: "x", Level: 1},
		{ClusterID: "4", ClusterName: "edge", Namespace: "", Level: 1},
	})
	want := []biztelemetry.K8sClusterScope{
		{ClusterName: "dev", AllNamespaces: true},
		{ClusterName: "prod", Namespaces: []string{"app", "pay"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}
