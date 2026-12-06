package biz

import (
	"testing"

	bizcicd "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
)

func TestCicdAlertMatches(t *testing.T) {
	t.Parallel()
	ref := bizcicd.AlertAppRef{
		App: "web", Env: "prod", Workloads: []string{"web", "web-api"},
		Targets: []bizcicd.AlertTargetRef{{ClusterID: "c-prod", ClusterName: "prod-sh", Namespace: "shop"}},
	}
	cases := []struct {
		name   string
		labels map[string]string
		want   bool
	}{
		{"workload in target namespace, no cluster label", map[string]string{"namespace": "shop", "deployment": "web-api"}, true},
		{"pod prefix, cluster by name", map[string]string{"namespace": "shop", "pod": "web-7c9f-abcde", "cluster": "prod-sh"}, true},
		{"cluster by id", map[string]string{"namespace": "shop", "app": "web", "cluster_id": "c-prod"}, true},
		{"same namespace and workload on another cluster", map[string]string{"namespace": "shop", "deployment": "web", "cluster": "staging-sh"}, false},
		{"other namespace", map[string]string{"namespace": "pay", "deployment": "web"}, false},
		{"other workload", map[string]string{"namespace": "shop", "deployment": "cart"}, false},
		{"bare app label", map[string]string{"app": "web"}, false},
		{"app with matching env", map[string]string{"app": "web", "environment": "prod"}, true},
		{"app with another env", map[string]string{"app": "web", "env": "staging"}, false},
		{"app with env on another cluster", map[string]string{"app": "web", "env": "prod", "cluster_name": "prod-bj"}, false},
	}
	for _, c := range cases {
		if got := cicdAlertMatches(c.labels, ref); got != c.want {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
	// 目标没有集群信息时无从比较：不因集群标签而排除。
	ref.Targets = []bizcicd.AlertTargetRef{{Namespace: "shop"}}
	if !cicdAlertMatches(map[string]string{"namespace": "shop", "deployment": "web", "cluster": "anything"}, ref) {
		t.Error("a target without cluster info must not be excluded by a cluster label")
	}
}
