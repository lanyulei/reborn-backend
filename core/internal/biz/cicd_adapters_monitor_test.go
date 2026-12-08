package biz

import (
	"context"
	"fmt"
	"testing"
	"time"

	bizcicd "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	bizmonitor "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	"github.com/lanyulei/reborn/backend/core/internal/testfake"
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
)

// 发布后观察窗只认发布之后才出现的问题：手动关闭后被引擎重建的旧告警、被抑制的告警都不算；共享命名空间里
// 别的应用的告警再多（超过一页），本应用的那条也要能读到。
func TestCicdAlertProbeFiringSince(t *testing.T) {
	t.Parallel()
	since := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	store := testfake.NewMonitorStore()
	n := 0
	seed := func(fp, rule string, labels map[string]string, fire time.Time, edit func(*bizmonitor.Alert)) {
		n++
		a := &bizmonitor.Alert{
			ID: fmt.Sprintf("00000000-0000-0000-0000-%012d", n), Fingerprint: fp, RuleName: rule, Labels: labels,
			Status: mc.AlertFiring, Severity: mc.SeverityCritical, FirstFireTime: fire, LastFireTime: fire,
		}
		if edit != nil {
			edit(a)
		}
		store.SeedAlert(a)
	}
	web := map[string]string{"namespace": "shop", "deployment": "web"}
	// 发布前就在告警、发布后被手动关闭，随后重建。
	closed := since.Add(2 * time.Minute)
	seed("fp-old", "old", web, since.Add(-time.Hour), func(a *bizmonitor.Alert) { a.Status, a.ResolveTime = mc.AlertClosed, &closed })
	seed("fp-old", "old", web, since.Add(3*time.Minute), nil)
	// 别的应用的告警占满第一页。
	for i := range cicdAlertScan + 5 {
		seed(fmt.Sprintf("fp-other-%d", i), "other", map[string]string{"namespace": "shop", "deployment": "cart"}, since.Add(time.Minute), nil)
	}
	seed("fp-inhibited", "inhibited", web, since.Add(4*time.Minute), func(a *bizmonitor.Alert) { a.Inhibited = true })
	ref := bizcicd.AlertAppRef{App: "web", Env: "prod", Workloads: []string{"web"}, Targets: []bizcicd.AlertTargetRef{{Namespace: "shop"}}}
	probe := NewCicdAlertProbe(store.Alerts())
	if count, top, err := probe.FiringSince(context.Background(), ref, since); err != nil || count != 0 {
		t.Fatalf("FiringSince() = %d, %q, %v; want nothing new", count, top, err)
	}
	seed("fp-new", "new", web, since.Add(5*time.Minute), nil)
	if count, top, err := probe.FiringSince(context.Background(), ref, since); err != nil || count != 1 || top != "new" {
		t.Fatalf("FiringSince() = %d, %q, %v; want the one new alert", count, top, err)
	}
}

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
