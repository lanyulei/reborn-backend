package biz

import (
	"strings"
	"testing"
)

func TestBatchSplitting(t *testing.T) {
	t.Parallel()
	cases := []struct {
		targets int
		size    int32
		total   int
		starts  []int // 第 2 批起每批的首个目标序号
	}{
		{targets: 1, size: 0, total: 1},
		{targets: 5, size: 0, total: 1},
		{targets: 5, size: 2, total: 3, starts: []int{2, 4}},
		{targets: 4, size: 2, total: 2, starts: []int{2}},
		{targets: 3, size: 5, total: 1},
		{targets: 0, size: 2, total: 0},
	}
	for _, c := range cases {
		if got := batchTotal(c.targets, c.size); got != c.total {
			t.Errorf("batchTotal(%d, %d) = %d, want %d", c.targets, c.size, got, c.total)
		}
		var starts []int
		for i := 0; i < c.targets; i++ {
			if batchStartsAt(i, c.size) {
				starts = append(starts, i)
				if want := i/int(c.size) + 1; batchOf(i, c.size) != want {
					t.Errorf("batchOf(%d, %d) = %d, want %d", i, c.size, batchOf(i, c.size), want)
				}
			}
		}
		if itoaList(starts) != itoaList(c.starts) {
			t.Errorf("batch starts for %d/%d = %v, want %v", c.targets, c.size, starts, c.starts)
		}
	}
	if batchOf(7, 0) != 1 {
		t.Errorf("batchOf without batching must be 1")
	}
	if n, ok := parseBatchRef(batchRef(3)); !ok || n != 3 {
		t.Errorf("parseBatchRef(batchRef(3)) = %d, %v", n, ok)
	}
	for _, bad := range []string{"", "helm:x", "batch:", "batch:0", "batch:x"} {
		if _, ok := parseBatchRef(bad); ok {
			t.Errorf("parseBatchRef(%q) must fail", bad)
		}
	}
}

func itoaList(xs []int) string {
	parts := make([]string, 0, len(xs))
	for _, x := range xs {
		parts = append(parts, itoa(int64(x)))
	}
	return "[" + strings.Join(parts, ",") + "]"
}

func TestRenderFormManifests(t *testing.T) {
	t.Parallel()
	f := &FormDeploy{Replicas: 2, Port: 80, TargetPort: 8080, Env: map[string]string{"B": "${VERSION}", "A": "x"}, CPU: "500m", Memory: "256Mi", HealthPath: "/healthz", ServiceType: "ClusterIP"}
	if err := normalizeForm(f); err != nil {
		t.Fatalf("normalizeForm: %v", err)
	}
	out, err := renderFormManifests("web", "registry/app:1@sha256:abc", f, map[string]string{"VERSION": "v1"})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	for _, want := range []string{
		"kind: Deployment", "kind: Service", "app: web", "image: registry/app:1@sha256:abc", "replicas: 2", "containerPort: 8080",
		"port: 80", "value: v1", "cpu: 500m", "memory: 256Mi", "path: /healthz", "readinessProbe", "type: ClusterIP", "\n---\n",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("rendered manifest lacks %q:\n%s", want, out)
		}
	}
	// 环境变量按名字排序，输出稳定。
	if strings.Index(out, "name: A") > strings.Index(out, "name: B") {
		t.Errorf("env must be sorted by name")
	}
	bad := []*FormDeploy{
		nil,
		{Replicas: 0, Port: 80},
		{Replicas: 1, Port: 0},
		{Replicas: 1, Port: 80, ServiceType: "LoadBalancer"},
		{Replicas: 1, Port: 80, CPU: "lots"},
		{Replicas: 1, Port: 80, HealthPath: "healthz"},
	}
	for i, b := range bad {
		if err := normalizeForm(b); err == nil {
			t.Errorf("case %d: normalizeForm must reject %+v", i, b)
		}
	}
	// TargetPort 缺省 = Port。
	d := &FormDeploy{Replicas: 1, Port: 9000}
	if err := normalizeForm(d); err != nil || d.TargetPort != 9000 || d.ServiceType != "ClusterIP" {
		t.Errorf("defaults: %+v (%v)", d, err)
	}
}

func TestExpandHostParams(t *testing.T) {
	t.Parallel()
	vars := map[string]string{"IMAGE": "img@sha256:1", "VERSION": "v2", "APP": "api", "ENV": "prod", "ARTIFACT": "api.tgz"}
	got := expandHostParams(map[string]string{"pkg": "${ARTIFACT}", "tag": "${APP}-${VERSION}", "plain": "x", "unknown": "${NOPE}"}, vars)
	want := map[string]string{"pkg": "api.tgz", "tag": "api-v2", "plain": "x", "unknown": ""}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("param %s = %q, want %q", k, got[k], v)
		}
	}
	if !validArtifactSHA256(strings.Repeat("a", 64)) || validArtifactSHA256("ABC") || validArtifactSHA256(strings.Repeat("g", 64)) {
		t.Errorf("validArtifactSHA256 wrong")
	}
}

func TestTrainBatches(t *testing.T) {
	t.Parallel()
	items := []*TrainItem{{Batch: 2}, {Batch: 1}, {Batch: 2}, {Batch: 4}}
	if got := batchNumbers(items); len(got) != 3 || got[0] != 1 || got[1] != 2 || got[2] != 4 {
		t.Errorf("batchNumbers = %v", got)
	}
	if nextBatch(items, 1) != 2 || nextBatch(items, 2) != 4 || nextBatch(items, 4) != 0 {
		t.Errorf("nextBatch wrong")
	}
}
