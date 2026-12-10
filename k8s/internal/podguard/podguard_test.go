package podguard

import (
	"errors"
	"net/http"
	"strings"
	"testing"
)

// wrap 把一份 Pod 规格包进各资源的对象里。
func wrap(resource string, podSpec map[string]any) map[string]any {
	switch resource {
	case "pods":
		return map[string]any{"spec": podSpec}
	case "cronjobs":
		return map[string]any{"spec": map[string]any{"jobTemplate": map[string]any{"spec": map[string]any{"template": map[string]any{"spec": podSpec}}}}}
	}
	return map[string]any{"spec": map[string]any{"template": map[string]any{"spec": podSpec}}}
}

var guardedResources = []struct{ group, resource string }{
	{"", "pods"}, {"", "replicationcontrollers"},
	{"apps", "deployments"}, {"apps", "statefulsets"}, {"apps", "daemonsets"}, {"apps", "replicasets"},
	{"batch", "jobs"}, {"batch", "cronjobs"},
}

func container(sc map[string]any) []any {
	return []any{map[string]any{"name": "c", "image": "nginx", "securityContext": sc}}
}

// 每种资源 × 每个受限字段都命中；干净的规格不命中。
func TestCheckFieldsAcrossResources(t *testing.T) {
	t.Parallel()
	bad := map[string]map[string]any{
		"hostNetwork":           {"hostNetwork": true},
		"hostPID":               {"hostPID": true},
		"hostIPC":               {"hostIPC": true},
		"hostPath":              {"volumes": []any{map[string]any{"name": "v", "hostPath": map[string]any{"path": "/"}}}},
		"privileged":            {"containers": container(map[string]any{"privileged": true})},
		"privileged init":       {"initContainers": container(map[string]any{"privileged": true})},
		"privileged ephemeral":  {"ephemeralContainers": container(map[string]any{"privileged": true})},
		"capability SYS_ADMIN":  {"containers": container(map[string]any{"capabilities": map[string]any{"add": []any{"SYS_ADMIN"}}})},
		"capability ALL":        {"containers": container(map[string]any{"capabilities": map[string]any{"add": []any{"CHOWN", "ALL"}}})},
		"capability CAP_ lower": {"containers": container(map[string]any{"capabilities": map[string]any{"add": []any{"cap_net_admin"}}})},
		"key case":              {"HostNetwork": true},
		"second container":      {"containers": []any{map[string]any{"name": "ok"}, map[string]any{"securityContext": map[string]any{"privileged": true}}}},
	}
	clean := map[string]map[string]any{
		"plain":                {"containers": []any{map[string]any{"name": "c", "image": "nginx"}}},
		"explicit false":       {"hostNetwork": false, "hostPID": false, "hostIPC": false, "containers": container(map[string]any{"privileged": false})},
		"baseline capability":  {"containers": container(map[string]any{"capabilities": map[string]any{"add": []any{"NET_BIND_SERVICE", "CHOWN"}, "drop": []any{"ALL"}}})},
		"other volumes":        {"volumes": []any{map[string]any{"name": "v", "emptyDir": map[string]any{}}, map[string]any{"name": "c", "configMap": map[string]any{"name": "x"}}}},
		"restricted hardening": {"containers": container(map[string]any{"runAsNonRoot": true, "allowPrivilegeEscalation": false})},
	}
	for _, r := range guardedResources {
		if !Guarded(r.group, r.resource) {
			t.Fatalf("%s/%s must be guarded", r.group, r.resource)
		}
		for name, spec := range bad {
			if hits := Check(r.group, r.resource, wrap(r.resource, spec)); len(hits) == 0 {
				t.Errorf("%s/%s, %s: not detected", r.group, r.resource, name)
			}
		}
		for name, spec := range clean {
			if hits := Check(r.group, r.resource, wrap(r.resource, spec)); len(hits) != 0 {
				t.Errorf("%s/%s, %s: false positive %v", r.group, r.resource, name, hits)
			}
		}
	}
	// 旧集群 extensions 组下的工作负载同样在范围内。
	if hits := Check("extensions", "deployments", wrap("deployments", bad["hostPID"])); len(hits) != 1 {
		t.Errorf("extensions/deployments: %v", hits)
	}
	// 命中的字段路径写清楚是哪一个。
	hits := Check("apps", "deployments", wrap("deployments", map[string]any{
		"hostNetwork": true, "containers": container(map[string]any{"privileged": true}),
	}))
	got := Describe(hits)
	for _, want := range []string{"spec.template.spec.hostNetwork", "spec.template.spec.containers[0].securityContext.privileged"} {
		if !strings.Contains(got, want) {
			t.Errorf("Describe() = %q, lacks %q", got, want)
		}
	}
}

// 范围外的资源不检查：其它类型里出现同名字段不算。
func TestCheckIgnoresOtherResources(t *testing.T) {
	t.Parallel()
	spec := map[string]any{"hostNetwork": true, "containers": container(map[string]any{"privileged": true})}
	for _, r := range []struct{ group, resource string }{
		{"", "configmaps"}, {"", "services"}, {"", "secrets"}, {"networking.k8s.io", "ingresses"},
		{"example.com", "deployments"}, {"apps", "pods"}, {"", "podtemplates"},
	} {
		if Guarded(r.group, r.resource) {
			t.Errorf("%s/%s must not be guarded", r.group, r.resource)
		}
		if hits := Check(r.group, r.resource, wrap("deployments", spec)); hits != nil {
			t.Errorf("%s/%s: %v", r.group, r.resource, hits)
		}
		if hits, err := CheckRequest(r.group, r.resource, http.MethodPost, "application/vnd.kubernetes.protobuf", "", []byte{0x6b, 0x38, 0x73}); hits != nil || err != nil {
			t.Errorf("%s/%s request: %v, %v; unguarded resources pass untouched", r.group, r.resource, hits, err)
		}
	}
	// 字段在别的层级（不是 Pod 规格的位置）不算。
	if hits := Check("apps", "deployments", map[string]any{"spec": map[string]any{"hostNetwork": true}, "metadata": map[string]any{"annotations": map[string]any{"privileged": "true"}}}); hits != nil {
		t.Errorf("field outside the pod spec: %v", hits)
	}
}

func TestCheckRequest(t *testing.T) {
	t.Parallel()
	const (
		jsonT  = "application/json"
		yamlT  = "application/yaml"
		merge  = "application/merge-patch+json"
		smp    = "application/strategic-merge-patch+json"
		ssa    = "application/apply-patch+yaml"
		jpatch = "application/json-patch+json"
	)
	cases := []struct {
		name, method, contentType, encoding, body string
		hit, unverifiable                         bool
	}{
		// 合法请求照常通过。
		{name: "create clean", method: "POST", contentType: jsonT, body: `{"spec":{"template":{"spec":{"containers":[{"name":"c","image":"nginx"}]}}}}`},
		{name: "create clean with charset", method: "POST", contentType: "application/json; charset=utf-8", body: `{"spec":{"replicas":2}}`},
		{name: "create clean, no content type", method: "POST", body: `{"spec":{"replicas":2}}`},
		{name: "update clean yaml", method: "PUT", contentType: yamlT, body: "spec:\n  template:\n    spec:\n      containers:\n      - name: c\n        image: nginx\n"},
		{name: "scale by merge patch", method: "PATCH", contentType: merge, body: `{"spec":{"replicas":3}}`},
		{name: "image by strategic patch", method: "PATCH", contentType: smp, body: `{"spec":{"template":{"spec":{"containers":[{"name":"c","image":"nginx:2"}]}}}}`},
		{name: "strategic patch with directives", method: "PATCH", contentType: smp, body: `{"spec":{"template":{"spec":{"$setElementOrder/containers":[{"name":"c"}],"containers":[{"name":"c","$patch":"delete"}]}}}}`},
		{name: "server-side apply clean", method: "PATCH", contentType: ssa, body: "apiVersion: apps/v1\nkind: Deployment\nspec:\n  replicas: 1\n"},
		{name: "json patch clean", method: "PATCH", contentType: jpatch, body: `[{"op":"replace","path":"/spec/replicas","value":3},{"op":"remove","path":"/spec/template/spec/hostNetwork"},{"op":"test","path":"/spec/replicas","value":3},{"op":"add","path":"/spec/template/spec/containers/0/image","value":"nginx:2"}]`},
		{name: "labels differing by case", method: "PATCH", contentType: merge, body: `{"metadata":{"labels":{"App":"a","app":"b"}}}`},
		{name: "turn the flag off", method: "PATCH", contentType: merge, body: `{"spec":{"template":{"spec":{"hostNetwork":false,"hostPID":null}}}}`},
		{name: "delete is never checked", method: "DELETE", contentType: "application/vnd.kubernetes.protobuf", body: "\x00"},

		// 命中。
		{name: "create privileged", method: "POST", contentType: jsonT, body: `{"spec":{"template":{"spec":{"containers":[{"name":"c","securityContext":{"privileged":true}}]}}}}`, hit: true},
		{name: "update hostPath yaml", method: "PUT", contentType: yamlT, body: "spec:\n  template:\n    spec:\n      volumes:\n      - name: root\n        hostPath:\n          path: /\n", hit: true},
		{name: "merge patch hostNetwork", method: "PATCH", contentType: merge, body: `{"spec":{"template":{"spec":{"hostNetwork":true}}}}`, hit: true},
		{name: "strategic patch privileged", method: "PATCH", contentType: smp, body: `{"spec":{"template":{"spec":{"containers":[{"name":"c","securityContext":{"privileged":true}}]}}}}`, hit: true},
		{name: "server-side apply hostPID", method: "PATCH", contentType: ssa, body: "spec:\n  template:\n    spec:\n      hostPID: true\n", hit: true},
		{name: "server-side apply as json", method: "PATCH", contentType: ssa, body: `{"spec":{"template":{"spec":{"hostIPC":true}}}}`, hit: true},
		{name: "json patch flag", method: "PATCH", contentType: jpatch, body: `[{"op":"add","path":"/spec/template/spec/hostNetwork","value":true}]`, hit: true},
		{name: "json patch container field", method: "PATCH", contentType: jpatch, body: `[{"op":"replace","path":"/spec/template/spec/containers/0/securityContext/privileged","value":true}]`, hit: true},
		{name: "json patch append volume", method: "PATCH", contentType: jpatch, body: `[{"op":"add","path":"/spec/template/spec/volumes/-","value":{"name":"r","hostPath":{"path":"/"}}}]`, hit: true},
		{name: "json patch append capability", method: "PATCH", contentType: jpatch, body: `[{"op":"add","path":"/spec/template/spec/containers/1/securityContext/capabilities/add/-","value":"SYS_ADMIN"}]`, hit: true},
		{name: "json patch whole template", method: "PATCH", contentType: jpatch, body: `[{"op":"replace","path":"/spec/template","value":{"spec":{"hostPID":true}}}]`, hit: true},
		{name: "json patch whole object", method: "PATCH", contentType: jpatch, body: `[{"op":"replace","path":"","value":{"spec":{"template":{"spec":{"hostPID":true}}}}}]`, hit: true},
		{name: "json patch later op", method: "PATCH", contentType: jpatch, body: `[{"op":"replace","path":"/spec/replicas","value":1},{"op":"add","path":"/spec/template/spec/hostIPC","value":true}]`, hit: true},

		// 无法可靠解析：保守拒绝。
		{name: "protobuf", method: "POST", contentType: "application/vnd.kubernetes.protobuf", body: "k8s\x00", unverifiable: true},
		{name: "cbor", method: "PATCH", contentType: "application/apply-patch+cbor", body: "\xa0", unverifiable: true},
		{name: "gzip", method: "POST", contentType: jsonT, encoding: "gzip", body: "\x1f\x8b", unverifiable: true},
		{name: "broken json", method: "POST", contentType: jsonT, body: `{"spec":`, unverifiable: true},
		{name: "trailing content", method: "POST", contentType: jsonT, body: `{"spec":{}} {"spec":{"template":{"spec":{"hostPID":true}}}}`, unverifiable: true},
		{name: "duplicate keys hide a field", method: "POST", contentType: jsonT, body: `{"spec":{"template":{"spec":{"hostNetwork":true}}},"spec":{"replicas":1}}`, unverifiable: true},
		{name: "not an object", method: "POST", contentType: jsonT, body: `[1]`, unverifiable: true},
		{name: "empty body", method: "POST", contentType: jsonT, body: ``, unverifiable: true},
		{name: "json patch copy", method: "PATCH", contentType: jpatch, body: `[{"op":"copy","from":"/spec/template/spec/shareProcessNamespace","path":"/spec/template/spec/hostPID"}]`, unverifiable: true},
		{name: "json patch move", method: "PATCH", contentType: jpatch, body: `[{"op":"move","from":"/a","path":"/b"}]`, unverifiable: true},
		{name: "json patch not a list", method: "PATCH", contentType: jpatch, body: `{"op":"add"}`, unverifiable: true},
		{name: "patch with a plain json type", method: "PATCH", contentType: jsonT, body: `{}`, unverifiable: true},
		{name: "deep nesting", method: "POST", contentType: jsonT, body: strings.Repeat("[", 100000), unverifiable: true},
	}
	for _, c := range cases {
		hits, err := CheckRequest("apps", "deployments", c.method, c.contentType, c.encoding, []byte(c.body))
		if (len(hits) > 0) != c.hit || errors.Is(err, ErrUnverifiable) != c.unverifiable || (err != nil && !c.unverifiable) {
			t.Errorf("%s: hits = %v, err = %v; want hit = %v, unverifiable = %v", c.name, hits, err, c.hit, c.unverifiable)
		}
	}
	// Pod 的规格在 /spec。
	if hits, err := CheckRequest("", "pods", "PATCH", jpatch, "", []byte(`[{"op":"add","path":"/spec/hostNetwork","value":true}]`)); len(hits) != 1 || err != nil {
		t.Errorf("pod json patch: %v, %v", hits, err)
	}
	if hits, err := CheckRequest("batch", "cronjobs", "PATCH", merge, "", []byte(`{"spec":{"jobTemplate":{"spec":{"template":{"spec":{"hostNetwork":true}}}}}}`)); len(hits) != 1 || err != nil {
		t.Errorf("cronjob merge patch: %v, %v", hits, err)
	}
}

func TestCheckManifest(t *testing.T) {
	t.Parallel()
	manifest := `
apiVersion: v1
kind: ConfigMap
metadata: {name: cfg}
data: {hostNetwork: "true"}
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: web}
spec:
  template:
    spec:
      containers:
      - {name: c, image: nginx}
---
apiVersion: apps/v1
kind: DaemonSet
metadata: {name: agent}
spec:
  template:
    spec:
      hostPID: true
      containers:
      - {name: c, image: x, securityContext: {privileged: true}}
---
apiVersion: v1
kind: List
items:
- apiVersion: v1
  kind: Pod
  metadata: {name: p}
  spec: {hostNetwork: true}
`
	hits, err := CheckManifest([]byte(manifest))
	if err != nil || len(hits) != 3 {
		t.Fatalf("CheckManifest = %v, %v; want 3 hits", hits, err)
	}
	if got := Describe(hits); !strings.Contains(got, "DaemonSet/agent: spec.template.spec.hostPID") || !strings.Contains(got, "Pod/p: spec.hostNetwork") {
		t.Errorf("Describe() = %q", got)
	}
	if hits, err := CheckManifest([]byte("apiVersion: v1\nkind: Service\nmetadata: {name: s}\n---\n\n---\n")); err != nil || len(hits) != 0 {
		t.Errorf("clean manifest: %v, %v", hits, err)
	}
	if _, err := CheckManifest([]byte("kind: Pod\nspec: [unclosed\n")); !errors.Is(err, ErrUnverifiable) {
		t.Errorf("broken manifest: err = %v", err)
	}
}
