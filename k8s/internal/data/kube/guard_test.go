package kube

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/lanyulei/reborn/backend/k8s/internal/biz"
	"github.com/lanyulei/reborn/backend/kit/k8scontract"
)

func TestParseWorkloadGuard(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]bool{"": false, "off": false, " OFF ": false, "enforce": true, "Enforce": true} {
		if got, err := ParseWorkloadGuard(in); err != nil || got != want {
			t.Errorf("ParseWorkloadGuard(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"on", "true", "enforced", "audit"} {
		if _, err := ParseWorkloadGuard(in); err == nil {
			t.Errorf("ParseWorkloadGuard(%q) must fail: a mistyped switch must not silently mean off", in)
		}
	}
}

// guardScopes 授权读取的替身。
type guardScopes struct {
	scopes []biz.Scope
	err    error
}

func (g guardScopes) Scopes(context.Context, string) ([]biz.Scope, error) { return g.scopes, g.err }

const (
	privilegedPod = "apiVersion: v1\nkind: Pod\nmetadata:\n  name: p\nspec:\n  hostNetwork: true\n  containers:\n  - name: c\n    image: nginx\n    securityContext:\n      privileged: true\n"
	plainPod      = "apiVersion: v1\nkind: Pod\nmetadata:\n  name: p\nspec:\n  containers:\n  - name: c\n    image: nginx\n"
)

// 清单应用路径：守卫关闭（缺省）时一切照旧；开启后「开发」档位提交带特权字段的 Pod 被拒绝（请求不到集群），
// 干净的 Pod、集群管理员、平台超管照常。
func TestWorkloadGuardOnManifestApply(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	creates := 0
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			clusterNotFound(w)
			return
		}
		mu.Lock()
		creates++
		mu.Unlock()
		var obj map[string]any
		_ = json.NewDecoder(r.Body).Decode(&obj)
		_ = json.NewEncoder(w).Encode(obj)
	})
	created := func() int {
		mu.Lock()
		defer mu.Unlock()
		n := creates
		creates = 0
		return n
	}
	u := fakeClusterUser(t, handler)
	dev := []biz.Scope{{RoleID: role1, Namespace: "a", Level: k8scontract.LevelEdit}}
	u.c.m.scopes = guardScopes{scopes: dev}
	apply := func(yaml string) error {
		_, _, err := u.apply(k8scontract.ApplyRequest{Ref: k8scontract.Ref{Version: "v1", Resource: "pods", Namespace: "a"}, YAML: yaml})
		return err
	}
	manifest := func(yaml string) (k8scontract.ManifestResponse, error) {
		out, _, err := u.manifest(k8scontract.ManifestRequest{Namespace: "a", YAML: yaml}, true)
		return out, err
	}

	// 缺省（关闭）：带特权字段的 Pod 照常提交到集群——与引入守卫之前一致。
	if err := apply(privilegedPod); err != nil || created() != 1 {
		t.Fatalf("guard off: err = %v; the request must reach the cluster", err)
	}

	u.c.m.opts.WorkloadGuard = true
	err := apply(privilegedPod)
	be := biz.AsError(err)
	if err == nil || be.Code != http.StatusForbidden || !strings.Contains(be.Message, "spec.hostNetwork") ||
		!strings.Contains(be.Message, "spec.containers[0].securityContext.privileged") {
		t.Fatalf("guard on, developer: err = %v; want 403 naming the fields", err)
	}
	if n := created(); n != 0 {
		t.Fatalf("guard on, developer: %d create request(s) reached the cluster", n)
	}
	// 预览同样在提交前指出来。
	if _, err := u.preview(k8scontract.ApplyRequest{Ref: k8scontract.Ref{Version: "v1", Resource: "pods", Namespace: "a"}, YAML: privilegedPod}); biz.AsError(err).Code != http.StatusForbidden {
		t.Fatalf("preview: err = %v, want 403", err)
	}
	// 多文档清单：命中的那个对象报错，整份不提交。
	out, err := manifest(plainPod + "---\n" + strings.Replace(privilegedPod, "name: p", "name: q", 1))
	if err != nil || out.OK || len(out.Items) != 2 || out.Items[0].Error != "" || !strings.Contains(out.Items[1].Error, "workload guard") {
		t.Fatalf("manifest: %+v, %v", out, err)
	}
	created() // 预检的 dry-run 请求不计
	// 干净的 Pod 照常。
	if err := apply(plainPod); err != nil || created() != 1 {
		t.Fatalf("guard on, clean pod: %v", err)
	}
	// 范围外的资源照常（ConfigMap 里出现同名键不算）。
	if out, err := manifest("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: cm\ndata:\n  hostNetwork: \"true\"\n"); err != nil || !out.OK {
		t.Fatalf("guard on, configmap: %+v, %v", out, err)
	}
	created()

	// 集群管理员档位、平台超管不受约束。
	u.c.m.scopes = guardScopes{scopes: append(dev, biz.Scope{RoleID: role1, Namespace: k8scontract.AllNamespaces, Level: k8scontract.LevelClusterAdmin})}
	if err := apply(privilegedPod); err != nil || created() != 1 {
		t.Fatalf("guard on, cluster admin: %v", err)
	}
	u.c.m.scopes = guardScopes{scopes: dev}
	u.id.IsAdmin = true
	if err := apply(privilegedPod); err != nil || created() != 1 {
		t.Fatalf("guard on, platform admin: %v", err)
	}
	u.id.IsAdmin = false
	// 授权读不出来：拒绝，不放行。
	u.c.m.scopes = guardScopes{err: errors.New("db down")}
	if err := apply(privilegedPod); err == nil || created() != 0 {
		t.Fatalf("guard on, scopes unreadable: err = %v; must not reach the cluster", err)
	}
}

// 透传路径（限时 kubeconfig）：同一口径；请求体检查后原样转给集群。
func TestWorkloadGuardOnKubeProxy(t *testing.T) {
	t.Parallel()
	type seen struct{ method, path, contentType, body string }
	var mu sync.Mutex
	var got []seen
	cluster := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		got = append(got, seen{r.Method, r.URL.Path, r.Header.Get("Content-Type"), string(body)})
		mu.Unlock()
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer cluster.Close()
	forwarded := func() []seen {
		mu.Lock()
		defer mu.Unlock()
		out := got
		got = nil
		return out
	}

	dev := []biz.Scope{{RoleID: role1, Namespace: "a", Level: k8scontract.LevelEdit}}
	m := NewManager(nil, guardScopes{scopes: dev}, nil, OfflineDialer{}, Options{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	cl := &biz.Cluster{ID: "c1", Name: "c1"}
	c := &conn{m: m, cluster: cl, host: cluster.URL}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	defer c.cancel()
	c.userRT = userRoundTripper{next: bearerRoundTripper{token: "platform-token", next: http.DefaultTransport}}
	c.userH1 = c.userRT
	m.conns[cl.ID] = c

	do := func(id biz.Identity, method, path, contentType, body string) *httptest.ResponseRecorder {
		t.Helper()
		h, err := m.KubeHandler(cl, id)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(method, "http://plane"+path, bytes.NewReader([]byte(body)))
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	developer := biz.Identity{UserID: uid1, RoleIDs: []string{role1}}
	const (
		deployments = "/apis/apps/v1/namespaces/a/deployments"
		privileged  = `{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"d"},"spec":{"template":{"spec":{"hostPID":true,"containers":[{"name":"c","image":"x","securityContext":{"privileged":true}}]}}}}`
		clean       = `{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"d"},"spec":{"template":{"spec":{"containers":[{"name":"c","image":"x"}]}}}}`
	)

	// 缺省（关闭）：原样透传。
	if rec := do(developer, http.MethodPost, deployments, "application/json", privileged); rec.Code != http.StatusOK {
		t.Fatalf("guard off: HTTP %d", rec.Code)
	}
	if f := forwarded(); len(f) != 1 || f[0].body != privileged {
		t.Fatalf("guard off: forwarded = %+v", f)
	}

	m.opts.WorkloadGuard = true
	denied := []struct{ name, method, path, contentType, body, want string }{
		{"create privileged", http.MethodPost, deployments, "application/json", privileged, "hostPID"},
		{"update privileged", http.MethodPut, deployments + "/d", "application/json", privileged, "privileged"},
		{"merge patch", http.MethodPatch, deployments + "/d", "application/merge-patch+json", `{"spec":{"template":{"spec":{"hostNetwork":true}}}}`, "hostNetwork"},
		{"strategic patch", http.MethodPatch, deployments + "/d", "application/strategic-merge-patch+json", `{"spec":{"template":{"spec":{"volumes":[{"name":"r","hostPath":{"path":"/"}}]}}}}`, "hostPath"},
		{"server-side apply", http.MethodPatch, deployments + "/d", "application/apply-patch+yaml", "spec:\n  template:\n    spec:\n      hostIPC: true\n", "hostIPC"},
		{"json patch", http.MethodPatch, deployments + "/d", "application/json-patch+json", `[{"op":"add","path":"/spec/template/spec/containers/0/securityContext/capabilities/add/-","value":"SYS_ADMIN"}]`, "SYS_ADMIN"},
		{"pod", http.MethodPost, "/api/v1/namespaces/a/pods", "application/json", `{"spec":{"hostNetwork":true}}`, "hostNetwork"},
		{"cronjob", http.MethodPost, "/apis/batch/v1/namespaces/a/cronjobs", "application/json", `{"spec":{"jobTemplate":{"spec":{"template":{"spec":{"hostNetwork":true}}}}}}`, "hostNetwork"},
		{"protobuf body", http.MethodPost, deployments, "application/vnd.kubernetes.protobuf", "k8s\x00\x01", "cannot be verified"},
		{"json patch copy", http.MethodPatch, deployments + "/d", "application/json-patch+json", `[{"op":"copy","from":"/spec/paused","path":"/spec/template/spec/hostPID"}]`, "cannot be verified"},
	}
	for _, d := range denied {
		rec := do(developer, d.method, d.path, d.contentType, d.body)
		if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "workload guard") || !strings.Contains(rec.Body.String(), d.want) {
			t.Errorf("%s: HTTP %d %s; want 403 mentioning %q", d.name, rec.Code, rec.Body.String(), d.want)
		}
		if f := forwarded(); len(f) != 0 {
			t.Errorf("%s: the request reached the cluster: %+v", d.name, f)
		}
	}
	// 超过检查上限的请求体：413。
	if rec := do(developer, http.MethodPost, deployments, "application/json", strings.Repeat(" ", maxGuardBody+1)); rec.Code != http.StatusRequestEntityTooLarge || len(forwarded()) != 0 {
		t.Errorf("oversized body: HTTP %d", rec.Code)
	}

	allowed := []struct {
		name                            string
		id                              biz.Identity
		method, path, contentType, body string
	}{
		{"clean create", developer, http.MethodPost, deployments, "application/json", clean},
		{"scale patch", developer, http.MethodPatch, deployments + "/d", "application/merge-patch+json", `{"spec":{"replicas":3}}`},
		{"read", developer, http.MethodGet, deployments, "", ""},
		{"delete", developer, http.MethodDelete, deployments + "/d", "", ""},
		{"subresource", developer, http.MethodPut, deployments + "/d/scale", "application/vnd.kubernetes.protobuf", "k8s\x00"},
		{"unguarded resource", developer, http.MethodPost, "/api/v1/namespaces/a/configmaps", "application/vnd.kubernetes.protobuf", "k8s\x00"},
		{"platform admin", biz.Identity{UserID: uid1, IsAdmin: true}, http.MethodPost, deployments, "application/json", privileged},
	}
	for _, a := range allowed {
		rec := do(a.id, a.method, a.path, a.contentType, a.body)
		f := forwarded()
		if rec.Code != http.StatusOK || len(f) != 1 || f[0].body != a.body || f[0].method != a.method || f[0].path != a.path || f[0].contentType != a.contentType {
			t.Errorf("%s: HTTP %d, forwarded = %+v; the request must reach the cluster unchanged", a.name, rec.Code, f)
		}
	}
	// 集群管理员档位：不读请求体、原样流过（protobuf 也行）。
	m.scopes = guardScopes{scopes: []biz.Scope{{RoleID: role1, Namespace: k8scontract.AllNamespaces, Level: k8scontract.LevelClusterAdmin}}}
	if rec := do(developer, http.MethodPost, deployments, "application/vnd.kubernetes.protobuf", "k8s\x00"); rec.Code != http.StatusOK || len(forwarded()) != 1 {
		t.Errorf("cluster admin: HTTP %d", rec.Code)
	}
}

// Helm 路径的后渲染器：命中即拒绝并记下 403 的原因；干净的清单原样返回。
func TestHelmGuardRenderer(t *testing.T) {
	t.Parallel()
	m := NewManager(nil, guardScopes{}, nil, OfflineDialer{}, Options{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	c := &conn{m: m, cluster: &biz.Cluster{ID: "c1"}}
	id := biz.Identity{UserID: uid1, RoleIDs: []string{role1}}
	if g, err := c.helmGuard(context.Background(), id); g != nil || err != nil {
		t.Fatalf("guard off: %v, %v; want no renderer", g, err)
	}
	m.opts.WorkloadGuard = true
	if g, err := c.helmGuard(context.Background(), biz.Identity{UserID: uid1, IsAdmin: true}); g != nil || err != nil {
		t.Fatalf("admin: %v, %v; want no renderer", g, err)
	}
	g, err := c.helmGuard(context.Background(), id)
	if g == nil || err != nil {
		t.Fatalf("developer: %v, %v; want a renderer", g, err)
	}
	clean := bytes.NewBufferString("apiVersion: apps/v1\nkind: Deployment\nmetadata: {name: web}\nspec: {template: {spec: {containers: [{name: c, image: x}]}}}\n")
	if out, err := g.Run(clean); err != nil || out != clean || g.denied != nil {
		t.Fatalf("clean chart: %v, %v", out, err)
	}
	bad := bytes.NewBufferString("apiVersion: apps/v1\nkind: DaemonSet\nmetadata: {name: agent}\nspec: {template: {spec: {hostPID: true}}}\n")
	if _, err := g.Run(bad); biz.AsError(err).Code != http.StatusForbidden || g.denied == nil || !strings.Contains(err.Error(), "DaemonSet/agent") {
		t.Fatalf("privileged chart: err = %v", err)
	}
}
