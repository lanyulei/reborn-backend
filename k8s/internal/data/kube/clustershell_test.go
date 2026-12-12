package kube

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/k8s/internal/biz"
	"github.com/lanyulei/reborn/backend/kit/k8scontract"

	"github.com/coder/websocket"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// shellFixture 假集群：reborn-system 起初不存在；接受工具容器组的创建并按设定报告它的状态；
// 非 TTY 的 exec 记下命令与 stdin，探测命令按设定成功或失败；TTY 的 exec 输出一行后结束。
type shellFixture struct {
	mu sync.Mutex
	// waiting 非空 = 容器停在这个等待原因上（如 ErrImagePull）；空 = 运行中。
	waiting string
	// probeFail 探测命令以非零码退出，stderr 为它。
	probeFail string
	// hold 非 nil = 容器一直处于创建中，直到它被关闭。
	hold chan struct{}

	// relayMissing 镜像里没有 reborn-kube-relay。
	relayMissing bool
	// server 非空 = 用它作为平台访问地址（缺省是 https 地址）。
	server string
	relay  string

	nsCreated    bool
	pod          *corev1.Pod
	deleted      []string
	config       string
	impersonated bool
	stale        []corev1.Pod
}

func (f *shellFixture) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	const (
		nsPath  = "/api/v1/namespaces"
		podsURL = "/api/v1/namespaces/" + k8scontract.ShellNamespace + "/pods"
	)
	f.mu.Lock()
	if r.Header.Get("Impersonate-User") != "" {
		f.impersonated = true
	}
	f.mu.Unlock()
	switch {
	case r.Method == http.MethodGet && r.URL.Path == nsPath+"/"+k8scontract.ShellNamespace:
		f.mu.Lock()
		created := f.nsCreated
		f.mu.Unlock()
		if !created {
			clusterNotFound(w)
			return
		}
		_ = json.NewEncoder(w).Encode(corev1.Namespace{TypeMeta: metav1.TypeMeta{Kind: "Namespace", APIVersion: "v1"}, ObjectMeta: metav1.ObjectMeta{Name: k8scontract.ShellNamespace}})
	case r.Method == http.MethodPost && r.URL.Path == nsPath:
		f.mu.Lock()
		f.nsCreated = true
		f.mu.Unlock()
		_ = json.NewEncoder(w).Encode(corev1.Namespace{TypeMeta: metav1.TypeMeta{Kind: "Namespace", APIVersion: "v1"}, ObjectMeta: metav1.ObjectMeta{Name: k8scontract.ShellNamespace}})
	case r.Method == http.MethodGet && r.URL.Path == podsURL:
		f.mu.Lock()
		list := corev1.PodList{TypeMeta: metav1.TypeMeta{Kind: "PodList", APIVersion: "v1"}, Items: f.stale}
		f.mu.Unlock()
		_ = json.NewEncoder(w).Encode(list)
	case r.Method == http.MethodPost && r.URL.Path == podsURL:
		var in corev1.Pod
		if err := decodeClusterBody(r, &in); err != nil {
			http.Error(w, "bad pod", http.StatusBadRequest)
			return
		}
		in.TypeMeta = metav1.TypeMeta{Kind: "Pod", APIVersion: "v1"}
		f.mu.Lock()
		f.pod = &in
		f.mu.Unlock()
		_ = json.NewEncoder(w).Encode(in)
	case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, podsURL+"/"):
		f.mu.Lock()
		f.deleted = append(f.deleted, strings.TrimPrefix(r.URL.Path, podsURL+"/"))
		f.mu.Unlock()
		_, _ = io.WriteString(w, `{"kind":"Status","apiVersion":"v1","status":"Success"}`)
	case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/exec"):
		f.exec(w, r)
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, podsURL+"/"):
		f.mu.Lock()
		pod, waiting, hold := f.pod, f.waiting, f.hold
		f.mu.Unlock()
		if pod == nil || r.URL.Path != podsURL+"/"+pod.Name {
			clusterNotFound(w)
			return
		}
		out := pod.DeepCopy()
		out.Spec.NodeName = "node-1"
		st := corev1.ContainerStatus{Name: shellContainer}
		switch {
		case hold != nil:
			st.State.Waiting = &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}
		case waiting != "":
			st.State.Waiting = &corev1.ContainerStateWaiting{Reason: waiting, Message: "pull access denied"}
		default:
			out.Status.Phase = corev1.PodRunning
			st.State.Running = &corev1.ContainerStateRunning{}
		}
		out.Status.ContainerStatuses = []corev1.ContainerStatus{st}
		_ = json.NewEncoder(w).Encode(out)
	default:
		clusterNotFound(w)
	}
}

func (f *shellFixture) exec(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	cmd := strings.Join(q["command"], " ")
	c, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{execProtocol}})
	if err != nil {
		return
	}
	defer func() { _ = c.CloseNow() }()
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	success := append([]byte{chError}, `{"status":"Success"}`...)
	switch {
	case q.Get("tty") == "true":
		_ = c.Write(ctx, websocket.MessageBinary, append([]byte{chStdout}, "hello from the tool pod\r\n"...))
		_ = c.Write(ctx, websocket.MessageBinary, success)
	case q.Get("stdin") == "true": // 写 kubeconfig
		var got []byte
		for {
			_, data, err := c.Read(ctx)
			if err != nil {
				return
			}
			if len(data) >= 2 && data[0] == chClose && data[1] == chStdin {
				break
			}
			if len(data) > 0 && data[0] == chStdin {
				got = append(got, data[1:]...)
			}
		}
		f.mu.Lock()
		isRelay, missing := strings.Contains(cmd, "relay.json"), f.relayMissing
		if isRelay {
			f.relay = string(got)
		} else {
			f.config = string(got)
		}
		f.mu.Unlock()
		if isRelay && missing {
			_ = c.Write(ctx, websocket.MessageBinary, append([]byte{chStderr}, shellRelayMissing+"\n"...))
			_ = c.Write(ctx, websocket.MessageBinary, append([]byte{chError}, `{"status":"Failure","reason":"NonZeroExitCode","message":"command terminated with exit code 127"}`...))
			return
		}
		_ = c.Write(ctx, websocket.MessageBinary, success)
	case strings.Contains(cmd, "kubectl version"):
		f.mu.Lock()
		fail := f.probeFail
		f.mu.Unlock()
		if fail == "" {
			_ = c.Write(ctx, websocket.MessageBinary, success)
			return
		}
		_ = c.Write(ctx, websocket.MessageBinary, append([]byte{chStderr}, fail...))
		_ = c.Write(ctx, websocket.MessageBinary, append([]byte{chError}, `{"status":"Failure","reason":"NonZeroExitCode","message":"command terminated with exit code 1"}`...))
	default:
		_ = c.Write(ctx, websocket.MessageBinary, success)
	}
}

func (f *shellFixture) state() (pod *corev1.Pod, deleted []string, config string, impersonated bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pod, append([]string(nil), f.deleted...), f.config, f.impersonated
}

const shellTestToken = "018f3e1a-0000-7000-8000-00000000aaaa.c2VjcmV0LXNlY3JldC1zZWNyZXQtc2VjcmV0"

func openTestShell(t *testing.T, f *shellFixture) (biz.ShellConn, biz.Identity) {
	t.Helper()
	u := fakeClusterUser(t, f)
	server := "https://ops.example.com/api/v1/k8s/proxy/c1"
	if f.server != "" {
		server = f.server
	}
	conn, err := u.c.m.Open(context.Background(), &biz.Cluster{ID: "fake"}, u.id, k8scontract.ExecParams{
		Kind: k8scontract.ExecKindCluster,
		Shell: &k8scontract.ClusterShell{
			Image: "registry.local/ops/k8s-shell:v1", PullSecret: "regcred", Server: server,
			TokenID: "018f3e1a-0000-7000-8000-00000000aaaa", Token: shellTestToken, ClusterName: "fake",
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return conn, u.id
}

type syncBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// 完整的一次会话：建命名空间与工具容器组 → 写入 kubeconfig → 探测 → 终端 → 删除。全程是平台身份；
// 容器组不带任何集群凭据、满足 restricted 档；令牌只出现在写进容器的 kubeconfig 里。
func TestClusterShellLifecycle(t *testing.T) {
	t.Parallel()
	f := &shellFixture{stale: []corev1.Pod{{
		ObjectMeta: metav1.ObjectMeta{Name: "reborn-shell-old", Namespace: k8scontract.ShellNamespace},
		Status:     corev1.PodStatus{Phase: corev1.PodSucceeded},
	}}}
	conn, _ := openTestShell(t, f)
	ns, name, container := conn.(biz.ShellTarget).Target()
	if ns != k8scontract.ShellNamespace || !strings.HasPrefix(name, "reborn-shell-") || container != shellContainer {
		t.Fatalf("unexpected target %s/%s/%s", ns, name, container)
	}
	var out syncBuffer
	var phases []string
	stdinR, stdinW := io.Pipe()
	defer func() { _ = stdinW.Close() }()
	err := conn.Run(context.Background(), biz.ShellIO{
		Stdin: stdinR, Stdout: &out, Resize: make(chan k8scontract.ExecResize),
		Progress: func(p string) { phases = append(phases, p) },
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !strings.Contains(out.String(), "hello from the tool pod") {
		t.Fatalf("terminal output not relayed: %q", out.String())
	}
	if strings.Contains(out.String(), shellTestToken) {
		t.Fatal("the session token leaked into the terminal output")
	}
	if got := strings.Join(phases, ","); got != "creating,connecting" {
		t.Fatalf("unexpected progress phases: %s", got)
	}
	pod, deleted, config, impersonated := f.state()
	if impersonated {
		t.Fatal("the tool pod must be managed with the platform identity, not the user's")
	}
	if pod == nil || pod.Name != name {
		t.Fatalf("tool pod was not created: %+v", pod)
	}
	spec := pod.Spec
	c := spec.Containers[0]
	switch {
	case spec.AutomountServiceAccountToken == nil || *spec.AutomountServiceAccountToken:
		t.Fatal("the tool pod must not mount a service account token")
	case spec.HostNetwork || spec.HostPID || spec.RestartPolicy != corev1.RestartPolicyNever || spec.ActiveDeadlineSeconds == nil:
		t.Fatalf("unsafe pod spec: %+v", spec)
	case spec.SecurityContext == nil || spec.SecurityContext.RunAsNonRoot == nil || !*spec.SecurityContext.RunAsNonRoot:
		t.Fatal("the tool pod must run as non-root")
	case c.SecurityContext == nil || !*c.SecurityContext.ReadOnlyRootFilesystem || *c.SecurityContext.AllowPrivilegeEscalation ||
		len(c.SecurityContext.Capabilities.Drop) != 1 || c.SecurityContext.Capabilities.Drop[0] != "ALL":
		t.Fatalf("container security context is too permissive: %+v", c.SecurityContext)
	case c.Image != "registry.local/ops/k8s-shell:v1" || len(spec.ImagePullSecrets) != 1 || spec.ImagePullSecrets[0].Name != "regcred":
		t.Fatalf("image settings not applied: %s %v", c.Image, spec.ImagePullSecrets)
	case pod.Labels[k8scontract.ManagedByLabel] != k8scontract.ManagedByValue || pod.Labels[k8scontract.ShellComponentLabel] != k8scontract.ShellComponentValue:
		t.Fatalf("tool pod is not labelled: %v", pod.Labels)
	}
	for _, e := range c.Env {
		if strings.Contains(e.Value, shellTestToken) {
			t.Fatal("the session token must not be placed in the pod spec")
		}
	}
	if !strings.Contains(config, shellTestToken) || !strings.Contains(config, "https://ops.example.com/api/v1/k8s/proxy/c1") {
		t.Fatalf("kubeconfig not written as expected: %q", config)
	}
	if len(deleted) != 2 || deleted[0] != "reborn-shell-old" || deleted[1] != name {
		t.Fatalf("want the stale pod swept and the session pod removed, got %v", deleted)
	}
}

// 起不来的两种常见原因各自给出对应的错误码，并且都把容器组删掉；错误文本里不带令牌。
func TestClusterShellStartFailures(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		f      *shellFixture
		reason string
		hint   string
	}{
		{"image", &shellFixture{waiting: "ImagePullBackOff"}, k8scontract.ReasonShellImage, "registry.local/ops/k8s-shell:v1"},
		{"relay", &shellFixture{server: "http://ops.internal:8010/api/v1/k8s/proxy/c1", relayMissing: true}, k8scontract.ReasonShellStart, "reborn-kube-relay"},
		{"probe", &shellFixture{probeFail: "Unable to connect to the server: dial tcp: i/o timeout; token " + shellTestToken}, k8scontract.ReasonShellUnreachable, "https://ops.example.com"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			conn, _ := openTestShell(t, tc.f)
			stdinR, stdinW := io.Pipe()
			defer func() { _ = stdinW.Close() }()
			err := conn.Run(context.Background(), biz.ShellIO{Stdin: stdinR, Stdout: io.Discard, Resize: make(chan k8scontract.ExecResize)})
			var be *biz.Error
			if !errors.As(err, &be) || be.Reason != tc.reason || !strings.Contains(be.Message, tc.hint) {
				t.Fatalf("want %s mentioning %q, got %v", tc.reason, tc.hint, err)
			}
			if strings.Contains(be.Message, shellTestToken) {
				t.Fatalf("the session token leaked into the error: %s", be.Message)
			}
			pod, deleted, _, _ := tc.f.state()
			if pod == nil || len(deleted) != 1 || deleted[0] != pod.Name {
				t.Fatalf("the tool pod must be removed after a failed start: %v", deleted)
			}
		})
	}
}

// 启动途中会话被取消（用户关掉终端）：立即返回并删除容器组；被拒绝的会话（上下文一开始就已取消）什么都不创建。
func TestClusterShellCancel(t *testing.T) {
	t.Parallel()
	f := &shellFixture{hold: make(chan struct{})}
	conn, _ := openTestShell(t, f)
	ctx, cancel := context.WithCancel(context.Background())
	stdinR, stdinW := io.Pipe()
	defer func() { _ = stdinW.Close() }()
	done := make(chan error, 1)
	go func() {
		done <- conn.Run(ctx, biz.ShellIO{Stdin: stdinR, Stdout: io.Discard, Resize: make(chan k8scontract.ExecResize), Progress: func(p string) {
			if p == k8scontract.ShellPhasePulling {
				cancel()
			}
		}})
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("want the cancellation itself, got %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after the session was cancelled")
	}
	if pod, deleted, _, _ := f.state(); pod == nil || len(deleted) != 1 || deleted[0] != pod.Name {
		t.Fatalf("the tool pod must be removed when the session is cancelled: %v", deleted)
	}

	f2 := &shellFixture{}
	conn2, _ := openTestShell(t, f2)
	dead, kill := context.WithCancel(context.Background())
	kill()
	pr, pw := io.Pipe()
	_ = pw.Close()
	if err := conn2.Run(dead, biz.ShellIO{Stdin: pr, Stdout: io.Discard}); !errors.Is(err, context.Canceled) {
		t.Fatalf("a discarded connection must return at once: %v", err)
	}
	if pod, deleted, _, _ := f2.state(); pod != nil || len(deleted) != 0 {
		t.Fatal("a discarded connection must not touch the cluster")
	}
}

// 平台访问地址是明文 HTTP：kubectl 不会在 HTTP 上带凭据，所以令牌只交给容器里的本地转发，kubeconfig 指向
// 转发的回环地址、不带令牌。
func TestClusterShellRelay(t *testing.T) {
	t.Parallel()
	f := &shellFixture{server: "http://ops.internal:8010/api/v1/k8s/proxy/c1"}
	conn, _ := openTestShell(t, f)
	stdinR, stdinW := io.Pipe()
	defer func() { _ = stdinW.Close() }()
	if err := conn.Run(context.Background(), biz.ShellIO{Stdin: stdinR, Stdout: io.Discard, Resize: make(chan k8scontract.ExecResize)}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	f.mu.Lock()
	config, relay := f.config, f.relay
	f.mu.Unlock()
	if strings.Contains(config, shellTestToken) || !strings.Contains(config, "http://"+shellRelayAddr) || strings.Contains(config, "ops.internal") {
		t.Fatalf("kubeconfig must point at the local relay and carry no token: %q", config)
	}
	var got map[string]string
	if err := json.Unmarshal([]byte(relay), &got); err != nil || got["token"] != shellTestToken || got["server"] != f.server {
		t.Fatalf("relay config not written as expected: %v %q", err, relay)
	}
}
