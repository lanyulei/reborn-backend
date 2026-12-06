package runner

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"

	corev1 "k8s.io/api/core/v1"
)

func kubeTestTask() *cc.Task {
	return &cc.Task{
		JobID: "01a2490d-31cf-7c06-b524-f9bf52165ffb", RunID: "01a2490d-31e4-722e-befb-52a27b641560", LeaseToken: "lease",
		Job: cc.JobSpec{
			Name: "build", Image: "golang:1.26", Resources: cc.Resources{CPUMillis: 500, MemoryMiB: 256},
			Services: []cc.ServiceSpec{{Name: "db", Image: "postgres:16", Env: map[string]string{"POSTGRES_PASSWORD": "pw"}}, {Name: "my_cache", Image: "redis:7"}},
			Steps: []cc.StepSpec{
				{Uses: "builtin/checkout@1"},
				{Name: "test", Run: "go test ./...", Env: map[string]string{"GOFLAGS": "-mod=mod"}},
				{Name: "pack", Run: "tar czf out.tgz .", Shell: "bash", Image: "alpine:3.20", WorkingDir: "cmd"},
			},
		},
		Env:     map[string]string{"CI": "true", "GOFLAGS": "-mod=vendor"},
		Secrets: map[string]string{"NPM_TOKEN": "s3cr3t-npm"},
		Checkout: &cc.Checkout{
			URL: "https://git.example.com/group/app.git", Ref: "main", SHA: "0123456789abcdef", Depth: 20, Subdir: "svc",
			Auth: cc.GitAuth{Username: "oauth2", Password: "glpat-very-secret"},
		},
		Registries: []cc.RegistryAuth{{Server: "registry.example.com", Username: "bot", Password: "reg-secret"}},
	}
}

func kubeTestConfig() *Config {
	return &Config{
		RunnerID: "01a2490d-3291-78fc-9c4d-36f5a2aa7ba6", DefaultImage: "alpine:3.20", PullPolicy: "always", CancelGrace: 30 * time.Second,
		Kube: &KubeConfig{GitImage: "alpine/git:2.47.2", HelperImage: "busybox:1.37", ServiceAccount: "cicd-jobs", ImagePullSecrets: []string{"shared-pull"}, NodeSelector: map[string]string{"pool": "ci"}},
	}
}

func containerByName(t *testing.T, pod *corev1.Pod, name string) *corev1.Container {
	t.Helper()
	for i := range pod.Spec.Containers {
		if pod.Spec.Containers[i].Name == name {
			return &pod.Spec.Containers[i]
		}
	}
	t.Fatalf("container %s not found; have %v", name, containerNames(pod))
	return nil
}

func containerNames(pod *corev1.Pod) []string {
	var out []string
	for _, c := range pod.Spec.Containers {
		out = append(out, c.Name)
	}
	return out
}

func envValue(env []corev1.EnvVar, name string) (string, bool) {
	for _, e := range env {
		if e.Name == name {
			return e.Value, true
		}
	}
	return "", false
}

// envSecretRef 某个环境变量引用的 Secret 名与键（不是 SecretKeyRef 时为空）。
func envSecretRef(env []corev1.EnvVar, name string) (secret, key string) {
	for _, e := range env {
		if e.Name == name && e.ValueFrom != nil && e.ValueFrom.SecretKeyRef != nil {
			return e.ValueFrom.SecretKeyRef.Name, e.ValueFrom.SecretKeyRef.Key
		}
	}
	return "", ""
}

// kubeTestSecrets 测试任务里全部不得出现在 Pod 规格中的密文。
func kubeTestSecrets() []string {
	return []string{"glpat-very-secret", "s3cr3t-npm", "reg-secret", basicAuth("oauth2", "glpat-very-secret"), basicAuth("bot", "reg-secret")}
}

func TestBuildPod(t *testing.T) {
	cfg, task := kubeTestConfig(), kubeTestTask()
	envSecret := kubeEnvSecretName(task.JobID)
	pod, unaliased, err := buildPod(cfg, task, "ci", kubeSecretName(task.JobID), envSecret)
	if err != nil {
		t.Fatal(err)
	}
	// 整个 Pod 规格（含所有容器的命令行 / 环境变量）里不得出现任何密文明文。
	raw, err := json.Marshal(pod)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range kubeTestSecrets() {
		if strings.Contains(string(raw), secret) {
			t.Fatalf("pod spec leaks secret %q", secret)
		}
	}
	if pod.Name != "reborn-"+task.JobID || pod.Namespace != "ci" {
		t.Fatalf("pod name/namespace: %s/%s", pod.Namespace, pod.Name)
	}
	if pod.Labels[labelJob] != task.JobID || pod.Labels[labelRunner] != cfg.RunnerID {
		t.Fatalf("labels: %v", pod.Labels)
	}
	if pod.Spec.RestartPolicy != corev1.RestartPolicyNever || pod.Spec.AutomountServiceAccountToken == nil || *pod.Spec.AutomountServiceAccountToken {
		t.Fatal("pod must never restart and must not mount the service account token")
	}
	if pod.Spec.ServiceAccountName != "cicd-jobs" || pod.Spec.NodeSelector["pool"] != "ci" {
		t.Fatalf("service account / node selector: %s %v", pod.Spec.ServiceAccountName, pod.Spec.NodeSelector)
	}
	if got := len(pod.Spec.ImagePullSecrets); got != 2 || pod.Spec.ImagePullSecrets[1].Name != kubeSecretName(task.JobID) {
		t.Fatalf("image pull secrets: %v", pod.Spec.ImagePullSecrets)
	}
	if ts := pod.Spec.TerminationGracePeriodSeconds; ts == nil || *ts != 30 {
		t.Fatalf("termination grace: %v", ts)
	}
	// 作业未声明超时 → DefaultJobTimeoutS + cancel_grace + 余量；节点死掉后孤儿 Pod 由 kubelet 到期结束。
	if d := pod.Spec.ActiveDeadlineSeconds; d == nil || *d != int64(cc.DefaultJobTimeoutS)+30+300 {
		t.Fatalf("active deadline: %v", d)
	}
	if len(pod.Spec.Volumes) != 1 || pod.Spec.Volumes[0].EmptyDir == nil {
		t.Fatalf("workspace must be a single emptyDir: %v", pod.Spec.Volumes)
	}
	// 容器集合：helper、两个服务、两个脚本步骤（checkout 内置步骤不占容器）。
	want := []string{"helper", "svc-0-db", "svc-1-my-cache", "step-2", "step-3"}
	if got := containerNames(pod); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("containers: got %v want %v", got, want)
	}
	// init 容器：令牌只经 GIT_CONFIG_VALUE_0 引用 env Secret（值不内联、不在命令行）；检出参数经环境变量。
	if len(pod.Spec.InitContainers) != 1 || pod.Spec.InitContainers[0].Image != "alpine/git:2.47.2" {
		t.Fatalf("init containers: %+v", pod.Spec.InitContainers)
	}
	init := pod.Spec.InitContainers[0]
	if v, _ := envValue(init.Env, "GIT_CONFIG_VALUE_0"); v != "" {
		t.Fatalf("GIT_CONFIG_VALUE_0 must not be inlined: %q", v)
	}
	if sec, key := envSecretRef(init.Env, "GIT_CONFIG_VALUE_0"); sec != envSecret || key != kubeGitAuthKey {
		t.Fatalf("GIT_CONFIG_VALUE_0 ref: %s/%s", sec, key)
	}
	if key, _ := envValue(init.Env, "GIT_CONFIG_KEY_0"); key != "http.https://git.example.com/.extraHeader" {
		t.Fatalf("GIT_CONFIG_KEY_0: %q", key)
	}
	if v, _ := envValue(init.Env, "REBORN_GIT_TARGET"); v != task.Checkout.SHA {
		t.Fatalf("REBORN_GIT_TARGET: %q", v)
	}
	if v, _ := envValue(init.Env, "REBORN_GIT_DEPTH"); v != "20" {
		t.Fatalf("REBORN_GIT_DEPTH: %q", v)
	}
	for _, c := range append(pod.Spec.InitContainers, pod.Spec.Containers...) {
		sc := c.SecurityContext
		if sc == nil || sc.AllowPrivilegeEscalation == nil || *sc.AllowPrivilegeEscalation || sc.Capabilities == nil || len(sc.Capabilities.Drop) != 1 || sc.Capabilities.Drop[0] != "ALL" {
			t.Fatalf("container %s is not hardened: %+v", c.Name, sc)
		}
		if len(c.VolumeMounts) != 1 || c.VolumeMounts[0].MountPath != workspaceMount {
			t.Fatalf("container %s must mount only the workspace: %+v", c.Name, c.VolumeMounts)
		}
	}
	// 服务：补回降权能力、hostAliases 只收合法主机名。
	db := containerByName(t, pod, "svc-0-db")
	if len(db.SecurityContext.Capabilities.Add) != len(kubeServiceCaps) {
		t.Fatalf("service caps: %v", db.SecurityContext.Capabilities.Add)
	}
	if db.Resources.Limits.Cpu().MilliValue() != 500 || db.Resources.Limits.Memory().Value() != 256<<20 || db.Resources.Requests.Cpu().MilliValue() != kubeSmallCPUMillis {
		t.Fatalf("service resources must follow the job limits: %+v", db.Resources)
	}
	if len(pod.Spec.HostAliases) != 1 || strings.Join(pod.Spec.HostAliases[0].Hostnames, ",") != "db" || pod.Spec.HostAliases[0].IP != "127.0.0.1" {
		t.Fatalf("host aliases: %+v", pod.Spec.HostAliases)
	}
	if strings.Join(unaliased, ",") != "my_cache" {
		t.Fatalf("unaliased: %v", unaliased)
	}
	// 步骤：放行循环、工作目录、环境变量优先级（步骤 env 覆盖作业 env）、密文注入、资源。
	s2 := containerByName(t, pod, "step-2")
	gate := s2.Command[2]
	for _, frag := range []string{"while [ ! -f /workspace/.reborn/start-2 ]", "sh -e /workspace/.reborn/step-2.sh", "echo $? > /workspace/.reborn/exit-2"} {
		if !strings.Contains(gate, frag) {
			t.Fatalf("gating command %q lacks %q", gate, frag)
		}
	}
	if s2.Image != "golang:1.26" || s2.WorkingDir != "/workspace/svc" {
		t.Fatalf("step-2 image/workdir: %s %s", s2.Image, s2.WorkingDir)
	}
	if v, _ := envValue(s2.Env, "GOFLAGS"); v != "-mod=mod" {
		t.Fatalf("step env must override job env: %q", v)
	}
	if v, _ := envValue(s2.Env, "NPM_TOKEN"); v != "" {
		t.Fatalf("secret value must not be inlined: %q", v)
	}
	if sec, key := envSecretRef(s2.Env, "NPM_TOKEN"); sec != envSecret || key != "NPM_TOKEN" {
		t.Fatalf("NPM_TOKEN ref: %s/%s", sec, key)
	}
	if v, _ := envValue(s2.Env, "REBORN_OUTPUT"); v != "/workspace/.reborn/output-2" {
		t.Fatalf("REBORN_OUTPUT: %q", v)
	}
	if s2.Resources.Requests.Cpu().MilliValue() != 500 || s2.Resources.Limits.Memory().Value() != 256<<20 {
		t.Fatalf("first step resources: %+v", s2.Resources)
	}
	s3 := containerByName(t, pod, "step-3")
	if !strings.Contains(s3.Command[2], "bash -e /workspace/.reborn/step-3.sh") || s3.Image != "alpine:3.20" || s3.WorkingDir != "/workspace/svc/cmd" {
		t.Fatalf("step-3: %+v", s3)
	}
	if s3.Resources.Requests.Cpu().MilliValue() != kubeSmallCPUMillis || s3.Resources.Limits.Cpu().MilliValue() != 500 {
		t.Fatalf("later step resources: %+v", s3.Resources)
	}
	for _, v := range pod.Spec.Volumes {
		if v.HostPath != nil {
			t.Fatal("hostPath volumes are not allowed")
		}
	}
}

func TestKubeRegistrySecret(t *testing.T) {
	task := kubeTestTask()
	sec, err := kubeRegistrySecret(task, "ci", "runner")
	if err != nil || sec == nil {
		t.Fatalf("secret: %v %v", sec, err)
	}
	if sec.Type != corev1.SecretTypeDockerConfigJson || !strings.Contains(string(sec.Data[corev1.DockerConfigJsonKey]), `"registry.example.com"`) {
		t.Fatalf("secret payload: %s", sec.Data[corev1.DockerConfigJsonKey])
	}
	task.Registries = nil
	if sec, err := kubeRegistrySecret(task, "ci", "runner"); err != nil || sec != nil {
		t.Fatalf("no registries → no secret: %v %v", sec, err)
	}
}

func TestKubeEnvSecret(t *testing.T) {
	task := kubeTestTask()
	sec, err := kubeEnvSecret(task, "ci", "runner")
	if err != nil || sec == nil {
		t.Fatalf("secret: %v %v", sec, err)
	}
	if sec.Name != kubeEnvSecretName(task.JobID) || sec.Type != corev1.SecretTypeOpaque || sec.Labels[labelJob] != task.JobID || sec.Labels[labelRunner] != "runner" {
		t.Fatalf("secret meta: %+v", sec.ObjectMeta)
	}
	if string(sec.Data["NPM_TOKEN"]) != "s3cr3t-npm" {
		t.Fatalf("NPM_TOKEN: %q", sec.Data["NPM_TOKEN"])
	}
	if string(sec.Data[kubeGitAuthKey]) != "Authorization: Basic "+basicAuth("oauth2", "glpat-very-secret") {
		t.Fatalf("git auth: %q", sec.Data[kubeGitAuthKey])
	}
	if len(sec.Data) != 2 {
		t.Fatalf("unexpected keys: %v", sec.Data)
	}
	// 既无密文变量也无检出令牌 → 不建 Secret。
	task.Secrets = nil
	task.Checkout.Auth = cc.GitAuth{}
	if sec, err := kubeEnvSecret(task, "ci", "runner"); err != nil || sec != nil {
		t.Fatalf("no secrets → no secret: %v %v", sec, err)
	}
	// 密文为空但 Pod 仍可构造：全部变量内联。
	pod, _, err := buildPod(kubeTestConfig(), task, "ci", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if v, _ := envValue(pod.Spec.InitContainers[0].Env, "GIT_CONFIG_COUNT"); v != "" {
		t.Fatalf("no auth → no GIT_CONFIG_*: %q", v)
	}
}
