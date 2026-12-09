package runner

import (
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// kubernetes 执行器的 Pod 规格（纯函数，便于测试）。一个作业一个 Pod：
//   - emptyDir 工作区挂在每个容器的 /workspace；元数据目录 /workspace/.reborn 放步骤脚本、放行标记、退出码与输出文件；
//   - init 容器 checkout 用 git 镜像检出（与 docker 执行器同一份 checkoutEnv；令牌只经本作业的 env Secret 以 SecretKeyRef
//     注入 GIT_CONFIG_VALUE_0，Pod 规格里没有明文）；
//   - 密文变量同样只以 SecretKeyRef 引用 env Secret，非密文变量内联；两个 Secret（镜像仓库凭据、env）都带作业 / 节点标签，
//     作业结束与节点启动时一并删除；
//   - 服务容器为 sidecar，步骤脚本经 Pod 的 hostAliases 以服务名访问 127.0.0.1；
//   - 全部步骤容器一开始就在 Pod 里，各自以 shell 循环等待 /workspace/.reborn/start-N 出现后执行 step-N.sh，
//     退出码写到 exit-N；节点经 exec 进 helper 容器写脚本、放行、读结果；
//   - 安全：allowPrivilegeEscalation=false、丢弃全部能力（服务容器补回降权所需的几项，与 docker 一致）、不挂载
//     ServiceAccount 令牌、不挂 hostPath；runAsNonRoot 不强制（镜像各异）。

const (
	kubeContainerHelper   = "helper"
	kubeContainerCheckout = "checkout"
	kubeWorkspaceVolume   = "workspace"
	// kubeMetaDir 元数据目录在容器里的路径。
	kubeMetaDir = workspaceMount + "/" + metaDir
	// kubeSmallCPUMillis / kubeSmallMemoryMiB 非首个步骤容器的 requests：步骤顺序执行，同一时刻只有一个在干活，
	// 其余容器只是在 sleep 循环里等待，按规格全额申请会让 Pod 的 requests 变成 N 倍而调度不上。
	kubeSmallCPUMillis  = 10
	kubeSmallMemoryMiB  = 32
	kubeStartMarker     = "start-"
	kubeExitMarker      = "exit-"
	kubeCheckoutCAFile  = "scm-ca.pem"
	kubeLabelValueLimit = 63
	// kubeGitAuthKey env Secret 里存放检出令牌（GIT_CONFIG_VALUE_0 的值）的键；带前缀以免与用户密文变量同名。
	kubeGitAuthKey = "checkout.GIT_CONFIG_VALUE_0"
	// kubeGitAuthEnv checkoutEnv 里携带令牌的那个变量。
	kubeGitAuthEnv = "GIT_CONFIG_VALUE_0"
	// kubePodDeadlineSlack Pod activeDeadlineSeconds 在作业超时 + 取消宽限期之上的余量：节点进程死掉或换了 ID 后
	// （启动清理只认本节点标签），孤儿 Pod 由 kubelet 到期杀掉，不会一直活着。
	kubePodDeadlineSlack = 300 * time.Second
)

// kubeHostnamePattern hostAliases 里允许的服务名（DNS 标签）。
var kubeHostnamePattern = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)

// kubeCheckoutScript init 容器的检出脚本：与 docker 执行器的 checkout 同一套 git 命令序列；仓库地址、引用、提交号等全部
// 经环境变量引用（已按 ValidRef / ValidSHA 校验形状），脚本本身不含任何任务数据。
const kubeCheckoutScript = `set -e
mkdir -p "$REBORN_META" && chmod 777 "$REBORN_META"
cd /workspace
if [ -n "$REBORN_SCM_CA" ]; then
  printf '%s' "$REBORN_SCM_CA" > "$REBORN_META/` + kubeCheckoutCAFile + `"
  export GIT_SSL_CAINFO="$REBORN_META/` + kubeCheckoutCAFile + `"
fi
git init --quiet .
git remote add origin "$REBORN_GIT_URL"
fetch() { git fetch --quiet --no-tags --depth "$REBORN_GIT_DEPTH" origin --end-of-options "$1"; }
if ! fetch "$REBORN_GIT_TARGET"; then
  if [ -z "$REBORN_GIT_SHA" ]; then exit 1; fi
  fetch "$REBORN_GIT_REF"
fi
git -c advice.detachedHead=false checkout --quiet --force --end-of-options "$REBORN_GIT_CHECKOUT"
if [ -n "$REBORN_GIT_MERGE" ]; then
  fetch "$REBORN_GIT_MERGE"
  git -c user.name=reborn -c user.email=ci@reborn.local merge --quiet --no-edit --no-ff FETCH_HEAD
fi
if [ "$REBORN_GIT_SUBMODULES" = 1 ]; then git submodule update --init --recursive --depth 1; fi
find /workspace -type d -not -path "$REBORN_META" -not -path "$REBORN_META/*" -exec chmod 777 {} +
`

// kubeHelperScript helper 容器：建好元数据目录后一直睡着，收到 TERM 立刻退出（Pod 删除不必等满宽限期）。
const kubeHelperScript = `mkdir -p "$REBORN_META" && chmod 777 "$REBORN_META"; trap "exit 0" TERM INT; while :; do sleep 1; done`

// kubePodName 作业 Pod 名。
func kubePodName(jobID string) string { return "reborn-" + jobID }

// kubeSecretName 本作业的镜像仓库凭据 Secret 名。
func kubeSecretName(jobID string) string { return "reborn-" + jobID + "-registry" }

// kubeEnvSecretName 本作业的 env Secret 名（密文变量 + 检出令牌）。
func kubeEnvSecretName(jobID string) string { return "reborn-" + jobID + "-env" }

// kubeStepContainer 第 stepNo 步的容器名。
func kubeStepContainer(stepNo int32) string { return fmt.Sprintf("step-%d", stepNo) }

// kubeServiceContainer 第 i 个服务的容器名（服务名里的下划线换成连字符；容器名须是 DNS 标签）。
func kubeServiceContainer(i int, name string) string {
	n := fmt.Sprintf("svc-%d-%s", i, strings.ReplaceAll(strings.ToLower(name), "_", "-"))
	if len(n) > kubeLabelValueLimit {
		n = strings.TrimRight(n[:kubeLabelValueLimit], "-")
	}
	return n
}

// kubeMetaFile 元数据目录下的文件路径。
func kubeMetaFile(name string) string { return kubeMetaDir + "/" + name }

// kubeGating 第 stepNo 步容器的入口：等放行标记 → 执行脚本 → 写退出码。
func kubeGating(stepNo int32, st *cc.StepSpec) string {
	script, _ := metaFileNames(stepNo)
	return fmt.Sprintf("while [ ! -f %s ]; do sleep 1; done; %s %s; echo $? > %s",
		kubeMetaFile(kubeStartMarker+strconv.Itoa(int(stepNo))), strings.Join(shellCommand(st), " "), kubeMetaFile(script), kubeMetaFile(kubeExitMarker+strconv.Itoa(int(stepNo))))
}

// kubeSecretRef 引用 env Secret 某个键的环境变量来源。
func kubeSecretRef(secretName, key string) *corev1.EnvVarSource {
	return &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: secretName}, Key: key}}
}

// kubeEnv 把 K=V 列表转成容器环境变量；名字在 secretKeys 里的不内联值，改为引用 env Secret 的对应键。
func kubeEnv(pairs []string, envSecret string, secretKeys map[string]string) []corev1.EnvVar {
	out := make([]corev1.EnvVar, 0, len(pairs))
	for _, kv := range pairs {
		k, v, _ := strings.Cut(kv, "=")
		if key, ok := secretKeys[k]; ok {
			out = append(out, corev1.EnvVar{Name: k, ValueFrom: kubeSecretRef(envSecret, key)})
			continue
		}
		out = append(out, corev1.EnvVar{Name: k, Value: v})
	}
	return out
}

// kubeMapEnv 把多层变量按「后者覆盖前者」合并成有序的环境变量（docker 执行器里同名 --env 取最后一个，口径一致）。
func kubeMapEnv(layers ...map[string]string) []corev1.EnvVar {
	merged := map[string]string{}
	for _, m := range layers {
		for k, v := range m {
			merged[k] = v
		}
	}
	keys := sortedStringKeys(merged)
	out := make([]corev1.EnvVar, 0, len(keys))
	for _, k := range keys {
		out = append(out, corev1.EnvVar{Name: k, Value: merged[k]})
	}
	return out
}

// kubeStepEnv 步骤容器的环境变量，层次与 docker 执行器一致：task.Env → job.Env → 密文 → REBORN_* → 步骤 env，后者覆盖前者。
// 最终取值来自密文层的变量不内联，以 SecretKeyRef 引用 env Secret 的同名键，Pod 规格里不出现密文明文。
func kubeStepEnv(envSecret string, task *cc.Task, st *cc.StepSpec, stepNo int32, outFile string) []corev1.EnvVar {
	merged := map[string]string{}
	fromSecret := map[string]bool{}
	apply := func(m map[string]string, secret bool) {
		for k, v := range m {
			merged[k] = v
			fromSecret[k] = secret
		}
	}
	apply(task.Env, false)
	apply(task.Job.Env, false)
	apply(task.Secrets, true)
	apply(map[string]string{"REBORN_OUTPUT": kubeMetaFile(outFile), "REBORN_STEP": strconv.Itoa(int(stepNo))}, false)
	apply(st.Env, false)
	keys := sortedStringKeys(merged)
	out := make([]corev1.EnvVar, 0, len(keys))
	for _, k := range keys {
		if fromSecret[k] {
			out = append(out, corev1.EnvVar{Name: k, ValueFrom: kubeSecretRef(envSecret, k)})
			continue
		}
		out = append(out, corev1.EnvVar{Name: k, Value: merged[k]})
	}
	return out
}

// kubeContainer 容器的公共部分：工作区挂载、拉取策略、加固（丢弃全部能力，caps 为要补回的）。
func kubeContainer(name, image string, pull corev1.PullPolicy, caps []corev1.Capability) corev1.Container {
	f := false
	return corev1.Container{
		Name: name, Image: image, ImagePullPolicy: pull,
		VolumeMounts: []corev1.VolumeMount{{Name: kubeWorkspaceVolume, MountPath: workspaceMount}},
		SecurityContext: &corev1.SecurityContext{
			AllowPrivilegeEscalation: &f,
			Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}, Add: caps},
		},
	}
}

// kubeResources 步骤容器的资源：limits 按作业规格；requests 首个步骤容器按规格，其余取很小的值（见 kubeSmall*）。
// 规格为 0 的维度不设（节点缺省）。
func kubeResources(r cc.Resources, first bool) corev1.ResourceRequirements {
	out := corev1.ResourceRequirements{Limits: corev1.ResourceList{}, Requests: corev1.ResourceList{}}
	if r.CPUMillis > 0 {
		out.Limits[corev1.ResourceCPU] = *resource.NewMilliQuantity(int64(r.CPUMillis), resource.DecimalSI)
		req := int64(r.CPUMillis)
		if !first {
			req = min(req, kubeSmallCPUMillis)
		}
		out.Requests[corev1.ResourceCPU] = *resource.NewMilliQuantity(req, resource.DecimalSI)
	}
	if r.MemoryMiB > 0 {
		out.Limits[corev1.ResourceMemory] = *resource.NewQuantity(int64(r.MemoryMiB)<<20, resource.BinarySI)
		req := int64(r.MemoryMiB)
		if !first {
			req = min(req, kubeSmallMemoryMiB)
		}
		out.Requests[corev1.ResourceMemory] = *resource.NewQuantity(req<<20, resource.BinarySI)
	}
	return out
}

// kubePullPolicy 配置的拉取策略 → Pod 的。
func kubePullPolicy(cfg *Config) corev1.PullPolicy {
	if cfg.PullPolicy == "if-not-present" {
		return corev1.PullIfNotPresent
	}
	return corev1.PullAlways
}

// kubeCheckoutContainer init 容器：git 镜像 + 密闭的 git 环境（令牌只在 GIT_CONFIG_VALUE_0，且只以 SecretKeyRef 引用
// env Secret 的 kubeGitAuthKey）+ 检出参数。
func kubeCheckoutContainer(cfg *Config, co *cc.Checkout, pull corev1.PullPolicy, envSecret string) (corev1.Container, error) {
	gitEnv, err := checkoutEnv(co)
	if err != nil {
		return corev1.Container{}, err
	}
	depth := co.Depth
	if depth <= 0 {
		depth = 50
	}
	target, checkout := co.Ref, "FETCH_HEAD"
	if co.SHA != "" {
		target, checkout = co.SHA, co.SHA
	}
	submodules := "0"
	if co.Submodules {
		submodules = "1"
	}
	c := kubeContainer(kubeContainerCheckout, cfg.Kube.GitImage, pull, nil)
	c.Command = []string{"sh", "-c", kubeCheckoutScript}
	c.Env = append(kubeEnv(gitEnv, envSecret, map[string]string{kubeGitAuthEnv: kubeGitAuthKey}),
		corev1.EnvVar{Name: "REBORN_META", Value: kubeMetaDir},
		corev1.EnvVar{Name: "REBORN_GIT_URL", Value: co.URL},
		corev1.EnvVar{Name: "REBORN_GIT_REF", Value: co.Ref},
		corev1.EnvVar{Name: "REBORN_GIT_SHA", Value: co.SHA},
		corev1.EnvVar{Name: "REBORN_GIT_TARGET", Value: target},
		corev1.EnvVar{Name: "REBORN_GIT_CHECKOUT", Value: checkout},
		corev1.EnvVar{Name: "REBORN_GIT_MERGE", Value: co.MergeTarget},
		corev1.EnvVar{Name: "REBORN_GIT_DEPTH", Value: strconv.Itoa(int(depth))},
		corev1.EnvVar{Name: "REBORN_GIT_SUBMODULES", Value: submodules},
		corev1.EnvVar{Name: "REBORN_SCM_CA", Value: co.CACert},
	)
	return c, nil
}

// kubeServiceCaps 服务容器补回的能力（与 docker 执行器的 startServices 一致：官方数据库镜像以 root 起步再降权）。
var kubeServiceCaps = []corev1.Capability{"CHOWN", "SETUID", "SETGID", "DAC_OVERRIDE", "FOWNER", "FSETID", "KILL"}

// buildPod 构造作业 Pod。pullSecret 为按任务镜像仓库凭据生成的 Secret 名、envSecret 为密文变量 / 检出令牌的 Secret 名
// （都可为空 = 没有）；Pod 规格里只引用它们，不含任何密文明文。activeDeadlineSeconds = 作业超时 + 取消宽限期 + 余量，
// 节点死掉留下的孤儿 Pod 到期由 kubelet 结束。返回 Pod 与没能加进 hostAliases 的服务名（名字不是合法主机名）。
func buildPod(cfg *Config, task *cc.Task, namespace, pullSecret, envSecret string) (*corev1.Pod, []string, error) {
	pull := kubePullPolicy(cfg)
	f := false
	grace := int64(cfg.CancelGrace.Seconds())
	timeout := time.Duration(task.Job.TimeoutS) * time.Second
	if timeout <= 0 {
		timeout = time.Duration(cc.DefaultJobTimeoutS) * time.Second
	}
	deadline := int64((timeout + cfg.CancelGrace + kubePodDeadlineSlack).Seconds())
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: kubePodName(task.JobID), Namespace: namespace,
			Labels: map[string]string{labelJob: task.JobID, labelRunner: cfg.RunnerID, labelInstance: runnerInstance()},
		},
		Spec: corev1.PodSpec{
			RestartPolicy:                 corev1.RestartPolicyNever,
			AutomountServiceAccountToken:  &f,
			EnableServiceLinks:            &f,
			ServiceAccountName:            cfg.Kube.ServiceAccount,
			NodeSelector:                  cfg.Kube.NodeSelector,
			TerminationGracePeriodSeconds: &grace,
			ActiveDeadlineSeconds:         &deadline,
			Volumes:                       []corev1.Volume{{Name: kubeWorkspaceVolume, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}},
		},
	}
	if len(cfg.Kube.NodeSelector) == 0 {
		pod.Spec.NodeSelector = nil
	}
	for _, s := range cfg.Kube.ImagePullSecrets {
		pod.Spec.ImagePullSecrets = append(pod.Spec.ImagePullSecrets, corev1.LocalObjectReference{Name: s})
	}
	if pullSecret != "" {
		pod.Spec.ImagePullSecrets = append(pod.Spec.ImagePullSecrets, corev1.LocalObjectReference{Name: pullSecret})
	}
	if task.Checkout != nil {
		init, err := kubeCheckoutContainer(cfg, task.Checkout, pull, envSecret)
		if err != nil {
			return nil, nil, err
		}
		pod.Spec.InitContainers = []corev1.Container{init}
	}
	helper := kubeContainer(kubeContainerHelper, cfg.Kube.HelperImage, pull, nil)
	helper.Command = []string{"sh", "-c", kubeHelperScript}
	helper.Env = []corev1.EnvVar{{Name: "REBORN_META", Value: kubeMetaDir}}
	pod.Spec.Containers = append(pod.Spec.Containers, helper)
	var hostnames, unaliased []string
	for i, s := range task.Job.Services {
		c := kubeContainer(kubeServiceContainer(i, s.Name), s.Image, pull, kubeServiceCaps)
		c.Args = s.Command
		c.Env = kubeMapEnv(s.Env)
		// 服务容器与步骤共享作业的 limits（规格未声明的维度不设）；requests 取极小值，与非首个步骤容器同理。
		c.Resources = kubeResources(task.Job.Resources, false)
		pod.Spec.Containers = append(pod.Spec.Containers, c)
		if kubeHostnamePattern.MatchString(s.Name) {
			hostnames = append(hostnames, s.Name)
		} else {
			unaliased = append(unaliased, s.Name)
		}
	}
	if len(hostnames) > 0 {
		sort.Strings(hostnames)
		pod.Spec.HostAliases = []corev1.HostAlias{{IP: "127.0.0.1", Hostnames: hostnames}}
	}
	first := true
	for i := range task.Job.Steps {
		st := &task.Job.Steps[i]
		if st.Uses != "" {
			continue
		}
		stepNo := int32(i + 1) //nolint:gosec // ≤ MaxSteps
		_, outFile := metaFileNames(stepNo)
		c := kubeContainer(kubeStepContainer(stepNo), firstNonEmpty(st.Image, task.Job.Image, cfg.DefaultImage), pull, nil)
		c.Command = []string{"sh", "-c", kubeGating(stepNo, st)}
		c.WorkingDir = stepWorkdirOf(task, st)
		c.Env = kubeStepEnv(envSecret, task, st, stepNo, outFile)
		c.Resources = kubeResources(task.Job.Resources, first)
		first = false
		pod.Spec.Containers = append(pod.Spec.Containers, c)
	}
	return pod, unaliased, nil
}

// stepWorkdirOf 与 job.stepWorkdir 同一口径（不依赖 job 对象，便于纯函数构造 Pod）。
func stepWorkdirOf(task *cc.Task, st *cc.StepSpec) string {
	workdir := workspaceMount
	if task.Checkout != nil {
		if sub := strings.Trim(task.Checkout.Subdir, "/"); sub != "" {
			workdir = workspaceMount + "/" + sub
		}
	}
	if st.WorkingDir != "" {
		workdir = workdir + "/" + strings.Trim(st.WorkingDir, "/")
	}
	return workdir
}

// kubeRegistrySecret 把任务下发的镜像仓库凭据做成 kubernetes.io/dockerconfigjson Secret（只含有用户名的仓库）；
// 没有可用凭据返回 nil。
func kubeRegistrySecret(task *cc.Task, namespace, runnerID string) (*corev1.Secret, error) {
	auths := map[string]map[string]string{}
	for _, r := range task.Registries {
		if r.Username == "" {
			continue
		}
		server := r.Server
		if r.Insecure && !strings.Contains(server, "://") {
			server = "http://" + server
		}
		auths[server] = map[string]string{"username": r.Username, "password": r.Password, "auth": basicAuth(r.Username, r.Password)}
	}
	if len(auths) == 0 {
		return nil, nil
	}
	raw, err := marshalJSON(map[string]any{"auths": auths})
	if err != nil {
		return nil, err
	}
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: kubeSecretName(task.JobID), Namespace: namespace,
			Labels: map[string]string{labelJob: task.JobID, labelRunner: runnerID, labelInstance: runnerInstance()},
		},
		Type: corev1.SecretTypeDockerConfigJson,
		Data: map[string][]byte{corev1.DockerConfigJsonKey: raw},
	}, nil
}

// kubeEnvSecret 把任务的密文变量与检出令牌做成 Opaque Secret（键 = 变量名；令牌在 kubeGitAuthKey），步骤 / init 容器只以
// SecretKeyRef 引用它。没有任何密文返回 nil。
func kubeEnvSecret(task *cc.Task, namespace, runnerID string) (*corev1.Secret, error) {
	data := map[string][]byte{}
	for k, v := range task.Secrets {
		data[k] = []byte(v)
	}
	if task.Checkout != nil {
		gitEnv, err := checkoutEnv(task.Checkout)
		if err != nil {
			return nil, err
		}
		for _, kv := range gitEnv {
			if k, v, _ := strings.Cut(kv, "="); k == kubeGitAuthEnv {
				data[kubeGitAuthKey] = []byte(v)
			}
		}
	}
	if len(data) == 0 {
		return nil, nil
	}
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: kubeEnvSecretName(task.JobID), Namespace: namespace,
			Labels: map[string]string{labelJob: task.JobID, labelRunner: runnerID, labelInstance: runnerInstance()},
		},
		Type: corev1.SecretTypeOpaque,
		Data: data,
	}, nil
}
