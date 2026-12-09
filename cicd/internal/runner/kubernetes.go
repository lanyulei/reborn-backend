package runner

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/remotecommand"
)

// kubernetes 执行器的运行时：集群连接、Pod 生命周期、经 exec 放行步骤与读取结果。Pod 规格见 kubernetes_pod.go。

const (
	// kubePollInterval 等 Pod 就绪的轮询间隔；podScheduleTimeout Pod 一直没被调度（Pending、无节点）的上限。
	kubePollInterval   = 2 * time.Second
	podScheduleTimeout = 10 * time.Minute
	// kubeExecTimeout 一次 exec（写脚本 / 读退出码 / 读输出）的上限。
	kubeExecTimeout = 60 * time.Second
	// kubeCleanupTimeout 删除 Pod / Secret 的上限。
	kubeCleanupTimeout = 60 * time.Second
	// inClusterNamespaceFile in-cluster 时 ServiceAccount 的命名空间文件。
	inClusterNamespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
)

// kubeClient 集群连接（节点级，全部作业共用）。
type kubeClient struct {
	cs   *kubernetes.Clientset
	rest *rest.Config
	ns   string
	// home 节点进程自己所在的命名空间（in-cluster 时才知道；用 kubeconfig 连接时为空）。
	home string
}

// labelInstance 作业 Pod / Secret 上标记「由哪个节点进程创建」的标签（值为进程所在主机名，in-cluster 即节点 Pod 名）。
// 同一个节点令牌可能同时有多个进程：Deployment 滚动更新时新旧 Pod 并存，或者副本数大于 1。
const labelInstance = "reborn.cicd.runner-instance"

// runnerInstance 本进程的实例标识：主机名；取不到或不是合法的标签值时用它的摘要。
var runnerInstance = sync.OnceValue(func() string {
	host, _ := os.Hostname()
	if host != "" && len(validation.IsValidLabelValue(host)) == 0 {
		return host
	}
	sum := sha256.Sum256([]byte(host))
	return "h-" + hex.EncodeToString(sum[:8])
})

// newKubeClient 按配置连接集群：kubeconfig 非空用它，否则 in-cluster。
func newKubeClient(k *KubeConfig) (*kubeClient, error) {
	var cfg *rest.Config
	var err error
	if k.Kubeconfig != "" {
		cfg, err = clientcmd.BuildConfigFromFlags("", k.Kubeconfig)
	} else {
		cfg, err = rest.InClusterConfig()
	}
	if err != nil {
		return nil, fmt.Errorf("runner.kubernetes: load cluster config: %w", err)
	}
	cfg.UserAgent = "reborn-cicd-runner"
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("runner.kubernetes: build client: %w", err)
	}
	ns := k.Namespace
	if ns == "" {
		if raw, err := os.ReadFile(inClusterNamespaceFile); err == nil && strings.TrimSpace(string(raw)) != "" {
			ns = strings.TrimSpace(string(raw))
		} else {
			ns = "default"
		}
	}
	home := ""
	if k.Kubeconfig == "" {
		if raw, err := os.ReadFile(inClusterNamespaceFile); err == nil {
			home = strings.TrimSpace(string(raw))
		}
	}
	return &kubeClient{cs: cs, rest: cfg, ns: ns, home: home}, nil
}

// startup 节点启动：确认集群可达，并删掉上次进程留下的、带本节点标签的 Pod 与 Secret。
// 只删确实没人管的：别的节点进程（同一令牌、还活着）创建的不动，见 orphaned。
func (k *kubeClient) startup(ctx context.Context, runnerID string, log *slog.Logger) error {
	if _, err := k.cs.Discovery().ServerVersion(); err != nil {
		return fmt.Errorf("kubernetes api is not reachable: %w", err)
	}
	selector := metav1.ListOptions{LabelSelector: labelRunner + "=" + runnerID}
	zero := int64(0)
	alive := map[string]bool{}
	pods, err := k.cs.CoreV1().Pods(k.ns).List(ctx, selector)
	if err != nil {
		return fmt.Errorf("list runner pods in namespace %s: %w", k.ns, err)
	}
	for _, p := range pods.Items {
		if !k.orphaned(ctx, p.Labels, alive, log) {
			continue
		}
		if err := k.cs.CoreV1().Pods(k.ns).Delete(ctx, p.Name, metav1.DeleteOptions{GracePeriodSeconds: &zero}); err != nil && !apierrors.IsNotFound(err) {
			log.Error("delete stale job pod failed", "pod", p.Name, "error", err)
			continue
		}
		log.Warn("removed stale job pod left by a previous run", "pod", p.Name)
	}
	secrets, err := k.cs.CoreV1().Secrets(k.ns).List(ctx, selector)
	if err != nil {
		return fmt.Errorf("list runner secrets in namespace %s: %w", k.ns, err)
	}
	for _, s := range secrets.Items {
		if !k.orphaned(ctx, s.Labels, alive, log) {
			continue
		}
		if err := k.cs.CoreV1().Secrets(k.ns).Delete(ctx, s.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			log.Error("delete stale job secret failed", "secret", s.Name, "error", err)
		}
	}
	return nil
}

// orphaned 一个带本节点标签的 Pod / Secret 是不是没人管了、可以在启动时清掉：
//   - 没有实例标签（旧版本创建的）或实例就是本进程（同名重启）：是；
//   - 别的实例创建的：只有确认那个节点 Pod 已经不存在才是。正在退出的旧 Pod 手里可能还有在跑的作业
//     （滚动更新），不能动；查不了（不在集群内运行、没有读取权限、接口出错）也不动，留给创建它的进程自己清理。
//
// alive 缓存一次启动里查过的实例。
func (k *kubeClient) orphaned(ctx context.Context, labels map[string]string, alive map[string]bool, log *slog.Logger) bool {
	owner := labels[labelInstance]
	if owner == "" || owner == runnerInstance() {
		return true
	}
	if live, ok := alive[owner]; ok {
		return !live
	}
	live := true
	if k.home != "" {
		_, err := k.cs.CoreV1().Pods(k.home).Get(ctx, owner, metav1.GetOptions{})
		switch {
		case apierrors.IsNotFound(err):
			live = false
		case err != nil:
			log.Warn("cannot tell whether another runner process is still alive, leaving its job pods alone", "instance", owner, "error", err)
		}
	}
	alive[owner] = live
	return !live
}

// exec 在 Pod 的某个容器里执行一条命令（stdin 可为 nil），返回标准输出；命令失败时错误里带标准错误尾巴。
func (k *kubeClient) exec(ctx context.Context, pod, container string, cmd []string, stdin io.Reader) (string, error) {
	req := k.cs.CoreV1().RESTClient().Post().Resource("pods").Namespace(k.ns).Name(pod).SubResource("exec").
		VersionedParams(&corev1.PodExecOptions{Container: container, Command: cmd, Stdin: stdin != nil, Stdout: true, Stderr: true}, scheme.ParameterCodec)
	ex, err := remotecommand.NewSPDYExecutor(k.rest, http.MethodPost, req.URL())
	if err != nil {
		return "", fmt.Errorf("exec %s: %w", cmd[0], err)
	}
	var out, errOut bytes.Buffer
	if err := ex.StreamWithContext(ctx, remotecommand.StreamOptions{Stdin: stdin, Stdout: &out, Stderr: &errOut}); err != nil {
		return out.String(), fmt.Errorf("exec %s: %w: %s", cmd[0], err, tail(strings.TrimSpace(errOut.String()), 500))
	}
	return out.String(), nil
}

// kubeExecutor kubernetes 执行器：一个作业一个 Pod。
type kubeExecutor struct {
	j *job
	k *kubeClient
	// created Pod 已创建（cleanup 要删）；secrets 为本作业已写入集群的 Secret 名（镜像仓库凭据、env）。
	created atomic.Bool
	secrets []string
	// broken 非空：Pod 已因步骤超时被删除，之后的步骤直接以它失败。
	broken string
}

var _ executor = (*kubeExecutor)(nil)

func (e *kubeExecutor) pods() typedPods { return e.k.cs.CoreV1().Pods(e.k.ns) }

// typedPods Pod 客户端的最小接口（便于阅读）。
type typedPods interface {
	Create(ctx context.Context, pod *corev1.Pod, opts metav1.CreateOptions) (*corev1.Pod, error)
	Get(ctx context.Context, name string, opts metav1.GetOptions) (*corev1.Pod, error)
	Delete(ctx context.Context, name string, opts metav1.DeleteOptions) error
	GetLogs(name string, opts *corev1.PodLogOptions) *rest.Request
}

// applySecret 写入作业 Secret：已存在（上一次尝试的残留，内容可能已过期）就整体 Update。
func (k *kubeClient) applySecret(ctx context.Context, secret *corev1.Secret) error {
	_, err := k.cs.CoreV1().Secrets(k.ns).Create(ctx, secret, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		_, err = k.cs.CoreV1().Secrets(k.ns).Update(ctx, secret, metav1.UpdateOptions{})
	}
	return err
}

// prepare implements executor：校验内置步骤 → 镜像仓库凭据 / env Secret → 建 Pod → 等 init 检出（日志流进作业日志）与全部容器就绪。
func (e *kubeExecutor) prepare(ctx context.Context) (string, error) {
	j := e.j
	for _, st := range j.task.Job.Steps {
		if st.Uses == "" {
			continue
		}
		if _, name, _, ok := cc.ParseUses(st.Uses); !ok || name != cc.BuiltinCheckout {
			return cc.FailureConfig, fmt.Errorf("内置步骤 %s 不支持 kubernetes 执行器（只支持 checkout）：请改用容器步骤实现，或把作业的 runs_on.executor 设为 docker 以派给 docker 节点", st.Uses)
		}
	}
	j.logf(ctx, logStepJob, "作业 %s 开始（第 %d 次尝试，节点 %s，kubernetes 执行器，命名空间 %s）", j.task.Job.Name, j.task.Attempt, j.cfg.Hostname, e.k.ns)
	registry, err := kubeRegistrySecret(j.task, e.k.ns, j.cfg.RunnerID)
	if err != nil {
		return cc.FailureInfra, fmt.Errorf("构造镜像仓库凭据失败：%v", err)
	}
	envSecret, err := kubeEnvSecret(j.task, e.k.ns, j.cfg.RunnerID)
	if err != nil {
		return cc.FailureConfig, fmt.Errorf("构造作业密文 Secret 失败：%v", err)
	}
	var pullName, envName string
	for _, sec := range []*corev1.Secret{registry, envSecret} {
		if sec == nil {
			continue
		}
		e.secrets = append(e.secrets, sec.Name)
		if err := e.k.applySecret(ctx, sec); err != nil {
			return cc.FailureInfra, fmt.Errorf("写入作业 Secret %s 失败：%v", sec.Name, err)
		}
	}
	if registry != nil {
		pullName = registry.Name
	}
	if envSecret != nil {
		envName = envSecret.Name
	}
	pod, unaliased, err := buildPod(j.cfg, j.task, e.k.ns, pullName, envName)
	if err != nil {
		return cc.FailureConfig, fmt.Errorf("构造作业 Pod 失败：%v", err)
	}
	for _, name := range unaliased {
		j.logf(ctx, logStepJob, "警告：服务名 %s 不是合法主机名，步骤里只能以 127.0.0.1 访问它", name)
	}
	e.created.Store(true)
	_, err = e.pods().Create(ctx, pod, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		// 上一次尝试的残留（节点崩溃后重领）：删掉重建。
		e.deletePod(ctx, 0)
		if err = e.waitGone(ctx); err == nil {
			_, err = e.pods().Create(ctx, pod, metav1.CreateOptions{})
		}
	}
	if err != nil {
		if apierrors.IsInvalid(err) || apierrors.IsBadRequest(err) {
			return cc.FailureConfig, fmt.Errorf("创建作业 Pod 被拒绝：%v", err)
		}
		return cc.FailureInfra, fmt.Errorf("创建作业 Pod 失败：%v", err)
	}
	j.logf(ctx, logStepJob, "已创建 Pod %s/%s（%d 个容器）", e.k.ns, pod.Name, len(pod.Spec.Containers))
	return e.waitReady(ctx, pod)
}

// kubePullFailures 容器 Waiting 原因里表示镜像拉不到 / 配置无效的那些（不会自愈，直接判失败）。
var kubePullFailures = map[string]bool{
	"ErrImagePull": true, "ImagePullBackOff": true, "InvalidImageName": true, "CreateContainerConfigError": true, "CreateContainerError": true, "RunContainerError": true,
}

// waitReady 等 Pod 就绪：init 容器一开始运行就跟随其日志（检出代码折叠段），失败按基础设施错误；随后等全部容器 Running。
func (e *kubeExecutor) waitReady(ctx context.Context, spec *corev1.Pod) (string, error) {
	j := e.j
	scheduleDeadline := time.Now().Add(podScheduleTimeout)
	initLogged := false
	images := map[string]string{}
	for _, c := range spec.Spec.InitContainers {
		images[c.Name] = c.Image
	}
	for _, c := range spec.Spec.Containers {
		images[c.Name] = c.Image
	}
	interrupted := func() (string, error) { return "", errors.New("等待 Pod 就绪被中断") }
	for {
		if ctx.Err() != nil {
			return interrupted()
		}
		pod, err := e.pods().Get(ctx, spec.Name, metav1.GetOptions{})
		if err != nil {
			if ctx.Err() != nil {
				return interrupted()
			}
			return cc.FailureInfra, fmt.Errorf("读取作业 Pod 状态失败：%v", err)
		}
		for _, cs := range append(append([]corev1.ContainerStatus(nil), pod.Status.InitContainerStatuses...), pod.Status.ContainerStatuses...) {
			if w := cs.State.Waiting; w != nil && kubePullFailures[w.Reason] {
				return cc.FailureInfra, fmt.Errorf("拉取镜像 %s 失败：%s %s", images[cs.Name], w.Reason, w.Message)
			}
		}
		if len(pod.Spec.InitContainers) > 0 {
			var st *corev1.ContainerStatus
			for i := range pod.Status.InitContainerStatuses {
				if pod.Status.InitContainerStatuses[i].Name == kubeContainerCheckout {
					st = &pod.Status.InitContainerStatuses[i]
				}
			}
			if st != nil && (st.State.Running != nil || st.State.Terminated != nil) && !initLogged {
				initLogged = true
				endGroup := j.group(ctx, logStepJob, "检出代码")
				j.logf(ctx, logStepJob, "检出 %s @ %s", j.task.Checkout.URL, firstNonEmpty(j.task.Checkout.SHA, j.task.Checkout.Ref))
				err := e.followLogs(ctx, spec.Name, kubeContainerCheckout, logStepJob)
				endGroup()
				if err != nil && ctx.Err() == nil {
					j.logf(ctx, logStepJob, "警告：读取检出日志失败：%v", err)
				}
				continue
			}
			if st != nil && st.State.Terminated != nil && st.State.Terminated.ExitCode != 0 {
				return cc.FailureInfra, fmt.Errorf("检出代码失败（退出码 %d%s）", st.State.Terminated.ExitCode, reasonSuffix(st.State.Terminated.Reason))
			}
		}
		switch pod.Status.Phase {
		case corev1.PodFailed, corev1.PodSucceeded:
			return cc.FailureInfra, fmt.Errorf("作业 Pod 已结束（%s%s）", pod.Status.Phase, reasonSuffix(firstNonEmpty(pod.Status.Reason, pod.Status.Message)))
		}
		running := 0
		for _, cs := range pod.Status.ContainerStatuses {
			if t := cs.State.Terminated; t != nil {
				return cc.FailureInfra, fmt.Errorf("容器 %s（%s）在作业开始前就退出了（退出码 %d%s）：镜像须带 /bin/sh", cs.Name, images[cs.Name], t.ExitCode, reasonSuffix(t.Reason))
			}
			if cs.State.Running != nil {
				running++
			}
		}
		if running == len(pod.Spec.Containers) {
			for i, s := range j.task.Job.Services {
				j.logf(ctx, logStepJob, "服务容器 %s（%s）已启动，步骤里以主机名 %s 访问", s.Name, s.Image, firstNonEmpty(kubeAlias(s.Name), "127.0.0.1"))
				_ = i
			}
			return "", nil
		}
		if pod.Spec.NodeName == "" && time.Now().After(scheduleDeadline) {
			return cc.FailureInfra, fmt.Errorf("作业 Pod 在 %s 内未被调度：%s", podScheduleTimeout, podCondition(pod, corev1.PodScheduled))
		}
		select {
		case <-ctx.Done():
			return interrupted()
		case <-time.After(kubePollInterval):
		}
	}
}

// kubeAlias 服务名可作主机名时返回它，否则空。
func kubeAlias(name string) string {
	if kubeHostnamePattern.MatchString(name) {
		return name
	}
	return ""
}

func reasonSuffix(reason string) string {
	if reason == "" {
		return ""
	}
	return "，" + reason
}

// podCondition 某个 Pod 条件的说明文字。
func podCondition(pod *corev1.Pod, t corev1.PodConditionType) string {
	for _, c := range pod.Status.Conditions {
		if c.Type == t {
			return strings.TrimSpace(c.Reason + " " + c.Message)
		}
	}
	return "无调度信息"
}

// followLogs 跟随某个容器的输出（掩码后进第 step 步的日志），直到容器终止或 ctx 取消。kubelet 在日志轮转时会提前关掉
// follow 流（容器仍在运行），所以流结束后查容器状态：仍在运行 → 等 kubePollInterval 后带 SinceTime 重新打开继续跟随；
// 已终止 → 再开一次流收剩余输出（上一轮可能恰在终止前断开）后结束。SinceTime 取上次收到输出的时刻再往前推一秒
// （API 只有秒精度，并容忍节点与本进程的少许时钟偏差），边界上可能重复极少几行，但不会漏。
func (e *kubeExecutor) followLogs(ctx context.Context, pod, container string, step int32) error {
	write, flush := e.j.sink(step)
	defer flush()
	var since *metav1.Time
	terminated := false
	for {
		last, err := e.streamLogs(ctx, pod, container, since, write)
		if err != nil {
			return err
		}
		if terminated {
			return nil
		}
		if !last.IsZero() {
			since = &metav1.Time{Time: last.Add(-time.Second)}
		}
		if terminated, err = e.containerTerminated(ctx, pod, container); err != nil {
			return err
		}
		if !terminated {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(kubePollInterval):
			}
		}
	}
}

// streamLogs 打开一次日志流读到结束，返回最后一次收到输出的时刻（没有输出为零值）。
func (e *kubeExecutor) streamLogs(ctx context.Context, pod, container string, since *metav1.Time, write func([]byte)) (time.Time, error) {
	rc, err := e.pods().GetLogs(pod, &corev1.PodLogOptions{Container: container, Follow: true, SinceTime: since}).Stream(ctx)
	if err != nil {
		return time.Time{}, err
	}
	defer func() { _ = rc.Close() }()
	var last time.Time
	buf := make([]byte, 32<<10)
	for {
		n, err := rc.Read(buf)
		if n > 0 {
			write(buf[:n])
			last = time.Now()
		}
		if errors.Is(err, io.EOF) {
			return last, nil
		}
		if err != nil {
			return last, err
		}
	}
}

// containerTerminated 某个容器（init 或普通）是否已终止；Pod 不在了或整体已结束也算终止（调用方随后读状态报错）。
func (e *kubeExecutor) containerTerminated(ctx context.Context, pod, container string) (bool, error) {
	p, err := e.pods().Get(ctx, pod, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("读取作业 Pod 状态失败：%w", err)
	}
	if p.Status.Phase == corev1.PodFailed || p.Status.Phase == corev1.PodSucceeded {
		return true, nil
	}
	for _, cs := range append(append([]corev1.ContainerStatus(nil), p.Status.InitContainerStatuses...), p.Status.ContainerStatuses...) {
		if cs.Name == container {
			return cs.State.Terminated != nil, nil
		}
	}
	return false, nil
}

// runScript implements executor：经 helper 写入脚本与放行标记 → 跟随步骤容器日志直到容器终止 → 读退出码与输出。
func (e *kubeExecutor) runScript(ctx, stepCtx context.Context, stepNo int32, st *cc.StepSpec, outputs map[string]string) (int, error) {
	if e.broken != "" {
		return 1, errors.New(e.broken)
	}
	j := e.j
	pod := kubePodName(j.task.JobID)
	script, outFile := metaFileNames(stepNo)
	no := strconv.Itoa(int(stepNo))
	wctx, cancel := context.WithTimeout(ctx, kubeExecTimeout)
	_, err := e.k.exec(wctx, pod, kubeContainerHelper,
		[]string{"sh", "-c", `cat > "$1" && chmod 644 "$1" && : > "$2" && chmod 666 "$2" && touch "$3"`, "sh", kubeMetaFile(script), kubeMetaFile(outFile), kubeMetaFile(kubeStartMarker + no)},
		strings.NewReader(st.Run))
	cancel()
	if err != nil {
		if ctx.Err() != nil {
			return 1, nil
		}
		return 1, fmt.Errorf("写入步骤脚本失败：%w", err)
	}
	err = e.followLogs(stepCtx, pod, kubeStepContainer(stepNo), stepNo)
	if stepCtx.Err() != nil && ctx.Err() == nil {
		// 步骤超时：Pod 里停不掉单个容器，只能删 Pod；之后的步骤直接失败。
		e.broken = fmt.Sprintf("Pod 已因第 %d 步超时被删除", stepNo)
		e.deletePod(ctx, int64(j.cfg.CancelGrace.Seconds()))
		return 1, fmt.Errorf("步骤超时（%d 秒）", st.TimeoutS)
	}
	if ctx.Err() != nil {
		return 1, nil
	}
	if err != nil {
		return 1, fmt.Errorf("读取步骤输出失败：%w", err)
	}
	rctx, cancel := context.WithTimeout(ctx, kubeExecTimeout)
	defer cancel()
	raw, err := e.k.exec(rctx, pod, kubeContainerHelper, []string{"cat", kubeMetaFile(kubeExitMarker + no)}, nil)
	if err != nil {
		return 1, fmt.Errorf("步骤容器 %s 异常退出（%s）", kubeStepContainer(stepNo), e.terminationReason(rctx, pod, kubeStepContainer(stepNo)))
	}
	code, perr := strconv.Atoi(strings.TrimSpace(raw))
	if perr != nil {
		return 1, fmt.Errorf("步骤退出码不可读：%q", strings.TrimSpace(raw))
	}
	out, err := e.k.exec(rctx, pod, kubeContainerHelper, []string{"sh", "-c", `head -c "$2" "$1"`, "sh", kubeMetaFile(outFile), strconv.Itoa(maxOutputFileBytes + 1)}, nil)
	switch {
	case err != nil:
		j.logf(ctx, stepNo, "读取步骤输出失败：%v", err)
	case len(out) > maxOutputFileBytes:
		j.logf(ctx, stepNo, "读取步骤输出失败：文件超过 %d 字节", maxOutputFileBytes)
	default:
		j.parseOutputs(ctx, stepNo, []byte(out), outputs)
	}
	return code, nil
}

// terminationReason 某个容器的终止原因（OOMKilled / Error …），读不到时为 unknown。
func (e *kubeExecutor) terminationReason(ctx context.Context, pod, container string) string {
	p, err := e.pods().Get(ctx, pod, metav1.GetOptions{})
	if err != nil {
		return "unknown"
	}
	for _, cs := range p.Status.ContainerStatuses {
		if cs.Name == container && cs.State.Terminated != nil {
			return fmt.Sprintf("退出码 %d%s", cs.State.Terminated.ExitCode, reasonSuffix(cs.State.Terminated.Reason))
		}
	}
	return "unknown"
}

// deletePod 删除作业 Pod（忽略不存在）。
func (e *kubeExecutor) deletePod(ctx context.Context, grace int64) {
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), kubeCleanupTimeout)
	defer cancel()
	err := e.pods().Delete(dctx, kubePodName(e.j.task.JobID), metav1.DeleteOptions{GracePeriodSeconds: &grace})
	if err != nil && !apierrors.IsNotFound(err) {
		e.j.log.Error("delete job pod failed", "error", err)
	}
}

// waitGone 等 Pod 真正消失（重建前）。
func (e *kubeExecutor) waitGone(ctx context.Context) error {
	deadline := time.Now().Add(kubeCleanupTimeout)
	for time.Now().Before(deadline) {
		_, err := e.pods().Get(ctx, kubePodName(e.j.task.JobID), metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return errors.New("残留的作业 Pod 未能在限时内删除")
}

// cleanup implements executor：删除 Pod（宽限期 cancel_grace，服务容器得以优雅退出）与本作业的 Secret。
func (e *kubeExecutor) cleanup(hardCtx context.Context) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(hardCtx), kubeCleanupTimeout)
	defer cancel()
	if e.created.Load() {
		e.deletePod(ctx, int64(e.j.cfg.CancelGrace.Seconds()))
	}
	for _, name := range e.secrets {
		if err := e.k.cs.CoreV1().Secrets(e.k.ns).Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			e.j.log.Error("delete job secret failed", "secret", name, "error", err)
		}
	}
	// 本执行器不在宿主机建工作区；暂存目录以防万一一并删掉。
	if err := os.RemoveAll(e.j.cacheStagingDir()); err != nil {
		e.j.log.Error("remove job cache staging dir failed", "error", err)
	}
}

// marshalJSON 编码 JSON（dockerconfigjson）。
func marshalJSON(v any) ([]byte, error) { return json.Marshal(v) }
