package kube

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lanyulei/reborn/backend/k8s/internal/biz"
	"github.com/lanyulei/reborn/backend/kit/k8scontract"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// 集群终端：平台在目标集群的 ShellNamespace 里临时起一个带 kubectl 的工具容器组，以平台身份进入；容器里的
// kubectl 用会话令牌访问平台的集群代理（与限时 kubeconfig 同一条路径），所以每条命令的权限、审计与审批约束
// 都按发起会话的用户判定——容器组本身不带任何集群凭据（不挂 ServiceAccount 令牌）。
//
// 生命周期全部在 Run 里：创建 → 等待运行 → 写入 kubeconfig → 确认能连到平台 → 交互终端 → 删除。Open 只做
// 参数校验，不碰集群：拉镜像可能要几十秒，放在 Open 里会卡住建连（core 的建连时限只有 35 秒），也没法把进度
// 告诉用户。
const (
	// shellStartTimeout 从创建容器组到它运行起来的时限（含调度与拉镜像）。
	shellStartTimeout = 3 * time.Minute
	// shellUnschedulableGrace 调度不上超过这么久就放弃（刚创建时短暂的 Unschedulable 是常态）。
	shellUnschedulableGrace = 30 * time.Second
	// shellSetupTimeout 写入 kubeconfig、探测平台连通性各自的时限。
	shellSetupTimeout = 25 * time.Second
	// shellCleanupTimeout 删除容器组的时限。
	shellCleanupTimeout = 15 * time.Second
	// shellSweepLimit 一次清理最多查看的容器组数。
	shellSweepLimit = 200

	shellContainer = "shell"
	shellHome      = "/home/shell"
	shellUID       = int64(65532)

	shellPIDFile    = "/tmp/.reborn-shell.pid"
	shellMarkerFile = "/tmp/.reborn-shell.attached"

	// shellRelayAddr 容器里本地转发的监听地址（只在回环上）。
	shellRelayAddr    = "127.0.0.1:8001"
	shellRelayLog     = "/tmp/.reborn-kube-relay.log"
	shellRelayMissing = "reborn-kube-relay-missing"

	maxShellImageLen = 255
)

var (
	// shellMainCommand 容器的主进程：与调试容器同一套——保持存活到会话时长上限，等终端进入；启动后
	// debugAttachWindow 内没有终端接入就自行退出（数据面在容器起来之后崩掉时，不留一个空转的容器）。
	shellMainCommand = []string{"/bin/sh", "-c", debugMainScript(shellPIDFile, shellMarkerFile, debugAttachWindow)}
	// shellTTYCommand 终端里的 shell：从家目录开始；shell 退出（用户 exit，或连接断开后 TTY 被收走）就结束主进程，
	// 容器组随之结束——数据面来不及删除它时也不会一直占着资源。
	shellTTYCommand = []string{"/bin/sh", "-c", "TERM=xterm-256color; export TERM; touch " + shellMarkerFile + "; cd \"$HOME\" 2>/dev/null;" +
		" if command -v bash >/dev/null 2>&1; then bash; else sh; fi;" +
		" kill -TERM \"$(cat " + shellPIDFile + " 2>/dev/null)\" 2>/dev/null; exit 0"}
	// shellWriteConfigCommand 把 stdin 写成 kubeconfig（仅属主可读）。走单独的非 TTY exec：TTY 会回显输入，
	// 令牌就进了终端输出与录制。
	shellWriteConfigCommand = []string{"/bin/sh", "-c", "umask 077; mkdir -p \"$HOME/.kube\" && cat > \"$HOME/.kube/config\""}
	// shellProbeCommand 确认容器里的 kubectl 能经平台代理访问到集群（地址可达、证书可信、令牌有效）。
	// 不能用 `kubectl get --raw /version`：--raw 的路径是绝对路径，会丢掉 kubeconfig 里 server 的路径前缀
	// （/api/v1/k8s/proxy/<集群>），请求就打到平台的根路径上去了。
	shellProbeCommand = []string{"/bin/sh", "-c", "kubectl version --request-timeout=15s >/dev/null"}

	// shellRelayCommand 平台访问地址是 http 时用：把 stdin 写成本地转发的配置（仅属主可读），在后台启动转发并等它
	// 开始监听。kubectl 只对 https 的地址发送凭据，所以 http 时令牌不能写进 kubeconfig，而是由容器里的
	// reborn-kube-relay 带上；kubectl 连它的回环地址（见 shellRelayAddr）。
	//   - 镜像里没有 reborn-kube-relay：退出码 127，并在 stderr 留下 shellRelayMissing；
	//   - 转发放在重启循环里：它意外退出时一秒后重新起来，不至于让整个会话的 kubectl 都连不上；
	//   - 后台进程的三个标准流都改了向，否则 exec 的输出流不关，这条命令就不返回。
	shellRelayCommand = []string{"/bin/sh", "-c", "umask 077; mkdir -p \"$HOME/.kube\" && cat > \"$HOME/.kube/relay.json\" || exit 1;" +
		" command -v reborn-kube-relay >/dev/null 2>&1 || { echo " + shellRelayMissing + " >&2; exit 127; };" +
		" ( while :; do reborn-kube-relay -config \"$HOME/.kube/relay.json\" -listen " + shellRelayAddr + "; sleep 1; done )" +
		" </dev/null >" + shellRelayLog + " 2>&1 &" +
		" n=0; while [ $n -lt 50 ]; do reborn-kube-relay -check -listen " + shellRelayAddr + " && exit 0; n=$((n+1)); sleep 0.2; done;" +
		" tail -n 1 " + shellRelayLog + " >&2; exit 126"}

	shellPullSecretPattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9.-]{0,251}[a-z0-9])?$`)
)

// clusterShell implements biz.ShellConn 与 biz.ShellTarget。
type clusterShell struct {
	c    *conn
	id   biz.Identity
	spec k8scontract.ClusterShell
	pod  string
}

// openClusterShell 校验启动参数并给出一条尚未启动的集群终端连接。参数来自 core（身份头已校验），这里仍然
// 再查一遍：它们会原样进入集群里的对象与容器里的文件。
func (c *conn) openClusterShell(id biz.Identity, p k8scontract.ExecParams) (biz.ShellConn, error) {
	if err := validIdentity(id); err != nil {
		return nil, err
	}
	if p.Shell == nil {
		return nil, biz.ErrInvalid("cluster terminal parameters are missing")
	}
	spec := *p.Shell
	spec.Image = strings.TrimSpace(spec.Image)
	switch {
	case spec.Image == "" || len(spec.Image) > maxShellImageLen || strings.ContainsAny(spec.Image, " \t\r\n\x00"):
		return nil, biz.ErrInvalid("cluster terminal image is not valid")
	case spec.PullSecret != "" && !shellPullSecretPattern.MatchString(spec.PullSecret):
		return nil, biz.ErrInvalid("cluster terminal image pull secret is not a valid secret name")
	case spec.Token == "" || strings.ContainsAny(spec.Token, " \t\r\n\x00"):
		return nil, biz.ErrInvalid("cluster terminal token is missing")
	}
	u, err := url.Parse(spec.Server)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return nil, biz.ErrInvalid("cluster terminal platform address is not a valid http(s) URL")
	}
	buf := make([]byte, 6)
	if _, err := rand.Read(buf); err != nil {
		return nil, err
	}
	return &clusterShell{c: c, id: id, spec: spec, pod: "reborn-shell-" + hex.EncodeToString(buf)}, nil
}

// Target implements biz.ShellTarget.
func (s *clusterShell) Target() (namespace, pod, container string) {
	return k8scontract.ShellNamespace, s.pod, shellContainer
}

func shellError(reason string, code int, format string, args ...any) error {
	return biz.NewError(code, reason, format, args...)
}

// Run implements biz.ShellConn.
func (s *clusterShell) Run(ctx context.Context, sio biz.ShellIO) error {
	if ctx.Err() != nil { // 会话在登记前被拒绝（见 biz.discardShell）：什么都还没创建
		return ctx.Err()
	}
	// 集群连接被替换或断开（配置变更、集群停用、归属转移）时一并结束。
	session := ctx
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(s.c.ctx, cancel)
	defer stop()

	// 启动期间丢弃键盘输入：没有人读的话，输入会把会话的读循环堵住（连用户关掉终端都收不到）。
	// 就绪后原样转给终端。
	var ready atomic.Bool
	pr, pw := io.Pipe()
	defer func() { _ = pr.CloseWithError(io.ErrClosedPipe) }()
	go func() { // 退出路径：sio.Stdin 关闭（会话结束时由 ExecManager 关闭），或终端不再读（pr 已关闭）
		buf := make([]byte, 16<<10)
		for {
			n, err := sio.Stdin.Read(buf)
			if n > 0 && ready.Load() {
				if _, werr := pw.Write(buf[:n]); werr != nil {
					return
				}
			}
			if err != nil {
				_ = pw.CloseWithError(err)
				return
			}
		}
	}()

	progress := func(phase string) {
		if sio.Progress != nil {
			sio.Progress(phase)
		}
	}
	progress(k8scontract.ShellPhaseCreating)
	created, err := s.create(ctx)
	if created {
		defer s.remove()
	}
	if err != nil {
		return s.ctxOr(session, ctx, err)
	}
	if err := s.waitRunning(ctx, progress); err != nil {
		return s.ctxOr(session, ctx, err)
	}
	progress(k8scontract.ShellPhaseConnecting)
	if err := s.setup(ctx); err != nil {
		return s.ctxOr(session, ctx, err)
	}
	target := execTarget(s.c.host, k8scontract.ShellNamespace, s.pod, shellContainer, shellTTYCommand, url.Values{
		"stdin": {"true"}, "stdout": {"true"}, "stderr": {"false"}, "tty": {"true"},
	})
	tty, err := s.c.dialShell(s.c.platH1, nil, target)
	if err != nil {
		return s.ctxOr(session, ctx, shellError(k8scontract.ReasonShellStart, http.StatusBadGateway, "cannot open a terminal in the tool pod: %s", biz.AsErrorMessage(err)))
	}
	ready.Store(true)
	return s.ctxOr(session, ctx, tty.Run(ctx, biz.ShellIO{Stdin: pr, Stdout: sio.Stdout, Resize: sio.Resize}))
}

// ctxOr 会话已被取消（用户关闭、限制到期、停机）时返回取消本身：此时集群调用报出的错误只是取消的副作用。
// ctxOr 归一 Run 的返回值：会话被结束（session 已取消）时返回取消本身，由会话管理按它记录的原因收尾；
// 集群连接被替换或断开（run 已取消而 session 没有）时给出明确的说明，而不是一条看不出原因的内部错误。
func (s *clusterShell) ctxOr(session, run context.Context, err error) error {
	if session.Err() != nil {
		return session.Err()
	}
	if run.Err() != nil {
		return biz.NewError(http.StatusServiceUnavailable, k8scontract.ReasonClusterOffline,
			"the connection to the cluster was reset (its settings changed, or it was disabled); open the terminal again")
	}
	return err
}

// create 确保命名空间存在、顺手清掉以前留下的容器组，然后创建本会话的工具容器组。created 报告容器组是否
// 可能已经建出来（建了就必须删：包括 Create 返回了错误但请求其实已到达集群的情形）。
func (s *clusterShell) create(ctx context.Context) (created bool, err error) {
	kube := s.c.platKube.CoreV1()
	if _, err := kube.Namespaces().Get(ctx, k8scontract.ShellNamespace, metav1.GetOptions{}); err != nil {
		if !apierrors.IsNotFound(err) {
			return false, shellError(k8scontract.ReasonShellStart, http.StatusBadGateway, "cannot read namespace %s: %s", k8scontract.ShellNamespace, biz.AsErrorMessage(mapError(err)))
		}
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
			Name:   k8scontract.ShellNamespace,
			Labels: map[string]string{k8scontract.ManagedByLabel: k8scontract.ManagedByValue},
		}}
		if _, err := kube.Namespaces().Create(ctx, ns, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			return false, shellError(k8scontract.ReasonShellStart, http.StatusBadGateway, "cannot create namespace %s: %s", k8scontract.ShellNamespace, biz.AsErrorMessage(mapError(err)))
		}
	}
	s.sweep(ctx)
	if _, err := kube.Pods(k8scontract.ShellNamespace).Create(ctx, s.podSpec(), metav1.CreateOptions{}); err != nil {
		// 明确被拒绝（准入、配额、参数）= 没有建出来；其余（超时、连接中断）不确定，按已创建处理。
		rejected := apierrors.IsForbidden(err) || apierrors.IsInvalid(err) || apierrors.IsBadRequest(err) || apierrors.IsAlreadyExists(err)
		return !rejected, shellError(k8scontract.ReasonShellStart, http.StatusBadGateway, "cannot create the tool pod in namespace %s: %s", k8scontract.ShellNamespace, biz.AsErrorMessage(mapError(err)))
	}
	return true, nil
}

// podSpec 工具容器组：满足 Pod 安全标准的 restricted 档（非 root、只读根文件系统、不提权、丢弃全部能力、
// 缺省 seccomp），不挂 ServiceAccount 令牌，不注入服务环境变量；家目录与 /tmp 是内存卷，随容器组消失。
func (s *clusterShell) podSpec() *corev1.Pod {
	yes, no := true, false
	uid := shellUID
	grace := int64(1)
	deadline := int64((k8scontract.ExecMaxDuration + k8scontract.ShellTokenGrace) / time.Second)
	memory := func(size string) corev1.VolumeSource {
		q := resource.MustParse(size)
		return corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory, SizeLimit: &q}}
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: s.pod, Namespace: k8scontract.ShellNamespace,
			Labels: map[string]string{
				k8scontract.ManagedByLabel:      k8scontract.ManagedByValue,
				k8scontract.ShellComponentLabel: k8scontract.ShellComponentValue,
				k8scontract.ShellUserLabel:      s.id.UserID,
			},
		},
		Spec: corev1.PodSpec{
			RestartPolicy:                 corev1.RestartPolicyNever,
			ActiveDeadlineSeconds:         &deadline,
			TerminationGracePeriodSeconds: &grace,
			AutomountServiceAccountToken:  &no,
			EnableServiceLinks:            &no,
			NodeSelector:                  map[string]string{corev1.LabelOSStable: "linux"},
			SecurityContext: &corev1.PodSecurityContext{
				RunAsNonRoot: &yes, RunAsUser: &uid, RunAsGroup: &uid, FSGroup: &uid,
				SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
			},
			Volumes: []corev1.Volume{
				{Name: "home", VolumeSource: memory("64Mi")},
				{Name: "tmp", VolumeSource: memory("16Mi")},
			},
			Containers: []corev1.Container{{
				Name: shellContainer, Image: s.spec.Image, Command: shellMainCommand, WorkingDir: shellHome,
				ImagePullPolicy:          corev1.PullIfNotPresent,
				TerminationMessagePolicy: corev1.TerminationMessageReadFile,
				Env: []corev1.EnvVar{
					{Name: "HOME", Value: shellHome},
					{Name: "KUBECONFIG", Value: shellHome + "/.kube/config"},
					// 提示符标明所在集群（集群名只含小写字母、数字与连字符）。
					{Name: "PS1", Value: s.c.cluster.Name + `:\w\$ `},
				},
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10m"), corev1.ResourceMemory: resource.MustParse("32Mi")},
					Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("512Mi")},
				},
				SecurityContext: &corev1.SecurityContext{
					AllowPrivilegeEscalation: &no, ReadOnlyRootFilesystem: &yes, RunAsNonRoot: &yes,
					Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
				},
				VolumeMounts: []corev1.VolumeMount{{Name: "home", MountPath: shellHome}, {Name: "tmp", MountPath: "/tmp"}},
			}},
		},
	}
	if s.spec.PullSecret != "" {
		pod.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: s.spec.PullSecret}}
	}
	return pod
}

// waitRunning 等容器运行起来。拉不到镜像、起不来、调度不上都尽早失败并带上集群给出的原因。
func (s *clusterShell) waitRunning(ctx context.Context, progress func(string)) error {
	ctx, cancel := context.WithTimeout(ctx, shellStartTimeout)
	defer cancel()
	pods := s.c.platKube.CoreV1().Pods(k8scontract.ShellNamespace)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	started := time.Now()
	pulling := false
	for {
		pod, err := pods.Get(ctx, s.pod, metav1.GetOptions{})
		switch {
		case err == nil:
			if done, err := s.podState(pod, time.Since(started)); done || err != nil {
				return err
			}
			if !pulling && pod.Spec.NodeName != "" {
				pulling = true
				progress(k8scontract.ShellPhasePulling)
			}
		case apierrors.IsNotFound(err):
			return shellError(k8scontract.ReasonShellStart, http.StatusBadGateway, "the tool pod was deleted before it started")
		case ctx.Err() == nil && time.Since(started) < shellStartTimeout/2:
			// 读取偶发失败（集群抖动、隧道重连）：继续等，直到整体时限。
		default:
			if ctx.Err() == nil {
				return shellError(k8scontract.ReasonShellStart, http.StatusBadGateway, "cannot read the tool pod: %s", biz.AsErrorMessage(mapError(err)))
			}
		}
		select {
		case <-ctx.Done():
			return shellError(k8scontract.ReasonShellStart, http.StatusGatewayTimeout, "the tool pod did not start within %s", shellStartTimeout)
		case <-tick.C:
		}
	}
}

// podState 判断容器组是否已可进入（done）或已不可能起来（err）。
func (s *clusterShell) podState(pod *corev1.Pod, elapsed time.Duration) (done bool, err error) {
	switch pod.Status.Phase {
	case corev1.PodFailed, corev1.PodSucceeded:
		return false, shellError(k8scontract.ReasonShellStart, http.StatusBadGateway, "the tool pod exited before the terminal was ready: %s",
			clipLine(strings.TrimSpace(pod.Status.Reason+" "+pod.Status.Message), 300))
	}
	for _, st := range pod.Status.ContainerStatuses {
		if st.Name != shellContainer {
			continue
		}
		switch {
		case st.State.Running != nil:
			return true, nil
		case st.State.Terminated != nil:
			return false, shellError(k8scontract.ReasonShellStart, http.StatusBadGateway, "the tool container exited immediately: %s (the image must provide /bin/sh)",
				clipLine(strings.TrimSpace(st.State.Terminated.Reason+" "+st.State.Terminated.Message), 300))
		case st.State.Waiting != nil:
			w := st.State.Waiting
			switch w.Reason {
			case "ErrImagePull", "ImagePullBackOff", "InvalidImageName", "ErrImageNeverPull":
				return false, shellError(k8scontract.ReasonShellImage, http.StatusUnprocessableEntity, "the cluster cannot pull image %s: %s: %s",
					s.spec.Image, w.Reason, clipLine(w.Message, 300))
			case "CreateContainerConfigError", "CreateContainerError", "RunContainerError":
				return false, shellError(k8scontract.ReasonShellStart, http.StatusBadGateway, "the tool container cannot start: %s: %s", w.Reason, clipLine(w.Message, 300))
			}
		}
	}
	if elapsed >= shellUnschedulableGrace {
		for _, cond := range pod.Status.Conditions {
			if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse && cond.Reason == corev1.PodReasonUnschedulable {
				return false, shellError(k8scontract.ReasonShellStart, http.StatusBadGateway, "the tool pod cannot be scheduled: %s", clipLine(cond.Message, 300))
			}
		}
	}
	return false, nil
}

// setup 把 kubeconfig 写进容器，并确认容器里的 kubectl 能经平台代理访问到集群。
func (s *clusterShell) setup(ctx context.Context) error {
	config := k8scontract.RenderKubeconfig(s.spec.ClusterName, s.spec.Server, s.spec.Token, s.spec.CACert)
	relay := shellNeedsRelay(s.spec.Server)
	if relay {
		// http 的平台地址：令牌不进 kubeconfig（kubectl 不会在明文 HTTP 上带它），交给容器里的本地转发。
		config = k8scontract.RenderKubeconfig(s.spec.ClusterName, "http://"+shellRelayAddr, "", "")
	}
	wctx, cancel := context.WithTimeout(ctx, shellSetupTimeout)
	stderr, err := s.c.execPipe(wctx, s.c.platH1, k8scontract.ShellNamespace, s.pod, shellContainer, shellWriteConfigCommand, strings.NewReader(config), io.Discard)
	cancel()
	if err != nil {
		return shellError(k8scontract.ReasonShellStart, http.StatusBadGateway, "cannot prepare the tool pod: %s", s.execFailure(err, stderr))
	}
	if relay {
		cfg, _ := json.Marshal(map[string]string{"server": s.spec.Server, "token": s.spec.Token, "caCert": s.spec.CACert})
		rctx, cancel := context.WithTimeout(ctx, shellSetupTimeout)
		stderr, err := s.c.execPipe(rctx, s.c.platH1, k8scontract.ShellNamespace, s.pod, shellContainer, shellRelayCommand, bytes.NewReader(cfg), io.Discard)
		cancel()
		switch {
		case err != nil && strings.Contains(stderr, shellRelayMissing):
			return shellError(k8scontract.ReasonShellStart, http.StatusBadGateway,
				"the platform address %s is plain HTTP, which needs reborn-kube-relay in the tool image (the official image has it): use the official image, add it to your image, or use an https platform address",
				serverOrigin(s.spec.Server))
		case err != nil:
			return shellError(k8scontract.ReasonShellStart, http.StatusBadGateway, "cannot start the kubectl relay in the tool pod: %s", s.execFailure(err, stderr))
		}
	}
	pctx, cancel := context.WithTimeout(ctx, shellSetupTimeout)
	stderr, err = s.c.execPipe(pctx, s.c.platH1, k8scontract.ShellNamespace, s.pod, shellContainer, shellProbeCommand, nil, io.Discard)
	cancel()
	if err != nil {
		var ee *execExit
		if !errors.As(err, &ee) && pctx.Err() == nil {
			return shellError(k8scontract.ReasonShellStart, http.StatusBadGateway, "cannot run kubectl in the tool pod: %s", s.execFailure(err, stderr))
		}
		return shellError(k8scontract.ReasonShellUnreachable, http.StatusBadGateway, "kubectl in the tool pod cannot reach the platform at %s: %s",
			serverOrigin(s.spec.Server), s.execFailure(err, stderr))
	}
	return nil
}

// execFailure 容器内命令失败的说明：优先取 stderr，没有则取退出信息。令牌不会出现在其中（kubectl 不回显
// 凭据），仍然再遮一遍：这段文本会显示在终端里并进入录制。
func (s *clusterShell) execFailure(err error, stderr string) string {
	text := strings.TrimSpace(stderr)
	if text == "" {
		var ee *execExit
		switch {
		case errors.As(err, &ee):
			text = ee.message
		case errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled):
			text = "timed out"
		default:
			text = biz.AsErrorMessage(mapError(err))
		}
	}
	return clipLine(strings.ReplaceAll(text, s.spec.Token, "******"), 400)
}

// serverOrigin 地址的协议与主机部分（错误提示里不带集群路径）。
func serverOrigin(server string) string {
	u, err := url.Parse(server)
	if err != nil {
		return server
	}
	return u.Scheme + "://" + u.Host
}

// clipLine 压成一行并截断：集群与容器给出的文本会原样显示在终端里。
func clipLine(text string, limit int) string {
	text = strings.Join(strings.Fields(text), " ")
	if len(text) > limit {
		text = text[:limit] + "…"
	}
	return text
}

// remove 删除本会话的容器组。不跟随会话的上下文（会话结束正是要清理的时候）；失败只记日志——容器里的
// shell 随连接断开而退出、主进程随之结束，残留的已结束容器组由下一次开终端时的 sweep 清掉。
func (s *clusterShell) remove() {
	ctx, cancel := context.WithTimeout(context.Background(), shellCleanupTimeout)
	defer cancel()
	zero := int64(0)
	err := s.c.platKube.CoreV1().Pods(k8scontract.ShellNamespace).Delete(ctx, s.pod, metav1.DeleteOptions{GracePeriodSeconds: &zero})
	if err != nil && !apierrors.IsNotFound(err) {
		s.c.m.log.Warn("cannot delete the cluster terminal pod", "cluster", s.c.cluster.Name, "pod", s.pod, "error", mapError(err))
	}
}

// sweep 清掉以前留下的工具容器组：已经结束的，以及存在时间超过会话上限的（不可能还有会话在用）。
// 尽力而为：失败不影响本次会话。只动带平台标签的容器组。
func (s *clusterShell) sweep(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, shellCleanupTimeout)
	defer cancel()
	pods := s.c.platKube.CoreV1().Pods(k8scontract.ShellNamespace)
	list, err := pods.List(ctx, metav1.ListOptions{
		LabelSelector: k8scontract.ShellComponentLabel + "=" + k8scontract.ShellComponentValue + "," +
			k8scontract.ManagedByLabel + "=" + k8scontract.ManagedByValue,
		Limit: shellSweepLimit,
	})
	if err != nil {
		return
	}
	expired := time.Now().Add(-(k8scontract.ExecMaxDuration + 2*k8scontract.ShellTokenGrace))
	zero := int64(0)
	for i := range list.Items {
		p := &list.Items[i]
		finished := p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed
		if !finished && !p.CreationTimestamp.Time.Before(expired) {
			continue
		}
		if err := pods.Delete(ctx, p.Name, metav1.DeleteOptions{GracePeriodSeconds: &zero}); err != nil && !apierrors.IsNotFound(err) {
			return
		}
	}
}

var (
	_ biz.ShellConn   = (*clusterShell)(nil)
	_ biz.ShellTarget = (*clusterShell)(nil)
)

// shellNeedsRelay 平台访问地址是不是明文 HTTP：是的话 kubectl 不会带凭据，要经容器里的本地转发。
func shellNeedsRelay(server string) bool {
	return strings.HasPrefix(strings.ToLower(server), "http://")
}
