package runner

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	// moduleDirName 会话目录下放模块文件的子目录，也是执行器的工作目录。计划文件、安装配置、HOME 放在它之外，
	// 不与模块自己的文件重名。
	moduleDirName = "module"
	// homeDirName 会话目录下充当执行器 HOME 的子目录。
	homeDirName = "home"
	// containerRoot 会话目录在容器里的挂载点。
	containerRoot = "/workspace"
	// containerLabel 容器上的标签键，值为节点的工作目录：节点启动时据此找出上次进程留下的容器。
	containerLabel = "reborn.provision.workdir"
	// runtimeCmdTimeout 容器运行时短命令（kill / ps）的时限。
	runtimeCmdTimeout = 15 * time.Second
	// killAttempts 强制结束容器的尝试次数上限。
	killAttempts = 3
	// interruptAttempts 容器尚未建好时重发中断的次数上限。
	interruptAttempts = 10
)

// command 一次执行器命令。
type command struct {
	// name 本次命令的唯一名字（运行 ID + 序号）：容器方式下用作容器名。
	name string
	// dir 会话目录（本机路径）；执行器的工作目录是它下面的 moduleDirName。
	dir string
	// args 执行器的参数（不含可执行文件本身）。路径一律相对工作目录，两种沙箱下都成立。
	args []string
	// env 执行器的环境变量（任务凭据 + 执行器自己的开关）。沙箱只另加运行所必需的（PATH、HOME）。
	env map[string]string
	// stdout / stderr 输出去向。
	stdout io.Writer
	stderr io.Writer
}

// sandbox 执行器的运行环境：一次运行一条命令。恰有两个实现——容器（缺省）与子进程（仅限开发）。
type sandbox interface {
	// start 启动一条执行器命令。返回的进程可以中断（向执行器发 SIGINT）与强制结束。
	start(c command) (*proc, error)
	// reap 清掉上次节点进程留下的、仍在运行的执行器：先发中断等它收尾至多 grace，再强制结束。返回清掉的个数。
	reap(ctx context.Context, grace time.Duration) int
}

var (
	_ sandbox = (*processSandbox)(nil)
	_ sandbox = (*containerSandbox)(nil)
)

// reservedEnv 任务不得设置的环境变量：它们决定沙箱自身（或容器运行时客户端）怎么运行。
func reservedEnv(name string) bool {
	switch name {
	case "PATH", "HOME", "TMPDIR", "IFS", "ENV", "BASH_ENV":
		return true
	}
	for _, p := range []string{"LD_", "DYLD_", "DOCKER_", "CONTAINER_", "CONTAINERS_", "XDG_"} {
		if strings.HasPrefix(name, p) {
			return true
		}
	}
	return false
}

// validEnvName 报告是否是合法的环境变量名（字母、数字、下划线，不以数字开头）。
func validEnvName(name string) bool {
	if name == "" {
		return false
	}
	for i, c := range name {
		switch {
		case c == '_', c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z':
		case c >= '0' && c <= '9' && i > 0:
		default:
			return false
		}
	}
	return true
}

// checkTaskEnv 校验任务给的环境变量：名字合法、不是保留名、取值不含 NUL。错误信息只含名字。
func checkTaskEnv(env map[string]string) error {
	for name, v := range env {
		if !validEnvName(name) || reservedEnv(name) {
			return fmt.Errorf("task env name %q is not allowed", name)
		}
		if strings.ContainsRune(v, 0) {
			return fmt.Errorf("task env %q has an invalid value", name)
		}
	}
	return nil
}

// envList 把环境变量整理成 NAME=value 列表（按名字排序，结果确定）。
func envList(env map[string]string) []string {
	out := make([]string, 0, len(env))
	for k, v := range env {
		out = append(out, k+"="+v)
	}
	slices.Sort(out)
	return out
}

// ---------------------------------------------------------------------------
// 子进程方式（仅限开发）
// ---------------------------------------------------------------------------

// processSandbox 直接以子进程运行执行器：没有隔离，只在 AllowNoContainer 显式打开时使用。
type processSandbox struct {
	executor string
	// path 执行器的 PATH（取节点进程的 PATH：执行器与 provider 要靠它找到可执行文件）。
	path string
}

func newProcessSandbox(cfg *Config) *processSandbox {
	return &processSandbox{executor: cfg.ExecutorPath, path: os.Getenv("PATH")}
}

// start implements sandbox。环境从零构造：只有 PATH、HOME 与命令给的变量。
func (s *processSandbox) start(c command) (*proc, error) {
	home := filepath.Join(c.dir, homeDirName)
	if err := os.MkdirAll(home, 0o700); err != nil {
		return nil, fmt.Errorf("create home dir: %w", err)
	}
	env := append([]string{"PATH=" + s.path, "HOME=" + home}, envList(c.env)...)
	return startProc(procSpec{
		path: s.executor, args: c.args, dir: filepath.Join(c.dir, moduleDirName), env: env,
		stdout: c.stdout, stderr: c.stderr,
	},
		func(p *proc) { p.signalGroup(syscall.SIGINT) },
		func(p *proc) { p.signalGroup(syscall.SIGKILL) },
	)
}

// reap implements sandbox。子进程方式无从找回上次进程的后代（Linux 上它们已随节点进程被内核杀掉）。
func (*processSandbox) reap(context.Context, time.Duration) int { return 0 }

// ---------------------------------------------------------------------------
// 容器方式（缺省）
// ---------------------------------------------------------------------------

// containerSandbox 每条命令一个一次性容器：镜像按摘要固定，会话目录挂载进去，丢弃全部能力、禁止提权、
// 限制进程数与内存。凭据经 `-e NAME` 传入，取值只在运行时客户端进程的环境里。
type containerSandbox struct {
	runtime  string
	image    string
	executor string
	network  string
	memory   string
	pids     int
	workDir  string
	user     string
	// clientEnv 运行时客户端自己的环境（PATH、HOME 与连接运行时所需的变量），取自节点进程。
	clientEnv []string
	retry     time.Duration
	log       *slog.Logger
}

// clientEnvNames 运行时客户端需要从节点进程继承的环境变量。
var clientEnvNames = []string{
	"PATH", "HOME", "XDG_RUNTIME_DIR", "XDG_CONFIG_HOME",
	"DOCKER_HOST", "DOCKER_CONFIG", "DOCKER_CONTEXT", "DOCKER_CERT_PATH", "DOCKER_TLS_VERIFY", "CONTAINER_HOST",
}

func newContainerSandbox(cfg *Config, retry time.Duration, logger *slog.Logger) *containerSandbox {
	s := &containerSandbox{
		runtime: cfg.ContainerRuntime, image: cfg.ContainerImage, executor: cfg.ExecutorPath,
		network: cfg.ContainerNetwork, memory: cfg.ContainerMemory, pids: cfg.ContainerPidsLimit,
		workDir: cfg.WorkDir, user: strconv.Itoa(os.Getuid()) + ":" + strconv.Itoa(os.Getgid()),
		retry: retry, log: logger,
	}
	for _, name := range clientEnvNames {
		if v, ok := os.LookupEnv(name); ok {
			s.clientEnv = append(s.clientEnv, name+"="+v)
		}
	}
	return s
}

// containerName 由命令名得到容器名。
func containerName(name string) string { return "reborn-provision-" + name }

// runArgs 容器运行时的参数。凭据只以名字出现（-e NAME），取值不进命令行。
func (s *containerSandbox) runArgs(c command) []string {
	args := []string{
		"run", "--rm", "--name", containerName(c.name),
		"--label", containerLabel + "=" + s.workDir,
		// 不让客户端把自己收到的信号转给容器：中断只经 kill --signal=INT 发一次。
		"--sig-proxy=false",
		"--user", s.user,
		"--cap-drop=ALL", "--security-opt=no-new-privileges",
		"--pids-limit=" + strconv.Itoa(s.pids), "--memory=" + s.memory,
		"--network=" + s.network,
		"--volume", c.dir + ":" + containerRoot,
		"--workdir", containerRoot + "/" + moduleDirName,
		"--env", "HOME=" + containerRoot + "/" + homeDirName,
	}
	names := make([]string, 0, len(c.env))
	for k := range c.env {
		names = append(names, k)
	}
	slices.Sort(names)
	for _, k := range names {
		args = append(args, "--env", k)
	}
	args = append(args, "--entrypoint", s.executor, s.image)
	return append(args, c.args...)
}

// start implements sandbox。
func (s *containerSandbox) start(c command) (*proc, error) {
	if err := os.MkdirAll(filepath.Join(c.dir, homeDirName), 0o700); err != nil {
		return nil, fmt.Errorf("create home dir: %w", err)
	}
	name := containerName(c.name)
	env := append(slices.Clone(s.clientEnv), envList(c.env)...)
	p, err := startProc(procSpec{
		path: s.runtime, args: s.runArgs(c), dir: c.dir, env: env, stdout: c.stdout, stderr: c.stderr,
	},
		func(p *proc) { s.interrupt(p, name) },
		func(p *proc) {
			// 先让运行时结束容器，再清掉客户端进程组（运行时不可用时至少客户端不残留）。
			// 不挂在会话的 ctx 上：节点硬停止之后这一下仍然要发出去（short 自带时限）。
			killed := s.tryKill(name)
			p.signalGroup(syscall.SIGKILL)
			if !killed {
				// 第一次没杀掉：客户端已经清掉，再回头重试容器（不让重试拖住客户端的清理）。
				s.retryKill(name)
			}
		},
	)
	if err != nil {
		return nil, err
	}
	// 带 --sig-proxy=false 的容器在客户端退出（被杀、与运行时断开）之后可以接着跑：会话据此确认它已经不在。
	p.lingers = func() (bool, error) { return s.alive(name) }
	return p, nil
}

// alive 这个名字的容器是否还在运行（已退出、等着被 --rm 清掉的不算）。
// 不挂在会话的 ctx 上：节点硬停止之后也要能问（output 自带时限）。
func (s *containerSandbox) alive(name string) (bool, error) {
	out, err := s.output(context.Background(), "ps", "--quiet", "--filter", "name=^"+name+"$")
	if err != nil {
		return false, err
	}
	return strings.TrimSpace(out) != "", nil
}

// tryKill 让运行时强制结束容器一次；容器已被结束或已经不在返回 true。
// 不挂在会话的 ctx 上：节点硬停止之后这一下仍然要发出去（short 自带时限）。
func (s *containerSandbox) tryKill(name string) bool {
	if s.short(context.Background(), "kill", name) == nil {
		return true
	}
	// 报错多半是容器已经不在了（执行器自己退出之后的收尾）：确认一下，不在即完成。
	alive, err := s.alive(name)
	return err == nil && !alive
}

// retryKill 第一次强制结束没成功时的重试。只杀客户端进程停不住容器（--sig-proxy=false），而留下的容器会继续改
// 云上资源：隔一会儿再试，最后仍杀不掉记 ERROR（节点下次启动时的 reap 会再处理）。
func (s *containerSandbox) retryKill(name string) {
	for range killAttempts - 1 {
		time.Sleep(s.retry)
		if s.tryKill(name) {
			return
		}
	}
	s.log.Error("container runtime could not kill the container; it may still be running", "container", name)
}

// interrupt 向容器里的执行器发 SIGINT。容器可能还没建好（客户端刚启动）：运行时明确报失败就隔一会儿再发，
// 直到成功、客户端已退出或次数用尽。运行时超时不重发——那次可能已经送达，而第二次中断会让执行器立即退出、
// 不写状态。
func (s *containerSandbox) interrupt(p *proc, name string) {
	for range interruptAttempts {
		// 不挂在会话的 ctx 上：中断必须送达，与节点是否正在停止无关。
		ctx, cancel := context.WithTimeout(context.Background(), runtimeCmdTimeout)
		err := s.short(ctx, "kill", "--signal=INT", name)
		timedOut := ctx.Err() != nil
		cancel()
		if err == nil || timedOut {
			return
		}
		select {
		case <-p.done:
			return
		case <-time.After(s.retry):
		}
	}
	s.log.Error("container runtime could not deliver the interrupt", "container", name)
}

// short 运行一条运行时短命令（kill / ps），丢弃输出。
func (s *containerSandbox) short(ctx context.Context, args ...string) error {
	_, err := s.output(ctx, args...)
	return err
}

// output 运行一条运行时短命令并返回它的标准输出。
func (s *containerSandbox) output(ctx context.Context, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, runtimeCmdTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, s.runtime, args...) //nolint:gosec // 运行时来自节点配置，参数由平台构造
	cmd.Env = s.clientEnv
	cmd.WaitDelay = pipeDrainWait
	out, err := cmd.Output()
	return string(out), err
}

// running 列出本节点（按工作目录标签）仍在运行的容器 ID。
func (s *containerSandbox) running(ctx context.Context) ([]string, error) {
	out, err := s.output(ctx, "ps", "--quiet", "--filter", "label="+containerLabel+"="+s.workDir)
	if err != nil {
		return nil, err
	}
	return strings.Fields(out), nil
}

// reap implements sandbox。上次节点进程被强杀时容器不会跟着退出：执行器可能还在改云上资源，而它的状态转发口
// 已经没了。发中断让它收尾（写不进状态时最终状态留在工作目录里，由调用方挪进隔离目录），到期强制结束。
func (s *containerSandbox) reap(ctx context.Context, grace time.Duration) int {
	ids, err := s.running(ctx)
	if err != nil {
		s.log.Error("list containers left by a previous run failed", "error", err)
		return 0
	}
	if len(ids) == 0 {
		return 0
	}
	s.log.Warn("interrupting executor containers left by a previous run", "containers", len(ids), "grace", grace)
	for _, id := range ids {
		_ = s.short(ctx, "kill", "--signal=INT", id)
	}
	deadline := time.Now().Add(grace)
	for time.Now().Before(deadline) {
		left, err := s.running(ctx)
		if err == nil && len(left) == 0 {
			return len(ids)
		}
		select {
		case <-ctx.Done():
			return len(ids)
		case <-time.After(time.Second):
		}
	}
	left, _ := s.running(ctx)
	for _, id := range left {
		s.log.Error("executor container did not stop in time, killing it", "container", id)
		_ = s.short(ctx, "kill", id)
	}
	return len(ids)
}
