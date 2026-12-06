package runner

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"time"
)

// docker 执行器：经 docker CLI（或兼容的 podman）操作容器。节点进程的环境不传给子进程。
// configDir 是本执行器专用的 DOCKER_CONFIG 目录（每个作业一个，登录态不与别的作业或节点进程的 ~/.docker 混用）。
type docker struct {
	bin       string
	configDir string
}

// 容器 / 网络的标签：节点重启时据此清理残留（只清本节点 ID 打过标签的）。
const (
	labelJob    = "reborn.cicd.job"
	labelRunner = "reborn.cicd.runner"
)

// env docker CLI 子进程的环境：调用方要传给容器的密文（--env KEY 不带值，值由 CLI 从自身环境取，不进命令行）+
// 最小环境 + 本执行器的 DOCKER_CONFIG。CLI 自身的放在最后：同名时子进程取最后一个（os/exec 去重保留末值），
// 即便有保留名漏过校验，也盖不掉 CLI 的 PATH / DOCKER_CONFIG。
func (d *docker) env(extra []string) []string {
	env := append([]string(nil), extra...)
	env = append(env, baseEnv()...)
	if d.configDir != "" {
		env = append(env, "DOCKER_CONFIG="+d.configDir)
	}
	return env
}

// run 跑一条 docker 命令并返回合并输出（失败时输出进错误信息，凭据由调用方掩码）。
func (d *docker) run(ctx context.Context, extraEnv []string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, d.bin, args...)
	cmd.Env = d.env(extraEnv)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	err := cmd.Run()
	text := strings.TrimSpace(out.String())
	if err != nil {
		if text == "" {
			return "", fmt.Errorf("docker %s: %w", args[0], err)
		}
		return text, fmt.Errorf("docker %s: %w: %s", args[0], err, tail(text, 2000))
	}
	return text, nil
}

// cmdOutput 跑一条 docker 命令并返回合并输出。
func (d *docker) cmdOutput(ctx context.Context, args ...string) (string, error) {
	return d.run(ctx, nil, args...)
}

// baseEnv 子进程的最小环境：PATH 与 HOME。
func baseEnv() []string {
	return []string{"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin", "HOME=" + homeDir(), "LANG=C.UTF-8"}
}

// homeDir 节点进程的 HOME。
func homeDir() string {
	if h, err := os.UserHomeDir(); err == nil {
		return h
	}
	return "/tmp"
}

// tail 取文本末尾至多 n 字节。
func tail(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return "…" + s[len(s)-n:]
}

// login 登录镜像仓库（口令经标准输入传递，不进命令行；登录态写进本执行器的 DOCKER_CONFIG）。
func (d *docker) login(ctx context.Context, server, user, password string) error {
	cmd := exec.CommandContext(ctx, d.bin, "login", "--username", user, "--password-stdin", server)
	cmd.Env = d.env(nil)
	cmd.Stdin = strings.NewReader(password)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("docker login %s: %w: %s", server, err, tail(strings.TrimSpace(out.String()), 500))
	}
	return nil
}

// pull 拉取镜像（本地已有也刷新一次，保证标签指向最新）。
func (d *docker) pull(ctx context.Context, image string) (string, error) {
	return d.cmdOutput(ctx, "pull", "--quiet", image)
}

// imagePresent 本机是否已有该镜像。
func (d *docker) imagePresent(ctx context.Context, image string) bool {
	_, err := d.cmdOutput(ctx, "image", "inspect", "--format", "{{.Id}}", image)
	return err == nil
}

// networkCreate 创建作业私有网络（打上作业与节点标签）。
func (d *docker) networkCreate(ctx context.Context, name, jobID, runnerID string) error {
	_, err := d.cmdOutput(ctx, "network", "create", "--label", labelJob+"="+jobID, "--label", labelRunner+"="+runnerID, name)
	return err
}

// networkRemove 删除网络（忽略不存在）。
func (d *docker) networkRemove(ctx context.Context, name string) {
	_, _ = d.cmdOutput(ctx, "network", "rm", name)
}

// runDetached 后台启动一个容器（服务容器），返回容器 ID。extraEnv 是 --env KEY 引用的密文。
func (d *docker) runDetached(ctx context.Context, args, extraEnv []string) (string, error) {
	out, err := d.run(ctx, extraEnv, append([]string{"run", "--detach"}, args...)...)
	if err != nil {
		return "", err
	}
	lines := strings.Split(out, "\n")
	return strings.TrimSpace(lines[len(lines)-1]), nil
}

// rm 强制删除容器（忽略不存在）。
func (d *docker) rm(ctx context.Context, id string) {
	_, _ = d.cmdOutput(ctx, "rm", "--force", "--volumes", id)
}

// stop 停止容器（宽限期后 kill）。
func (d *docker) stop(ctx context.Context, id string, grace time.Duration) {
	_, _ = d.cmdOutput(ctx, "stop", "--time", fmt.Sprint(int(grace.Seconds())), id)
}

// inspectHealth 容器的健康状态：healthy / unhealthy / starting / none（无健康检查）/ exited。
func (d *docker) inspectHealth(ctx context.Context, id string) (string, error) {
	out, err := d.cmdOutput(ctx, "inspect", "--format", "{{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}", id)
	if err != nil {
		return "", err
	}
	parts := strings.Fields(out)
	if len(parts) != 2 {
		return "", fmt.Errorf("docker inspect: unexpected output %q", out)
	}
	if parts[0] != "running" {
		return "exited", nil
	}
	return parts[1], nil
}

// stepRun 前台运行一个步骤容器：输出逐段交给 sink，返回退出码。ctx 取消 → 停止容器（宽限 grace）。
// extraEnv 是 --env KEY 引用的密文（只给 docker CLI 进程，不进命令行）。
func (d *docker) stepRun(ctx context.Context, args, extraEnv []string, sink func([]byte), grace time.Duration) (int, error) {
	// 用独立的 ctx 跑命令：取消时先 docker stop（容器收到 SIGTERM），不直接杀 docker 客户端进程（容器会留下）。
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	cmd := exec.CommandContext(runCtx, d.bin, append([]string{"run", "--rm"}, args...)...)
	cmd.Env = d.env(extraEnv)
	pr, pw := io.Pipe()
	cmd.Stdout, cmd.Stderr = pw, pw
	if err := cmd.Start(); err != nil {
		_ = pw.Close()
		return -1, fmt.Errorf("start step container: %w", err)
	}
	name := containerName(args)
	// exited 在 docker 客户端退出后关闭（关闭而不是发值：读输出的主流程与下面的停止协程都要观察到它）。
	var waitErr error
	exited := make(chan struct{})
	go func() {
		waitErr = cmd.Wait()
		_ = pw.Close()
		close(exited)
	}()
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		select {
		case <-ctx.Done():
			if name != "" {
				sctx, c := context.WithTimeout(context.Background(), grace+15*time.Second)
				d.stop(sctx, name, grace)
				c()
			}
			cancel()
		case <-exited:
		}
	}()
	buf := make([]byte, 32<<10)
	for {
		n, err := pr.Read(buf)
		if n > 0 {
			sink(buf[:n])
		}
		if err != nil {
			break
		}
	}
	<-exited
	<-stopped
	err := waitErr
	if name != "" {
		rmCtx, c := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		d.rm(rmCtx, name) // --rm 已删；兜底
		c()
	}
	if err == nil {
		return 0, nil
	}
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return exit.ExitCode(), nil
	}
	return -1, err
}

// containerName 从 run 参数里找出 --name。
func containerName(args []string) string {
	for i, a := range args {
		if a == "--name" && i+1 < len(args) {
			return args[i+1]
		}
	}
	return ""
}

// listByLabel 列出带某标签的容器 ID。
func (d *docker) listByLabel(ctx context.Context, label string) []string {
	out, err := d.cmdOutput(ctx, "ps", "--all", "--quiet", "--filter", "label="+label)
	if err != nil || out == "" {
		return nil
	}
	return strings.Fields(out)
}

// listByLabels 列出同时带全部标签的容器 ID（label 可以是 key=value 或只有 key）。
func (d *docker) listByLabels(ctx context.Context, labels ...string) []string {
	args := []string{"ps", "--all", "--quiet"}
	for _, l := range labels {
		args = append(args, "--filter", "label="+l)
	}
	out, err := d.cmdOutput(ctx, args...)
	if err != nil || out == "" {
		return nil
	}
	return strings.Fields(out)
}

// networksByLabel 列出带某标签的网络名。
func (d *docker) networksByLabel(ctx context.Context, label string) []string {
	out, err := d.cmdOutput(ctx, "network", "ls", "--quiet", "--filter", "label="+label)
	if err != nil || out == "" {
		return nil
	}
	return strings.Fields(out)
}
