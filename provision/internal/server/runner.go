package server

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/lanyulei/reborn/backend/provision/internal/conf"
	"github.com/lanyulei/reborn/backend/provision/internal/runner"

	"github.com/go-kratos/kratos/v3/transport"
)

// 本文件是执行节点（runner 角色）接进进程的唯一位置：把 conf.Runner 转成 runner.Config、把节点包成
// kratos 托管的 Server。节点的实现在 internal/runner，它不认识配置 proto。

// AgentVersion 进程的版本号（main.Version），随心跳上报。
type AgentVersion string

// RunnerNode kratos 托管的执行节点：Start 阻塞运行，Stop 排空后返回。
type RunnerNode struct {
	node *runner.Runner

	// mu 保护 done：Start 时建立，节点停完后关闭。
	mu   sync.Mutex
	done chan struct{}
}

var _ transport.Server = (*RunnerNode)(nil)

// Start implements transport.Server.
func (n *RunnerNode) Start(ctx context.Context) error {
	done := make(chan struct{})
	n.mu.Lock()
	n.done = done
	n.mu.Unlock()
	defer close(done)
	return n.node.Start(ctx)
}

// Stop implements transport.Server.
func (n *RunnerNode) Stop(ctx context.Context) error { return n.node.Stop(ctx) }

// Wait 等节点停完（Start 返回），至多到 ctx 结束；节点从未启动时立即返回。
// 两种角色同在一个进程时，协议监听要等它返回后才能关闭：节点收尾时还要向这个监听上报。
func (n *RunnerNode) Wait(ctx context.Context) {
	n.mu.Lock()
	done := n.done
	n.mu.Unlock()
	if done == nil {
		return
	}
	select {
	case <-done:
	case <-ctx.Done():
	}
}

// runnerConfig 把配置 proto 转成节点的配置；缺省值与校验都在 runner.New 里，这里只做字段对接。
func runnerConfig(c *conf.Runner) runner.Config {
	return runner.Config{
		EngineURL:          c.GetEngineUrl(),
		Token:              c.GetToken(),
		Capacity:           int(c.GetCapacity()),
		WorkDir:            c.GetWorkdir(),
		ExecutorPath:       c.GetExecutorPath(),
		ProviderMirror:     c.GetProviderMirror(),
		AllowNoContainer:   c.GetAllowNoContainer(),
		ContainerRuntime:   c.GetContainerRuntime(),
		ContainerImage:     c.GetContainerImage(),
		ContainerNetwork:   c.GetContainerNetwork(),
		ContainerMemory:    c.GetContainerMemory(),
		ContainerPidsLimit: int(c.GetContainerPidsLimit()),
		ProxyListen:        c.GetProxyListen(),
		ProxyAdvertise:     c.GetProxyAdvertise(),
		CAFile:             c.GetCaFile(),
		InsecureSkipVerify: c.GetInsecureSkipVerify(),
		PollInterval:       c.GetPollInterval().AsDuration(),
		HeartbeatInterval:  c.GetHeartbeatInterval().AsDuration(),
		StopGrace:          c.GetStopGrace().AsDuration(),
		DrainTimeout:       c.GetDrainTimeout().AsDuration(),
	}
}

// NewRunner 构造执行节点；未启用 runner 角色时返回 nil（不校验 runner 配置：纯引擎部署不需要它）。
func NewRunner(roles conf.Roles, c *conf.Runner, v AgentVersion, logger *slog.Logger) (*RunnerNode, error) {
	if !roles.Has(conf.RoleRunner) {
		return nil, nil
	}
	node, err := runner.New(runnerConfig(c), string(v), logger)
	if err != nil {
		return nil, err
	}
	return &RunnerNode{node: node}, nil
}

// StopTimeout 进程的停机总时限：有 runner 角色时按执行节点配置算（排空 + 收尾宽限 + 余量），
// 否则 0 = 取 kit/bootstrap 的缺省。kratos 的 Stop ctx 短于它时，执行中的运行会在排空期内被打断。
func StopTimeout(roles conf.Roles, c *conf.Runner) (time.Duration, error) {
	if !roles.Has(conf.RoleRunner) {
		return 0, nil
	}
	return runner.StopTimeout(runnerConfig(c)), nil
}
