package runner

import (
	"io"
	"os/exec"
	"runtime"
	"sync"
	"syscall"
	"time"
)

// pipeDrainWait 子进程退出后等待输出管道读完的时长：正常情况下进程一退出管道即 EOF；若有脱离了进程组的
// 后代仍握着管道的写端，至多再等这么久就关闭管道。
const pipeDrainWait = 2 * time.Second

// procSpec 一个子进程的启动参数。env 是完整环境（不继承节点进程的环境）。
type procSpec struct {
	path   string
	args   []string
	dir    string
	env    []string
	stdout io.Writer
	stderr io.Writer
}

// proc 一个运行在独立进程组里的子进程：执行器本身（子进程方式），或容器运行时的客户端（容器方式）。
// 独立进程组让信号能一并送达它的全部后代，也让终端的 Ctrl-C 不会越过节点直接打到执行器上。
type proc struct {
	cmd  *exec.Cmd
	done chan struct{} // cmd.Wait 返回后关闭
	err  error         // cmd.Wait 的结果；done 关闭后可读

	// intr 向执行器发中断的办法（由沙箱给出）；once 保证至多发一次——执行器收到第二次中断会立即退出、
	// 不写状态。
	intr func(p *proc)
	once sync.Once
	// kill 强制结束的办法（由沙箱给出）；可重复调用。
	kill func(p *proc)
	// lingers 进程退出之后，它启动的执行器是否还在运行（容器方式：客户端退出不等于容器结束）。nil = 进程即
	// 执行器，不存在这种情况。由沙箱在启动后给出，done 关闭后才调用。
	lingers func() (bool, error)
}

// startProc 启动子进程。启动与等待都在同一个锁定了 OS 线程的 goroutine 里：Linux 的 Pdeathsig 在
// 「创建子进程的线程」退出时触发，线程必须活到子进程退出为止。
func startProc(spec procSpec, intr, kill func(p *proc)) (*proc, error) {
	cmd := exec.Command(spec.path, spec.args...) //nolint:gosec // 可执行文件来自节点配置，参数由平台构造
	cmd.Dir = spec.dir
	cmd.Env = spec.env
	cmd.Stdout = spec.stdout
	cmd.Stderr = spec.stderr
	cmd.SysProcAttr = sysProcAttr()
	cmd.WaitDelay = pipeDrainWait
	p := &proc{cmd: cmd, done: make(chan struct{}), intr: intr, kill: kill}
	started := make(chan error, 1)
	// 启动并等待进程退出的 goroutine：启动失败立即结束，否则进程退出（或被强制结束）即结束。
	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		if err := cmd.Start(); err != nil {
			started <- err
			return
		}
		started <- nil
		p.err = cmd.Wait()
		close(p.done)
	}()
	if err := <-started; err != nil {
		return nil, err
	}
	return p, nil
}

// signalGroup 向整个进程组发信号；进程组已不存在时是空操作。
func (p *proc) signalGroup(sig syscall.Signal) {
	_ = syscall.Kill(-p.cmd.Process.Pid, sig)
}

// interrupt 向执行器发一次中断（SIGINT）：执行器做完手头的资源、写完状态后以非零码退出。只生效一次。
func (p *proc) interrupt() {
	p.once.Do(func() { p.intr(p) })
}

// forceKill 强制结束并等进程退出。
func (p *proc) forceKill() {
	p.kill(p)
	<-p.done
}

// signaled 进程是否被信号结束。done 关闭后调用。
func (p *proc) signaled() bool {
	if p.cmd.ProcessState == nil {
		return false
	}
	ws, ok := p.cmd.ProcessState.Sys().(syscall.WaitStatus)
	return ok && ws.Signaled()
}

// exitCode 进程的退出码；被信号杀死或无法取得时为 -1。done 关闭后调用。
func (p *proc) exitCode() int {
	if p.cmd.ProcessState == nil {
		return -1
	}
	return p.cmd.ProcessState.ExitCode()
}
