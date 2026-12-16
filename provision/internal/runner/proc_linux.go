//go:build linux

package runner

import "syscall"

// sysProcAttr 子进程的进程属性：独立进程组；节点进程死亡（含被 SIGKILL）时内核向子进程发 SIGKILL。
// Pdeathsig 绑定的是「创建子进程的那个 OS 线程」：startProc 在锁定了 OS 线程的 goroutine 里启动并等待子进程。
func sysProcAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
}
