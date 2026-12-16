//go:build !linux

package runner

import "syscall"

// sysProcAttr 子进程的进程属性：独立进程组。Linux 以外没有 Pdeathsig：节点进程被强杀后子进程会残留
// （子进程方式只用于开发；容器方式由下次启动时的残留容器清理兜底）。
func sysProcAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setpgid: true}
}
