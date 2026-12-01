//go:build !linux

package plugin

import (
	"errors"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
)

// sysProcAttr 插件进程的进程属性：独立进程组。Linux 以外没有 Pdeathsig：宿主被强杀后，
// 插件进程靠「标准输入关闭即退出」（Serve）自行结束。
func sysProcAttr(*cgroup) *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setpgid: true}
}

// sampleRSS 各进程当前的常驻内存（字节）；读不到的进程不在结果里。没有 /proc，借助 ps（仅开发环境）。
func sampleRSS(pids []int) map[int]int64 {
	out := make(map[int]int64, len(pids))
	if len(pids) == 0 {
		return out
	}
	list := make([]string, len(pids))
	for i, pid := range pids {
		list[i] = strconv.Itoa(pid)
	}
	cmd := exec.Command("/bin/ps", "-o", "pid=,rss=", "-p", strings.Join(list, ",")) //nolint:gosec // 参数全是数字
	cmd.Env = []string{"LC_ALL=C"}
	// 部分进程已退出时 ps 以非零码结束，但仍输出其余进程：不看错误，只解析输出。
	b, _ := cmd.Output()
	for _, line := range strings.Split(string(b), "\n") {
		f := strings.Fields(line)
		if len(f) != 2 {
			continue
		}
		pid, err1 := strconv.Atoi(f[0])
		kb, err2 := strconv.ParseInt(f[1], 10, 64)
		if err1 == nil && err2 == nil {
			out[pid] = kb << 10
		}
	}
	return out
}

// cgroup 仅 Linux 支持；这里是占位，方法全是空操作。
type cgroup struct{}

func prepareCgroupParent(string) error {
	return errors.New("plugin: cgroup isolation is only available on linux")
}

func newCgroup(string, string, Limits) (*cgroup, error) { return nil, nil }

func (c *cgroup) kill() {}

func (c *cgroup) oomKilled() bool { return false }

func (c *cgroup) remove() {}
