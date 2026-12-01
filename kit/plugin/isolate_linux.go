//go:build linux

package plugin

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// cgroupPrefix 管理器建的子组的目录名前缀；启动时清理 CgroupParent 下带这个前缀的遗留子组。
const cgroupPrefix = "rp-"

// cgroupControllers 需要的控制器。
var cgroupControllers = []string{"memory", "cpu", "pids"}

// sysProcAttr 插件进程的进程属性：独立进程组；宿主进程死亡（含被 SIGKILL）时内核向它发 SIGKILL；
// 给了 cgroup 时在创建的那一刻就放进去（没有「先启动再迁移」的空窗）。
// Pdeathsig 绑定创建子进程的 OS 线程：startProcess 在锁定了线程的 goroutine 里启动并等待子进程。
func sysProcAttr(cg *cgroup) *syscall.SysProcAttr {
	attr := &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
	if cg != nil {
		attr.UseCgroupFD = true
		attr.CgroupFD = int(cg.fd.Fd())
	}
	return attr
}

// sampleRSS 各进程当前的常驻内存（字节）；读不到的进程不在结果里。
func sampleRSS(pids []int) map[int]int64 {
	out := make(map[int]int64, len(pids))
	page := int64(os.Getpagesize())
	for _, pid := range pids {
		b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/statm")
		if err != nil {
			continue
		}
		// statm：总页数 常驻页数 ……
		f := bytes.Fields(b)
		if len(f) < 2 {
			continue
		}
		if n, err := strconv.ParseInt(string(f[1]), 10, 64); err == nil {
			out[pid] = n * page
		}
	}
	return out
}

// cgroup 一个插件进程的 cgroup v2 子组。
type cgroup struct {
	dir string
	fd  *os.File
}

// prepareCgroupParent 核对 parent 是可用的 cgroup v2 目录并已向子组开放所需控制器，然后清理遗留子组
// （上一个管理器异常退出时留下的，连同里面还活着的进程）。
func prepareCgroupParent(parent string) error {
	// 插件进程是「创建时直接放进 cgroup」的（clone3 + CLONE_INTO_CGROUP），内核 5.7 起才支持；
	// 更早的内核上每次拉起都会失败，不如在这里就说清楚。
	if major, minor, ok := kernelVersion(); ok && (major < 5 || (major == 5 && minor < 7)) {
		return fmt.Errorf("plugin: cgroup isolation needs Linux 5.7 or newer (this kernel is %d.%d)", major, minor)
	}
	enabled, err := os.ReadFile(filepath.Join(parent, "cgroup.subtree_control")) //nolint:gosec // 路径来自宿主配置
	if err != nil {
		return fmt.Errorf("plugin: %s is not a cgroup v2 directory: %w", parent, err)
	}
	have := strings.Fields(string(enabled))
	for _, c := range cgroupControllers {
		found := false
		for _, h := range have {
			found = found || h == c
		}
		if !found {
			return fmt.Errorf("plugin: cgroup controller %q is not enabled in %s/cgroup.subtree_control", c, parent)
		}
	}
	entries, err := os.ReadDir(parent)
	if err != nil {
		return fmt.Errorf("plugin: read cgroup parent: %w", err)
	}
	for _, e := range entries {
		if e.IsDir() && strings.HasPrefix(e.Name(), cgroupPrefix) {
			stale := &cgroup{dir: filepath.Join(parent, e.Name())}
			stale.kill()
			stale.remove()
		}
	}
	// 试建一个子组，确认确有写权限。
	probe := filepath.Join(parent, cgroupPrefix+"probe")
	if err := os.Mkdir(probe, 0o750); err != nil {
		return fmt.Errorf("plugin: cgroup parent is not writable: %w", err)
	}
	return os.Remove(probe)
}

// newCgroup 在 parent 下建子组 name 并写入上限。
func newCgroup(parent, name string, l Limits) (*cgroup, error) {
	c := &cgroup{dir: filepath.Join(parent, cgroupPrefix+name)}
	if err := os.Mkdir(c.dir, 0o750); err != nil {
		return nil, fmt.Errorf("plugin: create cgroup: %w", err)
	}
	quota := max(int64(l.CPUs*100000), 1000)
	settings := []struct {
		file, value string
		optional    bool
	}{
		{"memory.max", strconv.FormatInt(l.MemoryBytes, 10), false},
		// 不许换出：否则超限的进程不会被杀，只会拖慢整机。未启用交换的内核没有这个文件。
		{"memory.swap.max", "0", true},
		// 内存耗尽时整组一起杀，不留半死的后代。
		{"memory.oom.group", "1", true},
		{"cpu.max", strconv.FormatInt(quota, 10) + " 100000", false},
		{"pids.max", strconv.Itoa(l.PIDs), false},
	}
	for _, s := range settings {
		err := os.WriteFile(filepath.Join(c.dir, s.file), []byte(s.value), 0o600)
		if err != nil && (!s.optional || !errors.Is(err, os.ErrNotExist)) {
			c.remove()
			return nil, fmt.Errorf("plugin: set cgroup %s: %w", s.file, err)
		}
	}
	fd, err := os.Open(c.dir)
	if err != nil {
		c.remove()
		return nil, fmt.Errorf("plugin: open cgroup: %w", err)
	}
	c.fd = fd
	return c, nil
}

// kill 杀掉组内全部进程。
func (c *cgroup) kill() {
	if c == nil {
		return
	}
	if os.WriteFile(filepath.Join(c.dir, "cgroup.kill"), []byte("1"), 0o600) == nil {
		return
	}
	// 5.14 之前的内核没有 cgroup.kill：逐个发信号。
	b, err := os.ReadFile(filepath.Join(c.dir, "cgroup.procs"))
	if err != nil {
		return
	}
	for _, f := range bytes.Fields(b) {
		if pid, err := strconv.Atoi(string(f)); err == nil && pid > 1 {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
	}
}

// oomKilled 组内是否有进程因内存超限被内核杀死。
func (c *cgroup) oomKilled() bool {
	if c == nil {
		return false
	}
	b, err := os.ReadFile(filepath.Join(c.dir, "memory.events"))
	if err != nil {
		return false
	}
	for _, line := range strings.Split(string(b), "\n") {
		if v, ok := strings.CutPrefix(line, "oom_kill "); ok {
			return strings.TrimSpace(v) != "0"
		}
	}
	return false
}

// remove 删除子组。组内进程被杀之后要等内核回收完才删得掉，所以重试一小段时间。
func (c *cgroup) remove() {
	if c == nil {
		return
	}
	if c.fd != nil {
		_ = c.fd.Close()
	}
	for range 100 {
		err := os.Remove(c.dir)
		if err == nil || errors.Is(err, os.ErrNotExist) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// kernelVersion 内核的主、次版本号；取不到返回 ok=false（不据此拒绝）。
func kernelVersion() (major, minor int, ok bool) {
	var u syscall.Utsname
	if syscall.Uname(&u) != nil {
		return 0, 0, false
	}
	release := make([]byte, 0, len(u.Release))
	for _, c := range u.Release {
		if c == 0 {
			break
		}
		release = append(release, byte(c)) //nolint:gosec // 内核版本串是 ASCII
	}
	return parseKernelRelease(string(release))
}

// parseKernelRelease 从 "5.15.0-91-generic" 这样的版本串里取出主、次版本号。
func parseKernelRelease(release string) (major, minor int, ok bool) {
	parts := strings.SplitN(release, ".", 3)
	if len(parts) < 2 {
		return 0, 0, false
	}
	major, err := strconv.Atoi(parts[0])
	if err != nil {
		return 0, 0, false
	}
	digits := parts[1]
	for i, c := range digits {
		if c < '0' || c > '9' {
			digits = digits[:i]
			break
		}
	}
	if minor, err = strconv.Atoi(digits); err != nil {
		return 0, 0, false
	}
	return major, minor, true
}
