//go:build linux

package plugin

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// cgroup 用例需要一个已委派、已开放 memory / cpu / pids 控制器的 cgroup v2 目录，
// 由环境变量 PLUGIN_TEST_CGROUP 给出；没有则跳过。
func cgroupParent(t *testing.T) string {
	t.Helper()
	parent := os.Getenv("PLUGIN_TEST_CGROUP")
	if parent == "" {
		t.Skip("PLUGIN_TEST_CGROUP is not set")
	}
	return parent
}

func cgroupChildren(t *testing.T, parent string) []string {
	t.Helper()
	entries, err := os.ReadDir(parent)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range entries {
		if e.IsDir() {
			out = append(out, e.Name())
		}
	}
	return out
}

func TestCgroupEnforcesMemoryLimit(t *testing.T) {
	parent := cgroupParent(t)
	// 上一个管理器留下的子组在启动时清掉。
	if err := os.Mkdir(filepath.Join(parent, cgroupPrefix+"stale"), 0o750); err != nil {
		t.Fatal(err)
	}
	// 采样周期调得很长：杀进程的只能是内核。
	m := newTestManager(t, Options{CgroupParent: parent, RequireCgroup: true, SampleInterval: 1 << 40})
	if m.Isolation() != IsolationCgroup {
		t.Fatalf("isolation = %s", m.Isolation())
	}
	if kids := cgroupChildren(t, parent); len(kids) != 0 {
		t.Fatalf("stale cgroups not cleaned: %v", kids)
	}

	spec := selfSpec("boxed")
	spec.Limits = Limits{MemoryBytes: 96 << 20, CPUs: 0.5, PIDs: 64}
	mustLoad(t, m, spec)
	pid := pidOf(t, m, "alpha")

	kids := cgroupChildren(t, parent)
	if len(kids) != 1 {
		t.Fatalf("cgroups = %v", kids)
	}
	dir := filepath.Join(parent, kids[0])
	for file, want := range map[string]string{"memory.max": "100663296", "cpu.max": "50000 100000", "pids.max": "64"} {
		b, err := os.ReadFile(filepath.Join(dir, file)) //nolint:gosec // 测试自己建的 cgroup 目录
		if err != nil || strings.TrimSpace(string(b)) != want {
			t.Errorf("%s = %q (%v), want %q", file, strings.TrimSpace(string(b)), err, want)
		}
	}
	procs, err := os.ReadFile(filepath.Join(dir, "cgroup.procs")) //nolint:gosec // 测试自己建的 cgroup 目录
	if err != nil || !strings.Contains("\n"+string(procs), "\n"+call(t, m, "alpha", "pid", "")+"\n") {
		t.Fatalf("plugin process is not in its cgroup: %q (%v)", procs, err)
	}

	if _, err := m.Call(context.Background(), "alpha", "leak", nil); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("leaking call: %v", err)
	}
	eventually(t, "leaking process killed", func() bool { return processGone(pid) })
	eventually(t, "kernel kill recorded", func() bool {
		return strings.Contains(statusOf(t, m, "boxed").LastError, "killed by kernel")
	})
	eventually(t, "cgroup removed", func() bool { return len(cgroupChildren(t, parent)) == 0 })
}

func TestRequireCgroupRefusesToDegrade(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "rp")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	if _, err := NewManager(Options{Dir: dir, CgroupParent: "/nonexistent", RequireCgroup: true}); err == nil {
		t.Fatal("NewManager must fail when the required cgroup is unavailable")
	}
	if _, err := NewManager(Options{Dir: dir, RequireCgroup: true}); err == nil {
		t.Fatal("NewManager must fail when RequireCgroup is set without a parent")
	}
	// 不要求时降级，且失败的那两次没有留下目录锁。
	m, err := NewManager(Options{Dir: dir, CgroupParent: "/nonexistent"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = m.Close(context.Background()) }()
	if m.Isolation() != IsolationWatchdog {
		t.Fatalf("isolation = %s", m.Isolation())
	}
}

func TestParseKernelRelease(t *testing.T) {
	for release, want := range map[string][3]int{
		"5.15.0-91-generic": {5, 15, 1}, "6.1.0": {6, 1, 1}, "5.7": {5, 7, 1}, "4.18.0-553.el8.x86_64": {4, 18, 1},
		"7.0.12-linuxkit": {7, 0, 1}, "5.10-rc1": {5, 10, 1}, "garbage": {0, 0, 0}, "": {0, 0, 0}, "5.x": {0, 0, 0},
	} {
		major, minor, ok := parseKernelRelease(release)
		got := [3]int{major, minor, 0}
		if ok {
			got[2] = 1
		}
		if got != want {
			t.Errorf("parseKernelRelease(%q) = %v, want %v", release, got, want)
		}
	}
	if major, minor, ok := kernelVersion(); !ok || major < 3 {
		t.Fatalf("kernelVersion() = %d.%d ok=%v", major, minor, ok)
	}
}
