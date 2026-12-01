package plugin

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// 测试二进制自身充当插件：被管理器拉起时（环境里有握手标记）TestMain 转去执行 Serve。
// 环境变量 MODE 选择启动时的行为，VER 是 version 方法的返回值。
func TestMain(m *testing.M) {
	if os.Getenv(envMagic) == magicValue || (len(os.Args) == 2 && os.Args[1] == MetaFlag) {
		os.Exit(pluginMain())
	}
	if dir := os.Getenv("PLUGIN_TEST_HOST_DIR"); dir != "" {
		os.Exit(hostMain(dir))
	}
	os.Exit(m.Run())
}

func pluginMain() int {
	switch os.Getenv("MODE") {
	case "exit":
		return 7
	case "silent":
		time.Sleep(time.Hour)
		return 0
	}
	var leaked [][]byte
	h := func(ctx context.Context, method string, req []byte) ([]byte, error) {
		switch method {
		case "echo":
			return req, nil
		case "version":
			return []byte(os.Getenv("VER")), nil
		case "pid":
			return []byte(strconv.Itoa(os.Getpid())), nil
		case "env":
			return []byte(strings.Join(os.Environ(), "\n")), nil
		case "panic":
			panic("boom")
		case "crash":
			os.Exit(3)
		case "hang":
			time.Sleep(time.Hour)
		case "sleep":
			d, _ := time.ParseDuration(string(req))
			time.Sleep(d)
			return []byte("slept"), nil
		case "leak":
			for {
				chunk := make([]byte, 8<<20)
				for i := range chunk {
					chunk[i] = 1
				}
				leaked = append(leaked, chunk) //nolint:gosec // 故意泄漏到被杀为止
				time.Sleep(5 * time.Millisecond)
			}
		case "fail":
			return nil, &Error{Code: "quota", Message: "over quota", Retryable: true}
		case "plain_error":
			return nil, errors.New("something broke")
		case "big":
			n, _ := strconv.Atoi(string(req))
			return make([]byte, n), nil
		case "log":
			fmt.Println("hello from plugin")
			return nil, nil
		case "leak_secret":
			// 把请求原样打到标准输出与标准错误，再塞进错误信息：模拟调试时打印请求的插件。
			fmt.Println("debug request:", string(req))
			fmt.Fprintln(os.Stderr, "debug request:", string(req))
			return nil, &Error{Code: "auth", Message: "rejected credential " + string(req)}
		}
		return nil, &Error{Code: "unknown_method", Message: method}
	}
	var opts []ServeOption
	if meta := os.Getenv("META"); meta != "" || len(os.Args) == 2 {
		if meta == "" {
			meta = "printed"
		}
		opts = append(opts, WithMeta(map[string]string{"bundle": meta}))
	}
	if err := Serve(map[string]Handler{"alpha": h, "beta": h}, opts...); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

// hostMain 充当一个宿主进程：建管理器、拉起插件、把插件进程号写到标准输出，然后一直等着被杀。
func hostMain(dir string) int {
	m, err := NewManager(Options{Dir: dir, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if err := m.Load(context.Background(), selfSpec("orphan")); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	pid, err := m.Call(context.Background(), "alpha", "pid", nil)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	fmt.Println(string(pid))
	time.Sleep(time.Hour)
	return 0
}

var selfDigest = sync.OnceValues(func() (string, []byte) {
	f, err := os.Open(os.Args[0])
	if err != nil {
		panic(err)
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		panic(err)
	}
	sum := h.Sum(nil)
	return hex.EncodeToString(sum), sum
})

// selfSpec 以测试二进制为可执行文件的插件包，提供插件 alpha。
func selfSpec(name string, env ...string) Spec {
	sum, _ := selfDigest()
	return Spec{Name: name, Version: "1", Path: os.Args[0], SHA256: sum, Plugins: []string{"alpha"}, Env: env}
}

// fastPolicy 把故障处理的时间参数调小，测试不用等。
func fastPolicy(m *Manager) {
	m.pol.backoffBase = 5 * time.Millisecond
	m.pol.backoffMax = 20 * time.Millisecond
	m.pol.stopGrace = 2 * time.Second
}

type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func newTestManager(t testing.TB, o Options) *Manager {
	t.Helper()
	// t.TempDir 在 macOS 上太长，放不下 unix socket 路径。
	dir, err := os.MkdirTemp("/tmp", "rp")
	if err != nil {
		t.Fatal(err)
	}
	o.Dir = dir
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	if o.SampleInterval == 0 {
		o.SampleInterval = 20 * time.Millisecond
	}
	m, err := NewManager(o)
	if err != nil {
		_ = os.RemoveAll(dir)
		t.Fatal(err)
	}
	fastPolicy(m)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := m.Close(ctx); err != nil {
			t.Errorf("close: %v", err)
		}
		if n := m.live.Load(); n != 0 {
			t.Errorf("%d plugin processes still accounted after Close", n)
		}
		_ = os.RemoveAll(dir)
	})
	return m
}

func mustLoad(t testing.TB, m *Manager, spec Spec) {
	t.Helper()
	if err := m.Load(context.Background(), spec); err != nil {
		t.Fatalf("load %s: %v", spec.Name, err)
	}
}

func call(t testing.TB, m *Manager, plugin, method, req string) string {
	t.Helper()
	out, err := m.Call(context.Background(), plugin, method, []byte(req))
	if err != nil {
		t.Fatalf("call %s.%s: %v", plugin, method, err)
	}
	return string(out)
}

func pidOf(t testing.TB, m *Manager, plugin string) int {
	t.Helper()
	pid, err := strconv.Atoi(call(t, m, plugin, "pid", ""))
	if err != nil {
		t.Fatal(err)
	}
	return pid
}

func processGone(pid int) bool { return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) }

// eventually 反复执行 fn 直到它返回 true，至多等 5 秒。
func eventually(t testing.TB, what string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !fn() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for: %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func statusOf(t testing.TB, m *Manager, name string) Status {
	t.Helper()
	for _, s := range m.Status() {
		if s.Name == name {
			return s
		}
	}
	t.Fatalf("bundle %s not in status", name)
	return Status{}
}

func TestCallRoundTrip(t *testing.T) {
	m := newTestManager(t, Options{})
	spec := selfSpec("basic")
	spec.Plugins = []string{"beta", "alpha"}
	mustLoad(t, m, spec)

	if st := statusOf(t, m, "basic"); st.State != StateStopped || st.Starts != 0 {
		t.Fatalf("a freshly loaded bundle must not have a process yet: %+v", st)
	}
	if got := call(t, m, "alpha", "echo", "ping"); got != "ping" {
		t.Fatalf("echo = %q", got)
	}
	// 同一个包里的两个插件共用一个进程。
	if a, b := pidOf(t, m, "alpha"), pidOf(t, m, "beta"); a != b || a == os.Getpid() {
		t.Fatalf("alpha pid %d, beta pid %d, host pid %d", a, b, os.Getpid())
	}
	if st := statusOf(t, m, "basic"); st.State != StateRunning || st.Starts != 1 || st.PID == 0 {
		t.Fatalf("status = %+v", st)
	}

	if _, err := m.Call(context.Background(), "gamma", "echo", nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown plugin: %v", err)
	}
	if _, err := m.Call(context.Background(), "alpha", "Bad/Method", nil); err == nil {
		t.Fatal("invalid method name must be rejected")
	}
	var pe *Error
	if _, err := m.Call(context.Background(), "alpha", "fail", nil); !errors.As(err, &pe) || pe.Code != "quota" || !pe.Retryable {
		t.Fatalf("business error: %v", err)
	}
	if _, err := m.Call(context.Background(), "alpha", "plain_error", nil); !errors.As(err, &pe) || pe.Code != CodeInternal || pe.Message != "something broke" {
		t.Fatalf("plain error: %v", err)
	}
}

func TestHandlerPanicDoesNotKillProcess(t *testing.T) {
	m := newTestManager(t, Options{})
	mustLoad(t, m, selfSpec("panics"))
	before := pidOf(t, m, "alpha")
	var pe *Error
	if _, err := m.Call(context.Background(), "alpha", "panic", nil); !errors.As(err, &pe) || pe.Code != CodePanic {
		t.Fatalf("panic: %v", err)
	}
	if after := pidOf(t, m, "alpha"); after != before {
		t.Fatalf("process was replaced after a handler panic: %d → %d", before, after)
	}
}

func TestPluginDoesNotInheritHostEnvironment(t *testing.T) {
	t.Setenv("KRATOS_DATA_DATABASE_SOURCE", "postgres://secret")
	m := newTestManager(t, Options{})
	mustLoad(t, m, selfSpec("env", "REGION=cn"))
	env := call(t, m, "alpha", "env", "")
	if strings.Contains(env, "postgres://secret") || strings.Contains(env, "PATH=") {
		t.Fatalf("host environment leaked into the plugin:\n%s", env)
	}
	for _, want := range []string{"REGION=cn", "GOMAXPROCS=1", "GOMEMLIMIT="} {
		if !strings.Contains(env, want) {
			t.Fatalf("plugin environment lacks %s:\n%s", want, env)
		}
	}
}

func TestCrashIsIsolatedAndProcessRestarts(t *testing.T) {
	m := newTestManager(t, Options{})
	mustLoad(t, m, selfSpec("crashy"))
	first := pidOf(t, m, "alpha")

	if _, err := m.Call(context.Background(), "alpha", "crash", nil); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("call that crashed the process: %v", err)
	}
	eventually(t, "crashed process reaped", func() bool { return processGone(first) })
	// 退避期过后，下一次调用把它重新拉起。
	var second int
	eventually(t, "process restarted", func() bool {
		out, err := m.Call(context.Background(), "alpha", "pid", nil)
		if err != nil {
			if !errors.Is(err, ErrUnavailable) {
				t.Fatalf("unexpected error during backoff: %v", err)
			}
			return false
		}
		second, _ = strconv.Atoi(string(out))
		return true
	})
	if second == first {
		t.Fatal("pid unchanged after crash")
	}
	if st := statusOf(t, m, "crashy"); st.Starts != 2 || !strings.Contains(st.LastError, "crashed") {
		t.Fatalf("status = %+v", st)
	}
}

func TestRepeatedCrashesQuarantineTheBundle(t *testing.T) {
	m := newTestManager(t, Options{})
	m.pol.crashLimit = 3
	mustLoad(t, m, selfSpec("flaky"))
	mustLoad(t, m, func() Spec {
		s := selfSpec("healthy")
		s.Plugins = []string{"beta"}
		return s
	}())

	eventually(t, "bundle quarantined", func() bool {
		_, _ = m.Call(context.Background(), "alpha", "crash", nil)
		return statusOf(t, m, "flaky").State == StateQuarantined
	})
	start := time.Now()
	if _, err := m.Call(context.Background(), "alpha", "echo", nil); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("call to a quarantined bundle: %v", err)
	}
	if d := time.Since(start); d > 100*time.Millisecond {
		t.Fatalf("call to a quarantined bundle must fail fast, took %s", d)
	}
	// 别的包不受影响。
	if got := call(t, m, "beta", "echo", "ok"); got != "ok" {
		t.Fatalf("healthy bundle: %q", got)
	}
	// 重新加载清掉隔离状态。
	mustLoad(t, m, selfSpec("flaky"))
	if got := call(t, m, "alpha", "echo", "back"); got != "back" {
		t.Fatalf("after reload: %q", got)
	}
}

func TestStartFailureIsReported(t *testing.T) {
	m := newTestManager(t, Options{})
	mustLoad(t, m, selfSpec("dies", "MODE=exit"))
	if _, err := m.Call(context.Background(), "alpha", "echo", nil); !errors.Is(err, ErrUnavailable) || !strings.Contains(err.Error(), "before handshake") {
		t.Fatalf("process that exits at startup: %v", err)
	}

	silent := selfSpec("silent", "MODE=silent")
	silent.Plugins = []string{"beta"}
	silent.StartTimeout = 100 * time.Millisecond
	mustLoad(t, m, silent)
	if _, err := m.Call(context.Background(), "beta", "echo", nil); !errors.Is(err, ErrUnavailable) || !strings.Contains(err.Error(), "no handshake") {
		t.Fatalf("process that never handshakes: %v", err)
	}

	// 可执行文件没有提供声明的插件。
	missing := selfSpec("missing")
	missing.Plugins = []string{"gamma"}
	mustLoad(t, m, missing)
	if _, err := m.Call(context.Background(), "gamma", "echo", nil); !errors.Is(err, ErrUnavailable) || !strings.Contains(err.Error(), "does not provide") {
		t.Fatalf("undeclared plugin: %v", err)
	}
	if n := m.live.Load(); n != 0 {
		t.Fatalf("failed starts leaked %d process slots", n)
	}
}

func TestUnresponsiveProcessIsKilled(t *testing.T) {
	m := newTestManager(t, Options{})
	m.pol.hangThreshold = 2
	spec := selfSpec("hangs")
	spec.CallTimeout = 100 * time.Millisecond
	mustLoad(t, m, spec)
	first := pidOf(t, m, "alpha")

	for range 2 {
		if _, err := m.Call(context.Background(), "alpha", "hang", nil); !errors.Is(err, ErrTimeout) {
			t.Fatalf("hanging call: %v", err)
		}
	}
	eventually(t, "unresponsive process killed", func() bool { return processGone(first) })
	eventually(t, "kill reason recorded", func() bool {
		return strings.Contains(statusOf(t, m, "hangs").LastError, "unresponsive")
	})
	eventually(t, "process restarted", func() bool {
		_, err := m.Call(context.Background(), "alpha", "echo", nil)
		return err == nil
	})
}

func TestCallerCancellationIsNotBlamedOnThePlugin(t *testing.T) {
	m := newTestManager(t, Options{})
	m.pol.hangThreshold = 1
	mustLoad(t, m, selfSpec("slow"))
	pid := pidOf(t, m, "alpha")
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := m.Call(ctx, "alpha", "sleep", []byte("2s")); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrTimeout) {
		t.Fatalf("caller deadline: %v", err)
	}
	if got := pidOf(t, m, "alpha"); got != pid {
		t.Fatalf("process replaced after a caller-side timeout: %d → %d", pid, got)
	}
}

func TestMemoryLimitKillsProcess(t *testing.T) {
	m := newTestManager(t, Options{})
	if m.Isolation() != IsolationWatchdog {
		t.Fatalf("isolation = %s", m.Isolation())
	}
	spec := selfSpec("leaky")
	spec.Limits.MemoryBytes = 200 << 20
	mustLoad(t, m, spec)
	pid := pidOf(t, m, "alpha")

	if _, err := m.Call(context.Background(), "alpha", "leak", nil); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("leaking call: %v", err)
	}
	eventually(t, "leaking process killed", func() bool { return processGone(pid) })
	// 进程被回收与状态更新之间有一小段间隔。
	eventually(t, "kill reason recorded", func() bool {
		return strings.Contains(statusOf(t, m, "leaky").LastError, "memory limit exceeded")
	})
}

func TestHotReplaceLosesNoCalls(t *testing.T) {
	m := newTestManager(t, Options{})
	mustLoad(t, m, selfSpec("hot", "VER=1"))
	oldPID := pidOf(t, m, "alpha")

	// 替换期间持续调用；另有一个在旧进程上的慢调用，必须正常完成。
	var (
		wg       sync.WaitGroup
		failures atomic.Int64
		stop     = make(chan struct{})
	)
	for range 8 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := m.Call(context.Background(), "alpha", "version", nil); err != nil {
					failures.Add(1)
					t.Errorf("call during replace: %v", err)
					return
				}
			}
		})
	}
	slow := make(chan error, 1)
	wg.Go(func() {
		_, err := m.Call(context.Background(), "alpha", "sleep", []byte("300ms"))
		slow <- err
	})
	time.Sleep(50 * time.Millisecond)

	next := selfSpec("hot", "VER=2")
	next.Version = "2"
	mustLoad(t, m, next)
	if got := call(t, m, "alpha", "version", ""); got != "2" {
		t.Fatalf("version after replace = %q", got)
	}
	close(stop)
	wg.Wait()
	if err := <-slow; err != nil {
		t.Fatalf("in-flight call on the old process: %v", err)
	}
	if failures.Load() != 0 {
		t.Fatalf("%d calls failed during replace", failures.Load())
	}
	if !processGone(oldPID) {
		t.Fatal("old process still alive after Load returned")
	}
	if st := statusOf(t, m, "hot"); st.Version != "2" || st.State != StateRunning {
		t.Fatalf("status = %+v", st)
	}
}

func TestFailedReplaceKeepsOldVersion(t *testing.T) {
	m := newTestManager(t, Options{})
	mustLoad(t, m, selfSpec("keep", "VER=1"))
	pid := pidOf(t, m, "alpha")

	bad := selfSpec("keep", "MODE=exit")
	bad.Version = "2"
	bad.Plugins = []string{"alpha", "beta"}
	if err := m.Load(context.Background(), bad); err == nil || !strings.Contains(err.Error(), "keeping") {
		t.Fatalf("replace with a broken version: %v", err)
	}
	if got := pidOf(t, m, "alpha"); got != pid {
		t.Fatalf("old process was disturbed: %d → %d", pid, got)
	}
	if got := call(t, m, "alpha", "version", ""); got != "1" {
		t.Fatalf("version = %q", got)
	}
	// 失败的替换新登记的路由要撤回。
	if _, err := m.Call(context.Background(), "beta", "echo", nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("route added by the failed replace: %v", err)
	}
	// 可执行文件副本还在：进程崩溃后仍能重新拉起。
	_, _ = m.Call(context.Background(), "alpha", "crash", nil)
	eventually(t, "restart from the kept binary", func() bool {
		_, err := m.Call(context.Background(), "alpha", "echo", nil)
		return err == nil
	})
}

func TestAdmission(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	_, digest := selfDigest()
	m := newTestManager(t, Options{TrustedKeys: []ed25519.PublicKey{pub}})

	wrongSum := selfSpec("a")
	wrongSum.SHA256 = strings.Repeat("0", 64)
	wrongSum.Signature = ed25519.Sign(priv, digest)
	unsigned := selfSpec("b")
	_, otherPriv, _ := ed25519.GenerateKey(nil)
	wrongKey := selfSpec("c")
	wrongKey.Signature = ed25519.Sign(otherPriv, digest)
	reservedEnv := selfSpec("d", envMagic+"=x")
	reservedEnv.Signature = ed25519.Sign(priv, digest)
	badName := selfSpec("Bad-Name")
	for name, spec := range map[string]Spec{
		"sha256 mismatch": wrongSum, "missing signature": unsigned, "untrusted key": wrongKey,
		"reserved env": reservedEnv, "invalid name": badName,
	} {
		if err := m.Load(context.Background(), spec); err == nil {
			t.Errorf("%s: load must fail", name)
		}
	}
	if len(m.Status()) != 0 {
		t.Fatalf("rejected bundles were registered: %+v", m.Status())
	}
	if entries, _ := os.ReadDir(m.binDir); len(entries) != 0 {
		t.Fatalf("rejected binaries left behind: %v", entries)
	}

	signed := selfSpec("ok")
	signed.Signature = ed25519.Sign(priv, digest)
	mustLoad(t, m, signed)
	if got := call(t, m, "alpha", "echo", "signed"); got != "signed" {
		t.Fatalf("echo = %q", got)
	}
	// 另一个包不能再提供同名插件。
	dup := selfSpec("other")
	dup.Signature = signed.Signature
	if err := m.Load(context.Background(), dup); err == nil || !strings.Contains(err.Error(), "already provided") {
		t.Fatalf("duplicate plugin name: %v", err)
	}
}

func TestIdleProcessIsStoppedAndRestartedOnDemand(t *testing.T) {
	m := newTestManager(t, Options{})
	spec := selfSpec("idle")
	spec.IdleTimeout = 60 * time.Millisecond
	mustLoad(t, m, spec)
	pid := pidOf(t, m, "alpha")
	eventually(t, "idle process stopped", func() bool {
		return statusOf(t, m, "idle").State == StateStopped && processGone(pid)
	})
	if st := statusOf(t, m, "idle"); st.LastError != "" {
		t.Fatalf("idle stop must not count as a failure: %+v", st)
	}
	if got := pidOf(t, m, "alpha"); got == pid {
		t.Fatal("pid unchanged after idle stop")
	}
}

func TestProcessLimitEvictsIdleBundles(t *testing.T) {
	m := newTestManager(t, Options{MaxProcesses: 1})
	mustLoad(t, m, selfSpec("one"))
	two := selfSpec("two")
	two.Plugins = []string{"beta"}
	mustLoad(t, m, two)

	first := pidOf(t, m, "alpha")
	_ = pidOf(t, m, "beta") // 名额已满：先把空闲的 one 停掉
	if !processGone(first) || statusOf(t, m, "one").State != StateStopped {
		t.Fatalf("idle bundle was not evicted: %+v", m.Status())
	}
	if n := m.live.Load(); n != 1 {
		t.Fatalf("live processes = %d", n)
	}

	// 唯一的进程正忙：另一个包拉不起来，快速失败。
	busy := make(chan error, 1)
	go func() {
		_, err := m.Call(context.Background(), "beta", "sleep", []byte("300ms"))
		busy <- err
	}()
	eventually(t, "busy call in flight", func() bool { return statusOf(t, m, "two").Active == 1 })
	if _, err := m.Call(context.Background(), "alpha", "echo", nil); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("call beyond the process limit: %v", err)
	}
	if err := <-busy; err != nil {
		t.Fatalf("busy call: %v", err)
	}
}

func TestMessageSizeLimits(t *testing.T) {
	m := newTestManager(t, Options{})
	spec := selfSpec("sizes")
	spec.MaxRequestBytes = 1 << 10
	spec.MaxResponseBytes = 1 << 10
	mustLoad(t, m, spec)
	if _, err := m.Call(context.Background(), "alpha", "echo", make([]byte, 2<<10)); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("oversized request: %v", err)
	}
	if _, err := m.Call(context.Background(), "alpha", "big", []byte("4096")); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("oversized response: %v", err)
	}
	if got := call(t, m, "alpha", "big", "1024"); len(got) != 1024 {
		t.Fatalf("response at the limit: %d bytes", len(got))
	}
}

func TestConcurrencyLimit(t *testing.T) {
	m := newTestManager(t, Options{})
	spec := selfSpec("narrow")
	spec.MaxConcurrency = 2
	mustLoad(t, m, spec)
	_ = pidOf(t, m, "alpha")

	start := time.Now()
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if _, err := m.Call(context.Background(), "alpha", "sleep", []byte("100ms")); err != nil {
				t.Errorf("sleep: %v", err)
			}
		})
	}
	wg.Wait()
	// 4 个 100ms 的调用、并发 2：至少两轮。
	if d := time.Since(start); d < 190*time.Millisecond {
		t.Fatalf("4 calls finished in %s: concurrency limit not applied", d)
	}
	// 排队的调用随自己的 ctx 放弃。
	hold := make(chan struct{})
	for range 2 {
		wg.Go(func() {
			if _, err := m.Call(context.Background(), "alpha", "sleep", []byte("300ms")); err != nil {
				t.Errorf("sleep: %v", err)
			}
			<-hold
		})
	}
	eventually(t, "both slots busy", func() bool { return statusOf(t, m, "narrow").Active == 2 })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, err := m.Call(ctx, "alpha", "echo", nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("queued call: %v", err)
	}
	close(hold)
	wg.Wait()
}

func TestUnloadAndClose(t *testing.T) {
	m := newTestManager(t, Options{})
	mustLoad(t, m, selfSpec("gone"))
	keep := selfSpec("stays")
	keep.Plugins = []string{"beta"}
	mustLoad(t, m, keep)
	gonePID, staysPID := pidOf(t, m, "alpha"), pidOf(t, m, "beta")

	if err := m.Unload(context.Background(), "gone"); err != nil {
		t.Fatal(err)
	}
	if !processGone(gonePID) {
		t.Fatal("process alive after Unload")
	}
	if _, err := m.Call(context.Background(), "alpha", "echo", nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("call after unload: %v", err)
	}
	if err := m.Unload(context.Background(), "gone"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("second unload: %v", err)
	}
	if entries, _ := os.ReadDir(m.binDir); len(entries) != 1 {
		t.Fatalf("binaries after unload: %v", entries)
	}

	if err := m.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !processGone(staysPID) {
		t.Fatal("process alive after Close")
	}
	if _, err := m.Call(context.Background(), "beta", "echo", nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("call after close: %v", err)
	}
	if err := m.Load(context.Background(), selfSpec("late")); !errors.Is(err, ErrClosed) {
		t.Fatalf("load after close: %v", err)
	}
	if entries, _ := os.ReadDir(m.runDir); len(entries) != 0 {
		t.Fatalf("run dirs left behind: %v", entries)
	}
}

func TestDirIsExclusive(t *testing.T) {
	m := newTestManager(t, Options{})
	dir := strings.TrimSuffix(m.binDir, "/bin")
	if _, err := NewManager(Options{Dir: dir}); err == nil || !strings.Contains(err.Error(), "in use") {
		t.Fatalf("second manager on the same dir: %v", err)
	}
}

func TestPluginOutputGoesToHostLog(t *testing.T) {
	var buf logBuffer
	m := newTestManager(t, Options{Logger: slog.New(slog.NewTextHandler(&buf, nil))})
	mustLoad(t, m, selfSpec("chatty"))
	_ = call(t, m, "alpha", "log", "")
	eventually(t, "plugin output in host log", func() bool {
		return strings.Contains(buf.String(), "hello from plugin") && strings.Contains(buf.String(), "bundle=chatty")
	})
}

// 宿主进程被 SIGKILL（来不及做任何清理）之后，插件进程不能残留。
func TestPluginDiesWithHost(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "rp")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	host := exec.Command(os.Args[0]) //nolint:gosec // 测试二进制自身
	host.Env = append(os.Environ(), "PLUGIN_TEST_HOST_DIR="+dir)
	var out, stderr bytes.Buffer
	host.Stdout, host.Stderr = &lockedWriter{w: &out}, &stderr
	if err := host.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = host.Process.Kill(); _ = host.Wait() }()

	var pid int
	w := host.Stdout.(*lockedWriter)
	eventually(t, "host reports the plugin pid", func() bool {
		line := strings.TrimSpace(w.String())
		pid, _ = strconv.Atoi(line)
		return pid > 0
	})
	if processGone(pid) {
		t.Fatalf("plugin process %d is not running; host stderr: %s", pid, stderr.String())
	}
	if err := host.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = host.Wait()
	eventually(t, "plugin process exits after its host is killed", func() bool { return processGone(pid) })
}

type lockedWriter struct {
	mu sync.Mutex
	w  *bytes.Buffer
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

func (l *lockedWriter) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.String()
}

func TestServeRefusesManualExecution(t *testing.T) {
	if err := Serve(map[string]Handler{"alpha": nil}); !errors.Is(err, ErrNotLaunchedByHost) {
		t.Fatalf("Serve outside a host: %v", err)
	}
}

func TestValidNameMatchesPattern(t *testing.T) {
	for _, s := range []string{"", "a", "a_1", "1a", "A", "a-b", "a/b", "_a", strings.Repeat("a", 64), strings.Repeat("a", 65), "é"} {
		if got, want := validName(s), namePattern.MatchString(s); got != want {
			t.Errorf("validName(%q) = %v, pattern says %v", s, got, want)
		}
	}
}

// BenchmarkCall 一次本机调用的往返开销（1KB 请求原样返回）。
func BenchmarkCall(b *testing.B) {
	m := newTestManager(b, Options{})
	spec := selfSpec("bench")
	spec.MaxConcurrency = 64
	mustLoad(b, m, spec)
	req := bytes.Repeat([]byte("x"), 1<<10)
	_ = call(b, m, "alpha", "echo", "warm")
	b.SetBytes(int64(len(req)))
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := m.Call(context.Background(), "alpha", "echo", req); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// 进程反复崩溃、重启、空闲回收之后，宿主不能残留文件描述符（管道、监听 socket、连接）。
func TestNoDescriptorLeakAcrossRestarts(t *testing.T) {
	openFDs := func() int {
		entries, err := os.ReadDir("/dev/fd")
		if err != nil {
			t.Skipf("cannot list descriptors: %v", err)
		}
		return len(entries)
	}
	m := newTestManager(t, Options{})
	m.pol.crashLimit = 1 << 30
	mustLoad(t, m, selfSpec("cycle"))
	_ = pidOf(t, m, "alpha")
	if err := m.Unload(context.Background(), "cycle"); err != nil {
		t.Fatal(err)
	}
	before := openFDs()
	for range 10 {
		mustLoad(t, m, selfSpec("cycle"))
		_, _ = m.Call(context.Background(), "alpha", "crash", nil)
		eventually(t, "restart", func() bool {
			_, err := m.Call(context.Background(), "alpha", "echo", nil)
			return err == nil
		})
		if err := m.Unload(context.Background(), "cycle"); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "descriptors released", func() bool { return openFDs() <= before })
}

func TestDisableAndEnable(t *testing.T) {
	m := newTestManager(t, Options{})
	mustLoad(t, m, selfSpec("toggle"))
	other := selfSpec("other")
	other.Plugins = []string{"beta"}
	mustLoad(t, m, other)
	pid := pidOf(t, m, "alpha")

	// 停用时在途的调用要正常完成。
	inflight := make(chan error, 1)
	go func() {
		_, err := m.Call(context.Background(), "alpha", "sleep", []byte("200ms"))
		inflight <- err
	}()
	eventually(t, "call in flight", func() bool { return statusOf(t, m, "toggle").Active == 1 })
	if err := m.Disable(context.Background(), "toggle"); err != nil {
		t.Fatal(err)
	}
	if err := <-inflight; err != nil {
		t.Fatalf("in-flight call during disable: %v", err)
	}
	if !processGone(pid) {
		t.Fatal("process alive after Disable")
	}
	if st := statusOf(t, m, "toggle"); st.State != StateDisabled || st.PID != 0 || st.LastError != "" {
		t.Fatalf("status = %+v", st)
	}
	for _, do := range []func() error{
		func() error { _, err := m.Call(context.Background(), "alpha", "echo", nil); return err },
		func() error { return m.Warm(context.Background(), "toggle") },
		func() error { return m.Restart(context.Background(), "toggle") },
	} {
		if err := do(); !errors.Is(err, ErrDisabled) || errors.Is(err, ErrUnavailable) {
			t.Fatalf("operation on a disabled bundle: %v", err)
		}
	}
	if err := m.Disable(context.Background(), "toggle"); err != nil {
		t.Fatalf("second disable: %v", err)
	}
	// 别的包不受影响；停用不占进程。
	if got := call(t, m, "beta", "echo", "ok"); got != "ok" {
		t.Fatalf("other bundle: %q", got)
	}
	if n := m.live.Load(); n != 1 {
		t.Fatalf("live processes = %d", n)
	}
	// 停用期间换版本：仍是停用，启用后用的是新版本。
	next := selfSpec("toggle", "VER=2")
	next.Version = "2"
	mustLoad(t, m, next)
	if st := statusOf(t, m, "toggle"); st.State != StateDisabled || st.Version != "2" {
		t.Fatalf("status after replace while disabled = %+v", st)
	}

	if err := m.Enable(context.Background(), "toggle"); err != nil {
		t.Fatal(err)
	}
	if st := statusOf(t, m, "toggle"); st.State != StateStopped {
		t.Fatalf("status after enable = %+v", st)
	}
	if got := call(t, m, "alpha", "version", ""); got != "2" {
		t.Fatalf("version after enable = %q", got)
	}
	if got := pidOf(t, m, "alpha"); got == pid {
		t.Fatal("pid unchanged after disable / enable")
	}

	for _, do := range []func(context.Context, string) error{m.Disable, m.Enable, m.Restart} {
		if err := do(context.Background(), "nope"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("unknown bundle: %v", err)
		}
	}
}

func TestEnableClearsQuarantine(t *testing.T) {
	m := newTestManager(t, Options{})
	m.pol.crashLimit = 2
	mustLoad(t, m, selfSpec("sick"))
	eventually(t, "bundle quarantined", func() bool {
		_, _ = m.Call(context.Background(), "alpha", "crash", nil)
		return statusOf(t, m, "sick").State == StateQuarantined
	})
	if err := m.Enable(context.Background(), "sick"); err != nil {
		t.Fatal(err)
	}
	if got := call(t, m, "alpha", "echo", "well"); got != "well" {
		t.Fatalf("after enable: %q", got)
	}
}

func TestRestartLosesNoCalls(t *testing.T) {
	m := newTestManager(t, Options{})
	mustLoad(t, m, selfSpec("again"))

	// 没有进程时 Restart 就是拉起。
	if err := m.Restart(context.Background(), "again"); err != nil {
		t.Fatal(err)
	}
	st := statusOf(t, m, "again")
	if st.State != StateRunning || st.Starts != 1 {
		t.Fatalf("status after first restart = %+v", st)
	}
	oldPID := st.PID

	var (
		wg   sync.WaitGroup
		stop = make(chan struct{})
	)
	for range 8 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := m.Call(context.Background(), "alpha", "echo", nil); err != nil {
					t.Errorf("call during restart: %v", err)
					return
				}
			}
		})
	}
	slow := make(chan error, 1)
	go func() {
		_, err := m.Call(context.Background(), "alpha", "sleep", []byte("200ms"))
		slow <- err
	}()
	time.Sleep(30 * time.Millisecond)
	if err := m.Restart(context.Background(), "again"); err != nil {
		t.Fatal(err)
	}
	close(stop)
	wg.Wait()
	if err := <-slow; err != nil {
		t.Fatalf("in-flight call on the old process: %v", err)
	}
	if !processGone(oldPID) {
		t.Fatal("old process alive after Restart returned")
	}
	if st := statusOf(t, m, "again"); st.PID == oldPID || st.Starts != 2 || st.State != StateRunning {
		t.Fatalf("status after restart = %+v", st)
	}
	if n := m.live.Load(); n != 1 {
		t.Fatalf("live processes = %d", n)
	}

	// 崩溃后的退避期里，Restart 立即拉起并清掉状态。
	_, _ = m.Call(context.Background(), "alpha", "crash", nil)
	eventually(t, "crash recorded", func() bool { return statusOf(t, m, "again").LastError != "" })
	if err := m.Restart(context.Background(), "again"); err != nil {
		t.Fatal(err)
	}
	if st := statusOf(t, m, "again"); st.State != StateRunning || st.LastError != "" {
		t.Fatalf("status after restart from backoff = %+v", st)
	}
}

// Verify 收到进程实际注册的插件名与自描述；拒绝即握手失败。
func TestVerifyReceivesHandshake(t *testing.T) {
	m := newTestManager(t, Options{})
	var got Handshake
	spec := selfSpec("described", "META=described_pack")
	spec.Verify = func(h Handshake) error {
		got = h
		return nil
	}
	mustLoad(t, m, spec)
	_ = pidOf(t, m, "alpha")
	if strings.Join(got.Plugins, ",") != "alpha,beta" || string(got.Meta) != `{"bundle":"described_pack"}` {
		t.Fatalf("handshake = %v %s", got.Plugins, got.Meta)
	}

	// 没有自描述的插件：Meta 为 nil，由 Verify 决定收不收。
	plain := selfSpec("plain")
	plain.Plugins = []string{"beta"}
	plain.Verify = func(h Handshake) error {
		if h.Meta != nil {
			return errors.New("unexpected meta")
		}
		return errors.New("meta is required")
	}
	mustLoad(t, m, plain)
	if _, err := m.Call(context.Background(), "beta", "echo", nil); !errors.Is(err, ErrUnavailable) || !strings.Contains(err.Error(), "handshake rejected: meta is required") {
		t.Fatalf("call to a bundle whose handshake is rejected: %v", err)
	}
	if n := m.live.Load(); n != 1 {
		t.Fatalf("live processes = %d", n)
	}
}

// Probe：Load 立即拉起并握手，失败不留下任何登记。
func TestProbeOnLoad(t *testing.T) {
	m := newTestManager(t, Options{})
	reject := errors.New("manifest mismatch")
	bad := selfSpec("probed", "VER=bad")
	bad.Probe = true
	bad.Verify = func(Handshake) error { return reject }
	if err := m.Load(context.Background(), bad); !errors.Is(err, reject) {
		t.Fatalf("probe of a rejected bundle: %v", err)
	}
	if len(m.Status()) != 0 || m.live.Load() != 0 {
		t.Fatalf("a failed probe must leave nothing behind: %+v, live %d", m.Status(), m.live.Load())
	}
	if _, err := m.Call(context.Background(), "alpha", "echo", nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("call after a failed probe: %v", err)
	}
	if entries, _ := os.ReadDir(m.binDir); len(entries) != 0 {
		t.Fatalf("binary left behind: %v", entries)
	}

	// 通过预检：登记生效，预检用的进程已经停掉（按需拉起），不占进程名额。
	good := selfSpec("probed", "VER=1")
	good.Probe = true
	mustLoad(t, m, good)
	if st := statusOf(t, m, "probed"); st.State != StateStopped || st.Starts != 0 || m.live.Load() != 0 {
		t.Fatalf("status after a probed load = %+v, live %d", st, m.live.Load())
	}
	pid := pidOf(t, m, "alpha")

	// 正在运行的包带预检替换：新进程直接接替，不用再等一次冷启动。
	hot := selfSpec("probed", "VER=1b")
	hot.Probe = true
	mustLoad(t, m, hot)
	if st := statusOf(t, m, "probed"); st.State != StateRunning || st.PID == pid || m.live.Load() != 1 {
		t.Fatalf("status after replacing a running bundle = %+v, live %d", st, m.live.Load())
	}
	pid = statusOf(t, m, "probed").PID

	// 未运行的包换版本时预检失败：旧规格保留，下次调用拉起的仍是旧版本。
	spec := good
	spec.IdleTimeout = 0
	if err := m.Disable(context.Background(), "probed"); err != nil {
		t.Fatal(err)
	}
	if err := m.Enable(context.Background(), "probed"); err != nil {
		t.Fatal(err)
	}
	if !processGone(pid) {
		t.Fatal("process alive after disable")
	}
	worse := selfSpec("probed", "MODE=exit")
	worse.Version, worse.Probe = "2", true
	if err := m.Load(context.Background(), worse); err == nil || !strings.Contains(err.Error(), "keeping") {
		t.Fatalf("probe of a broken upgrade: %v", err)
	}
	if got := call(t, m, "alpha", "version", ""); got != "1b" {
		t.Fatalf("version after a failed probe = %q", got)
	}
	if n := m.live.Load(); n != 1 {
		t.Fatalf("live processes = %d", n)
	}

	// 停用中的包也预检，但不留进程。
	if err := m.Disable(context.Background(), "probed"); err != nil {
		t.Fatal(err)
	}
	next := selfSpec("probed", "VER=3")
	next.Version, next.Probe = "3", true
	mustLoad(t, m, next)
	if st := statusOf(t, m, "probed"); st.State != StateDisabled || st.Version != "3" || m.live.Load() != 0 {
		t.Fatalf("status after probing a disabled bundle = %+v, live %d", st, m.live.Load())
	}
}

// 预检要占进程名额：名额已满且没有空闲进程时 Load 失败，不越过上限。
func TestProbeRespectsProcessLimit(t *testing.T) {
	m := newTestManager(t, Options{MaxProcesses: 1})
	mustLoad(t, m, selfSpec("busy"))
	hold := make(chan error, 1)
	go func() {
		_, err := m.Call(context.Background(), "alpha", "sleep", []byte("400ms"))
		hold <- err
	}()
	eventually(t, "busy call in flight", func() bool { return statusOf(t, m, "busy").Active == 1 })
	probe := selfSpec("late")
	probe.Plugins, probe.Probe = []string{"beta"}, true
	if err := m.Load(context.Background(), probe); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("probe beyond the process limit: %v", err)
	}
	if err := <-hold; err != nil {
		t.Fatal(err)
	}
	// 空闲之后可以：先把空闲的那个停掉；预检完自己也停掉。
	mustLoad(t, m, probe)
	if n := m.live.Load(); n != 0 {
		t.Fatalf("live processes = %d", n)
	}
}

// 名额已满时逐个尝试空闲的进程：空闲最久的那个正被别的操作占着，就淘汰下一个，而不是报「已满」。
func TestEvictionSkipsBundlesThatAreBusyWithAnotherOperation(t *testing.T) {
	m := newTestManager(t, Options{MaxProcesses: 2})
	for _, name := range []string{"alpha", "beta"} {
		spec := selfSpec("pack_" + name)
		spec.Plugins = []string{name}
		mustLoad(t, m, spec)
	}
	_ = pidOf(t, m, "alpha") // alpha 先用，空闲最久
	betaPID := pidOf(t, m, "beta")

	m.mu.RLock()
	oldest := m.bundles["pack_alpha"]
	m.mu.RUnlock()
	if !oldest.tryLock() { // 模拟：空闲最久的包正在被替换 / 重启
		t.Fatal("cannot take the operation lock")
	}
	evicted := m.evictIdle(context.Background(), nil)
	oldest.unlock()
	if !evicted {
		t.Fatal("eviction gave up although another idle process was available")
	}
	if !processGone(betaPID) || statusOf(t, m, "pack_alpha").State != StateRunning || statusOf(t, m, "pack_beta").State != StateStopped {
		t.Fatalf("wrong victim: %+v", m.Status())
	}
	// 没有空闲的了（剩下的那个被占着）：如实返回 false。
	if !oldest.tryLock() {
		t.Fatal("cannot take the operation lock")
	}
	defer oldest.unlock()
	if m.evictIdle(context.Background(), nil) {
		t.Fatal("eviction reported success with nothing to evict")
	}
}

// 以 MetaFlag 执行插件程序：打印自描述，不提供服务。
func TestMetaFlagPrintsMeta(t *testing.T) {
	cmd := exec.Command(os.Args[0], MetaFlag) //nolint:gosec // 测试二进制自身
	cmd.Env = []string{}
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("run with %s: %v", MetaFlag, err)
	}
	if strings.TrimSpace(string(out)) != "{\n  \"bundle\": \"printed\"\n}" {
		t.Fatalf("output = %q", out)
	}
}

// 调用里的敏感值不进宿主日志，也不随插件的错误信息传出去；没带 WithSecrets 的调用不受影响。
func TestSecretsAreRedactedFromOutputAndErrors(t *testing.T) {
	var buf logBuffer
	m := newTestManager(t, Options{Logger: slog.New(slog.NewTextHandler(&buf, nil))})
	mustLoad(t, m, selfSpec("leaky_logs"))
	const secret = "AKIA-very-secret-key"

	ctx := WithSecrets(context.Background(), secret, "ab") // 太短的值不处理
	var pe *Error
	if _, err := m.Call(ctx, "alpha", "leak_secret", []byte(secret)); !errors.As(err, &pe) || pe.Message != "rejected credential "+redactMask {
		t.Fatalf("error from a plugin that echoes the credential: %v", err)
	}
	eventually(t, "plugin output logged", func() bool { return strings.Count(buf.String(), "debug request:") >= 2 })
	if strings.Contains(buf.String(), secret) {
		t.Fatalf("secret leaked into the host log:\n%s", buf.String())
	}
	if strings.Count(buf.String(), redactMask) < 2 {
		t.Fatalf("expected the secret to be masked in both streams:\n%s", buf.String())
	}

	// 没有声明敏感值的调用：原样记录、原样返回。
	if _, err := m.Call(context.Background(), "alpha", "leak_secret", []byte("plain-value-123")); !errors.As(err, &pe) || !strings.HasSuffix(pe.Message, "plain-value-123") {
		t.Fatalf("call without secrets: %v", err)
	}
	eventually(t, "plain output logged", func() bool { return strings.Contains(buf.String(), "plain-value-123") })
}

func TestWithSecretsAndRedactor(t *testing.T) {
	ctx := WithSecrets(context.Background(), "", "abc", "first-secret")
	ctx = WithSecrets(ctx, "second-secret")
	if got := Secrets(ctx); len(got) != 2 || got[0] != "first-secret" || got[1] != "second-secret" {
		t.Fatalf("secrets = %v", got)
	}
	if Secrets(context.Background()) != nil || Secrets(WithSecrets(context.Background(), "abc")) != nil {
		t.Fatal("no secrets expected")
	}

	var r redactor
	if got := r.redact("nothing to hide"); got != "nothing to hide" {
		t.Fatalf("redact without secrets = %q", got)
	}
	release1 := r.hold([]string{"tok-1111"})
	release2 := r.hold([]string{"tok-1111", "tok-2222"})
	if got := r.redact("a tok-1111 b tok-2222 c tok-1111"); got != "a ****** b ****** c ******" {
		t.Fatalf("redact = %q", got)
	}
	release2()
	// tok-1111 还有一个在途调用在用；tok-2222 刚结束，仍在保留期内。
	if got := r.redact("tok-1111 tok-2222"); got != "****** ******" {
		t.Fatalf("redact after one release = %q", got)
	}
	release1()
	r.mu.Lock()
	for s := range r.recent {
		r.recent[s] = time.Now().Add(-time.Second) // 让保留期过去
	}
	r.mu.Unlock()
	if got := r.redact("tok-1111 tok-2222"); got != "tok-1111 tok-2222" {
		t.Fatalf("redact after the linger period = %q", got)
	}
	if len(r.active) != 0 || len(r.recent) != 0 {
		t.Fatalf("redactor kept secrets: %v %v", r.active, r.recent)
	}
}

// 签名连同附加内容一起覆盖：内容对得上才加载；只签了摘要的签名在要求附加内容时不通用，反之亦然。
func TestSignatureCoversSignedContext(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	_, digest := selfDigest()
	m := newTestManager(t, Options{TrustedKeys: []ed25519.PublicKey{pub}})
	manifest := []byte(`{"bundle":"signed_pack","version":"1"}`)
	withContext := ed25519.Sign(priv, SignedMessage(digest, manifest))
	digestOnly := ed25519.Sign(priv, digest)

	spec := func(sig, context []byte) Spec {
		s := selfSpec("signed_pack")
		s.Signature, s.SignedContext = sig, context
		return s
	}
	for name, s := range map[string]Spec{
		"context was modified":               spec(withContext, []byte(`{"bundle":"signed_pack","version":"2"}`)),
		"context signature without context":  spec(withContext, nil),
		"digest-only signature with context": spec(digestOnly, manifest),
	} {
		if err := m.Load(context.Background(), s); err == nil || !strings.Contains(err.Error(), "signature not verified") {
			t.Errorf("%s: %v", name, err)
		}
	}
	if len(m.Status()) != 0 {
		t.Fatalf("rejected bundles were registered: %+v", m.Status())
	}
	mustLoad(t, m, spec(withContext, manifest))
	if got := call(t, m, "alpha", "echo", "ok"); got != "ok" {
		t.Fatalf("echo = %q", got)
	}

	if !bytes.Equal(SignedMessage(digest, nil), digest) || bytes.Equal(SignedMessage(digest, manifest), digest) ||
		bytes.Equal(SignedMessage(digest, manifest), SignedMessage(digest, []byte("other"))) || len(SignedMessage(digest, manifest)) != 32 {
		t.Fatal("SignedMessage must be the digest without context and a distinct 32-byte hash with it")
	}
}
