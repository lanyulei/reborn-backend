package runner

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

const testImage = "registry.internal/reborn/tofu@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func TestNewValidatesConfig(t *testing.T) {
	executor := writeFakeExecutor(t)
	base := func() Config {
		return Config{EngineURL: "https://engine.internal:8101", Token: testToken, WorkDir: shortWorkDir(t), ExecutorPath: executor, AllowNoContainer: true}
	}
	logger := slog.New(slog.DiscardHandler)
	if _, err := New(base(), "", logger); err != nil {
		t.Fatalf("valid config refused: %v", err)
	}
	cases := []struct {
		name   string
		mutate func(c *Config)
		want   string
	}{
		{"engine url", func(c *Config) { c.EngineURL = "ftp://x" }, "engine url"},
		{"engine url with credentials", func(c *Config) { c.EngineURL = "https://u:p@x" }, "engine url"},
		{"token", func(c *Config) { c.Token = "not-a-token" }, "token"},
		{"work dir", func(c *Config) { c.WorkDir = "" }, "work dir"},
		{"work dir with colon", func(c *Config) { c.WorkDir = "/tmp/a:b" }, "work dir"},
		{"executor missing", func(c *Config) { c.ExecutorPath = "/nonexistent/tofu" }, "executor"},
		{"provider mirror relative", func(c *Config) { c.ProviderMirror = "mirror" }, "provider mirror"},
		// 容器是缺省：没有显式打开危险开关就必须给按摘要固定的镜像。
		{"container without image", func(c *Config) { c.AllowNoContainer = false }, "pinned by digest"},
		{"image by tag", func(c *Config) {
			c.AllowNoContainer = false
			c.ContainerImage = "registry.internal/reborn/tofu:1.13"
		}, "pinned by digest"},
		{"image with short digest", func(c *Config) {
			c.AllowNoContainer = false
			c.ContainerImage = "registry.internal/reborn/tofu@sha256:abcd"
		}, "pinned by digest"},
		{"image that looks like a flag", func(c *Config) {
			c.AllowNoContainer = false
			c.ContainerImage = "--privileged@sha256:" + strings.Repeat("a", 64)
		}, "pinned by digest"},
		{"container runtime missing", func(c *Config) {
			c.AllowNoContainer = false
			c.ContainerImage = testImage
			c.ContainerRuntime = "/nonexistent/docker"
		}, "container runtime"},
		{"proxy listen missing", func(c *Config) {
			c.AllowNoContainer = false
			c.ContainerImage = testImage
			c.ContainerRuntime = executor
		}, "proxy listen"},
		{"proxy listen unspecified without advertise", func(c *Config) {
			c.AllowNoContainer = false
			c.ContainerImage = testImage
			c.ContainerRuntime = executor
			c.ProxyListen = "0.0.0.0"
		}, "proxy advertise"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cfg := base()
			c.mutate(&cfg)
			_, err := New(cfg, "", logger)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err = %v, want it to mention %q", err, c.want)
			}
			if strings.Contains(err.Error(), testSecret) {
				t.Fatal("error leaks the token")
			}
		})
	}
	cfg := base()
	cfg.AllowNoContainer, cfg.ContainerImage, cfg.ContainerRuntime, cfg.ProxyListen = false, testImage, executor, "172.17.0.1"
	r, err := New(cfg, "", logger)
	if err != nil {
		t.Fatalf("valid container config refused: %v", err)
	}
	if _, ok := r.sb.(*containerSandbox); !ok || r.cfg.ProxyAdvertise != "172.17.0.1" || r.version != devVersion {
		t.Fatalf("sandbox = %T advertise = %q version = %q", r.sb, r.cfg.ProxyAdvertise, r.version)
	}
	if got := (Config{}).StopTimeout(); got != defaultDrainTimeout+defaultStopGrace+time.Minute+stopSlack {
		t.Fatalf("StopTimeout = %s", got)
	}
}

// ---------------------------------------------------------------------------
// 排空
// ---------------------------------------------------------------------------

func startRunner(t *testing.T, g *testRig) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- g.r.Start(context.Background()) }()
	return done
}

func uuidN(n int) string { return "0193a1b2-c3d4-7e5f-8a9b-00000000000" + itoa(n) }

// 排空：停止领取、心跳带排空标记，在途运行自行结束（不被中断）后节点才停。
func TestDrainLetsRunningSessionsFinish(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), func(c *Config) { c.Capacity = 1 })
	files := planFiles(t)
	files["init_sleep"] = "0.6"
	first := newTask(pc.RunCheck, files)
	second := newTask(pc.RunCheck, files)
	second.RunID = uuidN(2)
	g.eng.push(first)
	g.eng.push(second)
	done := startRunner(t, g)
	waitFor(t, 5*time.Second, "first run to start", func() bool { return exists(filepath.Join(g.work, testRunID, moduleDirName)) })

	stopped := make(chan struct{})
	go func() { defer close(stopped); _ = g.r.Stop(context.Background()) }()
	fin := g.eng.waitFinish(t, 10*time.Second)
	if fin.Outcome != pc.OutcomeOK || fin.RunID != testRunID {
		t.Fatalf("a draining node must let the run finish on its own: %+v", fin)
	}
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not return after the session finished")
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	snap := g.eng.snapshot()
	if len(snap.finishes) != 1 {
		t.Fatalf("the second task must not be claimed while draining: %+v", snap.finishes)
	}
	last := snap.heartbeats[len(snap.heartbeats)-1]
	if !last.Draining || last.ContractVersion != pc.ContractVersion || last.Capacity != 1 || last.AgentVersion != "v-test" || last.Hostname != "test-host" {
		t.Fatalf("last heartbeat = %+v", last)
	}
	if snap.heartbeats[0].Draining {
		t.Fatal("first heartbeat must not be draining")
	}
	sawRunning := false
	for _, hb := range snap.heartbeats {
		sawRunning = sawRunning || (hb.Draining && hb.Running == 1)
	}
	if !sawRunning {
		t.Fatal("the engine never saw a draining heartbeat with the running session")
	}
	if strings.Contains(g.eng.logText(), "executor got INT") {
		t.Fatal("the run was interrupted during the drain period")
	}
}

// 排空等待期过了才中断剩下的运行。
func TestDrainTimeoutInterrupts(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), func(c *Config) { c.DrainTimeout = 400 * time.Millisecond })
	files := planFiles(t)
	files["init_hang"] = "1"
	g.eng.push(newTask(pc.RunCheck, files))
	done := startRunner(t, g)
	waitFor(t, 5*time.Second, "executor to start", func() bool { return exists(filepath.Join(g.work, testRunID, "hanging")) })
	at := time.Now()
	if err := g.r.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(at); d < 400*time.Millisecond {
		t.Fatalf("interrupted after %s, before the drain timeout", d)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	fin := g.eng.waitFinish(t, time.Second)
	if fin.Outcome != pc.OutcomeInterrupted || !strings.Contains(fin.Error, "drain timeout") {
		t.Fatalf("finish = %+v", fin)
	}
	if !strings.Contains(g.eng.logText(), "executor got INT") {
		t.Fatal("the executor was not interrupted gracefully")
	}
	// Stop 幂等。
	if err := g.r.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestStopBeforeStart(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	if err := g.r.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	done := startRunner(t, g)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Start must return at once when Stop came first")
	}
}

// 并发不超过 Capacity；节点未启用（心跳没成功过）不领取。
func TestCapacityBound(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), func(c *Config) { c.Capacity = 2; c.DrainTimeout = 100 * time.Millisecond })
	files := planFiles(t)
	files["init_hang"] = "1"
	for i := 1; i <= 4; i++ {
		task := newTask(pc.RunCheck, files)
		task.RunID = uuidN(i)
		g.eng.push(task)
	}
	done := startRunner(t, g)
	waitFor(t, 5*time.Second, "two sessions", func() bool { return g.r.running() == 2 })
	time.Sleep(100 * time.Millisecond)
	if n := g.r.running(); n != 2 {
		t.Fatalf("running = %d, capacity is 2", n)
	}
	g.eng.set(func(e *fakeEngine) {
		if len(e.tasks) != 2 {
			t.Errorf("tasks left in the queue = %d, want 2", len(e.tasks))
		}
	})
	_ = g.r.Stop(context.Background())
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// 第二个节点进程不能用同一个工作目录。
func TestWorkDirIsExclusive(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	done := startRunner(t, g)
	waitFor(t, 5*time.Second, "first heartbeat", func() bool { return len(g.eng.snapshot().heartbeats) > 0 })
	other, err := New(g.r.cfg, "", slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	if err := other.Start(context.Background()); err == nil || !strings.Contains(err.Error(), "in use by another runner") {
		t.Fatalf("err = %v", err)
	}
	_ = g.r.Stop(context.Background())
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// 上次进程留下的会话目录：里面的最终状态挪进隔离目录，目录删除；隔离目录本身不动。
func TestStartRescuesStatesLeftByPreviousRun(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	stale := filepath.Join(g.work, uuidN(7))
	if err := os.MkdirAll(filepath.Join(stale, moduleDirName), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stale, moduleDirName, tofuErroredState), []byte("final-state"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stale, pendingStateName), []byte("kept-state"), 0o600); err != nil {
		t.Fatal(err)
	}
	clean := filepath.Join(g.work, uuidN(8))
	if err := os.MkdirAll(clean, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := quarantineWrite(g.work, uuidN(9), []byte("older")); err != nil {
		t.Fatal(err)
	}
	done := startRunner(t, g)
	waitFor(t, 5*time.Second, "first heartbeat", func() bool { return len(g.eng.snapshot().heartbeats) > 0 })
	_ = g.r.Stop(context.Background())
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if exists(stale) || exists(clean) {
		t.Fatal("stale session dirs were not removed")
	}
	q := filepath.Join(g.work, quarantineDirName)
	for name, want := range map[string]string{uuidN(7) + ".tfstate": "final-state", uuidN(7) + ".1.tfstate": "kept-state", uuidN(9) + ".tfstate": "older"} {
		if data, err := os.ReadFile(filepath.Join(q, name)); err != nil || string(data) != want {
			t.Fatalf("%s = %q (%v)", name, data, err)
		}
	}
	if !strings.Contains(g.logs.String(), "final state left by a previous run quarantined") {
		t.Fatal("rescue was not logged")
	}
}

// ---------------------------------------------------------------------------
// 容器沙箱（假的容器运行时：只验证节点怎么调用它；真实运行时与镜像未在此验证）
// ---------------------------------------------------------------------------

// fakeRuntime 假的容器运行时脚本：
//   - 每次调用把参数记进 calls。
//   - run：把自己的环境记进 run.env，然后等到有人对它 kill --signal=INT（打印一行、以 1 退出）或 kill（以 137 退出）。
//   - kill --signal=INT：有 notready 文件时删掉它并报错（模拟容器还没建好）；否则放行 run、清空 ps。
//   - ps：输出 ps 文件的内容。
func fakeRuntime(t *testing.T) (script, dir string) {
	t.Helper()
	dir = t.TempDir()
	script = filepath.Join(dir, "runtime")
	body := `#!/bin/sh
D="` + dir + `"
echo "$*" >> "$D/calls"
case "$1" in
run)
  env > "$D/run.env"
  trap '' INT
  while [ ! -f "$D/int" ] && [ ! -f "$D/killed" ]; do sleep 0.05; done
  if [ -f "$D/killed" ]; then exit 137; fi
  echo "executor got INT"
  exit 1 ;;
kill)
  if [ "$2" = "--signal=INT" ]; then
    if [ -f "$D/notready" ]; then rm "$D/notready"; echo "No such container" >&2; exit 1; fi
    touch "$D/int"; rm -f "$D/ps"
  else
    touch "$D/killed"; rm -f "$D/ps"
  fi ;;
ps)
  if [ -f "$D/ps" ]; then cat "$D/ps"; fi ;;
esac
exit 0
`
	if err := os.WriteFile(script, []byte(body), 0o700); err != nil { //nolint:gosec // 测试脚本需要可执行
		t.Fatal(err)
	}
	return script, dir
}

func containerRig(t *testing.T) (*testRig, string) {
	t.Helper()
	script, dir := fakeRuntime(t)
	g := newRig(t, "/usr/local/bin/tofu", func(c *Config) {
		c.AllowNoContainer = false
		c.ContainerRuntime, c.ContainerImage = script, testImage
		c.ProxyListen, c.ProxyAdvertise = "127.0.0.1", "host.docker.internal"
		c.ContainerNetwork, c.ContainerMemory, c.ContainerPidsLimit = "provision", "1g", 256
	})
	g.r.sb.(*containerSandbox).retry = 10 * time.Millisecond
	return g, dir
}

func TestContainerSandbox(t *testing.T) {
	t.Setenv("REBORN_PROVISION_RUNNER_TOKEN", "node-env-must-not-leak")
	g, dir := containerRig(t)
	if err := os.WriteFile(filepath.Join(dir, "notready"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	s, _ := g.session(t, newTask(pc.RunCheck, planFiles(t)))
	done := make(chan struct{})
	go func() { defer close(done); s.run(context.Background()) }()
	waitFor(t, 5*time.Second, "container to start", func() bool {
		env, _ := os.ReadFile(filepath.Join(dir, "run.env"))
		return strings.Contains(string(env), "TF_IN_AUTOMATION=")
	})

	calls, _ := os.ReadFile(filepath.Join(dir, "calls"))
	run := strings.TrimSpace(string(calls))
	name := "reborn-provision-" + testRunID + "-1"
	for _, want := range []string{
		"run --rm --name " + name,
		"--label " + containerLabel + "=" + g.work,
		"--sig-proxy=false",
		"--cap-drop=ALL", "--security-opt=no-new-privileges",
		"--pids-limit=256", "--memory=1g", "--network=provision",
		"--volume " + s.dir + ":" + containerRoot,
		"--workdir " + containerRoot + "/" + moduleDirName,
		"--env HOME=" + containerRoot + "/" + homeDirName,
		"--env CLOUD_SECRET --env TF_HTTP_ADDRESS --env TF_HTTP_LOCK_ADDRESS --env TF_HTTP_UNLOCK_ADDRESS --env TF_INPUT --env TF_IN_AUTOMATION",
		"--entrypoint /usr/local/bin/tofu " + testImage + " init -input=false -no-color",
	} {
		if !strings.Contains(run, want) {
			t.Fatalf("runtime args miss %q:\n%s", want, run)
		}
	}
	// 凭据的取值不进命令行，只在运行时客户端进程的环境里；节点进程的环境不继承。
	if strings.Contains(run, "cloud-secret-value-xyz") {
		t.Fatalf("credential value on the command line:\n%s", run)
	}
	env, _ := os.ReadFile(filepath.Join(dir, "run.env"))
	if !strings.Contains(string(env), "CLOUD_SECRET=cloud-secret-value-xyz\n") || !strings.Contains(string(env), "TF_IN_AUTOMATION=1\n") {
		t.Fatalf("client env:\n%s", env)
	}
	if strings.Contains(string(env), "node-env-must-not-leak") {
		t.Fatal("the node's environment leaked into the runtime client")
	}
	// 状态后端地址用的是容器里能访问的主机名；它带着随机路径，同样只以名字出现在命令行上。
	if !strings.Contains(string(env), "TF_HTTP_ADDRESS=http://host.docker.internal:") || strings.Contains(run, "host.docker.internal") {
		t.Fatalf("state address must reach the executor through the client env only:\n%s\n%s", env, run)
	}

	// 中断：经运行时发 INT；容器还没建好（第一次报错）就重发，成功后不再发第二次。
	s.interrupt(causeStop, "")
	fin := g.eng.waitFinish(t, 5*time.Second)
	<-done
	if fin.Outcome != pc.OutcomeInterrupted {
		t.Fatalf("finish = %+v", fin)
	}
	calls, _ = os.ReadFile(filepath.Join(dir, "calls"))
	if n := strings.Count(string(calls), "kill --signal=INT "+name+"\n"); n != 2 {
		t.Fatalf("interrupt was sent %d times, want 2 (one failed, one delivered):\n%s", n, calls)
	}
	if !strings.Contains(g.eng.logText(), "executor got INT") {
		t.Fatal("container output did not reach the log")
	}
}

// 节点启动时清掉上次进程留下的容器：先发中断，等它收尾。
func TestContainerReap(t *testing.T) {
	g, dir := containerRig(t)
	if n := g.r.sb.reap(context.Background(), time.Second); n != 0 {
		t.Fatalf("reaped %d, want 0", n)
	}
	if err := os.WriteFile(filepath.Join(dir, "ps"), []byte("abc123\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if n := g.r.sb.reap(context.Background(), 5*time.Second); n != 1 {
		t.Fatalf("reaped %d, want 1", n)
	}
	calls, _ := os.ReadFile(filepath.Join(dir, "calls"))
	if !strings.Contains(string(calls), "ps --quiet --filter label="+containerLabel+"="+g.work) ||
		!strings.Contains(string(calls), "kill --signal=INT abc123") || strings.Contains(string(calls), "\nkill abc123") {
		t.Fatalf("calls:\n%s", calls)
	}
}

// 真实的容器运行时（环境变量 RUNNER_TEST_IMAGE 给出一个按摘要固定、带 bash 的本地镜像，未设置则跳过；
// RUNNER_TEST_RUNTIME 缺省 docker，RUNNER_TEST_PROXY_HOST 缺省 host.docker.internal）。镜像里没有执行器：
// 「执行器」是 bash，模块里名为 init 的文件是它要跑的脚本。验证的是沙箱本身——运行时接受这组参数、会话目录
// 挂载可读写、凭据经环境变量到达、容器里访问得到状态转发口、中断经运行时送达。
func TestContainerSandboxRealRuntime(t *testing.T) {
	image := os.Getenv("RUNNER_TEST_IMAGE")
	if image == "" {
		t.Skip("RUNNER_TEST_IMAGE is not set: the real container runtime test is skipped")
	}
	runtime, host := os.Getenv("RUNNER_TEST_RUNTIME"), os.Getenv("RUNNER_TEST_PROXY_HOST")
	if runtime == "" {
		runtime = "docker"
	}
	if host == "" {
		host = "host.docker.internal"
	}
	listen := os.Getenv("RUNNER_TEST_PROXY_LISTEN")
	if listen == "" {
		listen = "127.0.0.1"
	}
	g := newRig(t, "/bin/bash", func(c *Config) {
		c.AllowNoContainer = false
		c.ContainerRuntime, c.ContainerImage = runtime, image
		c.ProxyListen, c.ProxyAdvertise = listen, host
		c.StopGrace = 20 * time.Second
	})
	g.eng.set(func(e *fakeEngine) { e.state = []byte(`{"serial":1}`) })
	script := `echo "in container: cwd=$(pwd) secret=$CLOUD_SECRET home=$HOME"
url="$TF_HTTP_ADDRESS"; rest="${url#http://}"; hostport="${rest%%/*}"; path="/${rest#*/}"
exec 3<>"/dev/tcp/${hostport%:*}/${hostport##*:}" || exit 9
printf 'GET %s HTTP/1.0\r\nHost: %s\r\n\r\n' "$path" "$hostport" >&3
echo "proxy answered: $(head -1 <&3 | tr -d '\r')"
trap 'echo "executor got INT"; exit 1' INT
echo started > ../hanging
while :; do sleep 0.1; done
`
	s, _ := g.session(t, newTask(pc.RunCheck, map[string]string{"main.tf": "", "init": script}))
	done := make(chan struct{})
	go func() { defer close(done); s.run(context.Background()) }()
	waitFor(t, 60*time.Second, "container to start", func() bool { return exists(filepath.Join(s.dir, "hanging")) })
	if g.eng.snapshot().stateGets != 1 {
		t.Fatalf("the container did not reach the state proxy; node log:\n%s", g.logs.String())
	}
	s.interrupt(causeStop, "")
	fin := g.eng.waitFinish(t, 60*time.Second)
	<-done
	log := g.eng.logText()
	if fin.Outcome != pc.OutcomeInterrupted {
		t.Fatalf("finish = %+v\n%s", fin, log)
	}
	for _, want := range []string{"cwd=" + containerRoot + "/" + moduleDirName, "secret=********", "home=" + containerRoot + "/" + homeDirName, "proxy answered: HTTP/1.0 200 OK", "executor got INT"} {
		if !strings.Contains(log, want) {
			t.Fatalf("log misses %q:\n%s", want, log)
		}
	}
	if strings.Contains(g.logs.String(), "did not stop within the grace period") {
		t.Fatal("the container was killed instead of interrupted")
	}
	if exists(s.dir) {
		t.Fatal("session dir was not removed")
	}
	if left, err := g.r.sb.(*containerSandbox).running(context.Background()); err != nil || len(left) != 0 {
		t.Fatalf("containers left behind: %v (%v)", left, err)
	}
}

func TestPlaintextEngine(t *testing.T) {
	for url, want := range map[string]bool{
		"https://engine.internal:8101": false,
		"http://localhost:8101":        false,
		"http://127.0.0.1:8101":        false,
		"http://[::1]:8101":            false,
		"http://engine.internal:8101":  true,
		"http://10.0.0.8:8101":         true,
	} {
		c := Config{EngineURL: url}
		if got := c.plaintextEngine(); got != want {
			t.Errorf("plaintextEngine(%s) = %v, want %v", url, got, want)
		}
	}
}
