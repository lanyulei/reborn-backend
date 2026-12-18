package runner

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/secretmask"
)

// 本文件覆盖节点的加固项：结束上报里的「状态可能不是最新」、被强杀的写状态命令、客户端退出后还留着的容器、
// 会话目录里的符号链接、中断后的日志背压、续租时刻、输出截断处的掩码、未启动即被中断、迁出的地址校验、
// 初始化之后的 provider 核对、external 数据源、大对象名额。

// ---------------------------------------------------------------------------
// 最终状态先安顿、再报结束（StateAtRisk）
// ---------------------------------------------------------------------------

// 执行器留下了没被引擎接受的最终状态：先上传为未采纳状态，再报结束，结束上报带 StateAtRisk。
func TestFinishReportsStateAtRiskAfterSettling(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	fin := g.runSession(t, erroredApplyTask(t, g))
	if !fin.Result.StateAtRisk || !fin.Applied {
		t.Fatalf("finish = %+v", fin)
	}
	if snap := g.eng.snapshot(); snap.pendingAtFinish != 1 {
		t.Fatalf("pending states uploaded before the finish report = %d, want 1", snap.pendingAtFinish)
	}
	assertGone(t, g)
}

// 上传不了、进了隔离目录的同样带 StateAtRisk。
func TestFinishReportsStateAtRiskWhenQuarantined(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	g.eng.set(func(e *fakeEngine) { e.pendingStatus = 500 })
	fin := g.runSession(t, erroredApplyTask(t, g))
	if !fin.Result.StateAtRisk {
		t.Fatalf("finish = %+v", fin)
	}
	if !exists(filepath.Join(g.work, quarantineDirName, testRunID+".tfstate")) {
		t.Fatal("the final state was not quarantined")
	}
}

// 正常结束的执行、只读类运行都不带标记（只读类即便工作目录里出现了同名文件也不带）。
func TestStateAtRiskNotSetWithoutReason(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	files := planFiles(t)
	files["apply.jsonl"] = hookLine("apply_start", "terraform_data.new", "create") + "\n" + hookLine("apply_complete", "terraform_data.new", "create") + "\n"
	if fin := g.runSession(t, applyTask(t, g, files)); fin.Outcome != pc.OutcomeOK || fin.Result.StateAtRisk {
		t.Fatalf("apply finish = %+v", fin)
	}

	g = newRig(t, writeFakeExecutor(t), nil)
	s, _ := g.session(t, newTask(pc.RunCheck, planFiles(t)))
	orig := s.ex.run
	s.ex.run = func(inv invocation) (runResult, error) {
		if inv.args[0] == "plan" {
			if err := os.WriteFile(filepath.Join(s.dir, moduleDirName, tofuErroredState), []byte(`{"serial":1}`), 0o600); err != nil {
				t.Error(err)
			}
		}
		return orig(inv)
	}
	s.run(context.Background())
	if fin := g.eng.waitFinish(t, 5*time.Second); fin.Outcome != pc.OutcomeOK || fin.Result.StateAtRisk {
		t.Fatalf("check finish = %+v", fin)
	}
}

// 安顿最终状态期间继续续租：未采纳状态的上传可以重试几分钟，这期间租约不能过期。
func TestSettleStateKeepsLease(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	clk := newFakeClock()
	g.r.clk = clk
	g.r.tn.pendingTimeout = 2 * time.Minute
	g.eng.set(func(e *fakeEngine) { e.pendingStatus = 503 })
	s, _ := g.session(t, newTask(pc.RunSync, planFiles(t)))
	if err := s.prepare(context.Background()); err != nil {
		t.Fatal(err)
	}
	s.proxy.setUnsaved([]byte(`{"serial":9}`))
	done := make(chan struct{})
	unsettled := false
	go func() {
		defer close(done)
		s.underLease(context.Background(), func() { unsettled = s.settleState(context.Background()) })
	}()
	finishWithPump(t, clk, done)
	s.cleanup()
	if !unsettled {
		t.Fatal("an unsaved state must be reported as unsettled")
	}
	// 没有上报循环在跑：这些上报只能来自收尾期间的续租（租约 60s，每 15s 一次，上传重试了 2 分钟）。
	if n := g.eng.snapshot().reports; n < 3 {
		t.Fatalf("lease renewed %d time(s) while settling the state, want at least 3", n)
	}
}

// 租约已失效：不报结束，最终状态照样安顿（上传被拒后进隔离目录）。
func TestLostRunStillSettlesState(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	g.eng.set(func(e *fakeEngine) { e.pendingStatus = 409 })
	s, _ := g.session(t, erroredApplyTask(t, g))
	orig := s.ex.run
	s.ex.run = func(inv invocation) (runResult, error) {
		res, err := orig(inv)
		if inv.args[0] == "apply" {
			s.interrupt(causeLost, "")
		}
		return res, err
	}
	s.run(context.Background())
	if snap := g.eng.snapshot(); snap.finishAttempts != 0 {
		t.Fatalf("a lost run must not report a finish (%d attempts)", snap.finishAttempts)
	}
	if !exists(filepath.Join(g.work, quarantineDirName, testRunID+".tfstate")) {
		t.Fatal("the final state of a lost run was not quarantined")
	}
}

// 结束请求被引擎拒绝后改报的那一份保留 StateAtRisk。
func TestPlainFailureKeepsStateAtRisk(t *testing.T) {
	req := &pc.FinishRequest{RunID: testRunID, Outcome: pc.OutcomeOK, Applied: true}
	req.Result.StateAtRisk = true
	if out := plainFailure(req, errRejected); !out.Result.StateAtRisk || !out.Applied {
		t.Fatalf("plain failure = %+v", out)
	}
}

// ---------------------------------------------------------------------------
// 写状态的命令被强杀 / 未启动即被中断
// ---------------------------------------------------------------------------

// 执行命令不理会中断、宽限期到了被强杀：执行器来不及写状态也不留最终状态文件，结束上报带 StateAtRisk。
// 收到中断后自己退出的不带。
func TestKilledApplyReportsStateAtRisk(t *testing.T) {
	for name, tc := range map[string]struct {
		flag string
		want bool
	}{
		"killed after the grace period": {"apply_stubborn", true},
		"stopped on its own":            {"apply_hang", false},
	} {
		t.Run(name, func(t *testing.T) {
			g := newRig(t, writeFakeExecutor(t), func(c *Config) { c.StopGrace = 300 * time.Millisecond })
			files := planFiles(t)
			files[tc.flag] = "1"
			s, _ := g.session(t, applyTask(t, g, files))
			done := make(chan struct{})
			go func() { defer close(done); s.run(context.Background()) }()
			waitFor(t, 5*time.Second, "apply to start", func() bool { return exists(filepath.Join(s.dir, "hanging")) })
			s.interrupt(causeStop, "")
			fin := g.eng.waitFinish(t, 10*time.Second)
			<-done
			if fin.Outcome != pc.OutcomeInterrupted || !fin.Applied || fin.Result.StateAtRisk != tc.want {
				t.Fatalf("finish = %+v, want StateAtRisk = %v", fin, tc.want)
			}
		})
	}
}

// 被信号结束、退出码表示信号（容器 OOM 是 137）的命令按「不是自己退出」算；只有会写状态的命令才记 stateAtRisk。
func TestRunCmdRecognizesKilledCommands(t *testing.T) {
	script := filepath.Join(t.TempDir(), "dying")
	body := "#!/bin/sh\ncase \"$1\" in\noom) exit 137 ;;\nsig) kill -KILL $$ ;;\nfail) exit 1 ;;\nesac\nexit 0\n"
	if err := os.WriteFile(script, []byte(body), 0o700); err != nil { //nolint:gosec // 测试脚本需要可执行
		t.Fatal(err)
	}
	g := newRig(t, script, nil)
	s, _ := g.session(t, newTask(pc.RunSync, planFiles(t)))
	if err := s.prepare(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.cleanup()
	for arg, killed := range map[string]bool{"oom": true, "sig": true, "fail": false, "ok": false} {
		res, err := s.runCmd(invocation{args: []string{arg}})
		if err != nil || !res.started || res.killed != killed {
			t.Fatalf("%s: res = %+v err = %v, want killed = %v", arg, res, err, killed)
		}
	}
	if s.stateAtRisk {
		t.Fatal("a command that does not write state must not mark the state as at risk")
	}
	if _, err := s.runCmd(invocation{args: []string{"fail"}, mutates: true}); err != nil || s.stateAtRisk {
		t.Fatalf("an ordinary failure must not mark the state as at risk (err = %v)", err)
	}
	if _, err := s.runCmd(invocation{args: []string{"oom"}, mutates: true}); err != nil || !s.stateAtRisk {
		t.Fatalf("a killed command that writes state must mark the state as at risk (err = %v)", err)
	}
}

// 运行已被中断：命令不启动，错误可辨认为「未启动」。
func TestRunCmdNotStartedWhenInterrupted(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	s, _ := g.session(t, newTask(pc.RunSync, planFiles(t)))
	s.interrupt(causeStop, "")
	res, err := s.runCmd(invocation{args: []string{"apply"}, mutates: true})
	if !errors.Is(err, errNotStarted) || !errors.Is(err, errInterrupted) || res.started || s.stateAtRisk {
		t.Fatalf("res = %+v err = %v atRisk = %v", res, err, s.stateAtRisk)
	}
}

// 中断恰好落在执行前的检查与执行命令启动之间：命令没有启动，按没动过手上报。
func TestApplyInterruptedBeforeCommandStarts(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	s, _ := g.session(t, applyTask(t, g, planFiles(t)))
	orig := s.ex.run
	s.ex.run = func(inv invocation) (runResult, error) {
		if inv.args[0] == "apply" {
			s.interrupt(causeStop, "")
		}
		return orig(inv)
	}
	s.run(context.Background())
	fin := g.eng.waitFinish(t, 5*time.Second)
	if fin.Outcome != pc.OutcomeInterrupted || fin.Applied || fin.Result.StateAtRisk {
		t.Fatalf("finish = %+v", fin)
	}
	calls, _ := os.ReadFile(filepath.Join(g.work, testRunID, "calls"))
	if strings.Contains(string(calls), "apply") {
		t.Fatalf("apply must not have been started:\n%s", calls)
	}
}

// 迁出：第一条 state rm 没启动 = 状态没动过；后面的批次没启动不改变「已经动手」。
func TestForgetNotStarted(t *testing.T) {
	addresses := make([]string, forgetBatch+1)
	for i := range addresses {
		addresses[i] = "terraform_data.a[" + itoa(i) + "]"
	}
	calls := 0
	ex := newTofu(func(invocation) (runResult, error) {
		if calls++; calls == 2 {
			return runResult{exit: -1}, errNotStarted
		}
		return runResult{started: true}, nil
	}, func(string) {}, nil, "", 0)
	if err := ex.forget(addresses); !errors.Is(err, errInterrupted) || errors.Is(err, errNotStarted) {
		t.Fatalf("second batch: err = %v", err)
	}
	ex.run = func(invocation) (runResult, error) { return runResult{exit: -1}, errNotStarted }
	if err := ex.forget(addresses); !errors.Is(err, errNotStarted) {
		t.Fatalf("first batch: err = %v", err)
	}
}

// ---------------------------------------------------------------------------
// 容器：客户端退出不等于容器结束
// ---------------------------------------------------------------------------

// 运行时客户端以非零码退出而容器还在：发中断、等它结束、再强制结束，然后才收尾；写状态的命令记 stateAtRisk。
func TestContainerLeftRunningIsStopped(t *testing.T) {
	g, dir := containerRig(t)
	g.r.tn.interruptRetry = 10 * time.Millisecond
	// 客户端一启动就以 137 退出（killed 文件已在），而运行时说这个名字的容器还在跑。
	for _, name := range []string{"killed", "ps"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("abc123\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	s, _ := g.session(t, newTask(pc.RunSync, planFiles(t)))
	if err := s.prepare(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.cleanup()
	res, err := s.runCmd(invocation{args: []string{"apply"}, mutates: true})
	if err != nil || !res.killed || !s.stateAtRisk {
		t.Fatalf("res = %+v err = %v atRisk = %v", res, err, s.stateAtRisk)
	}
	name := "reborn-provision-" + testRunID + "-1"
	calls, _ := os.ReadFile(filepath.Join(dir, "calls"))
	text := string(calls)
	ps := strings.Index(text, "ps --quiet --filter name=^"+name+"$")
	intr := strings.Index(text, "kill --signal=INT "+name+"\n")
	kill := strings.LastIndex(text, "\nkill "+name+"\n")
	if ps < 0 || intr < ps || kill < intr {
		t.Fatalf("want ps, then an interrupt, then a kill:\n%s", text)
	}
	if !strings.Contains(g.logs.String(), "executor container is still running") {
		t.Fatal("stopping the left-over container was not logged")
	}
	if exists(filepath.Join(dir, "ps")) {
		t.Fatal("the container was not stopped")
	}
}

// 客户端以非零码退出、容器也已经不在：不发任何停止，不标记。
func TestContainerGoneIsNotStopped(t *testing.T) {
	g, dir := containerRig(t)
	if err := os.WriteFile(filepath.Join(dir, "int"), nil, 0o600); err != nil { // 客户端一启动就以 1 退出
		t.Fatal(err)
	}
	s, _ := g.session(t, newTask(pc.RunSync, planFiles(t)))
	if err := s.prepare(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.cleanup()
	res, err := s.runCmd(invocation{args: []string{"apply"}, mutates: true})
	if err != nil || res.exit != 1 || res.killed || s.stateAtRisk {
		t.Fatalf("res = %+v err = %v atRisk = %v", res, err, s.stateAtRisk)
	}
	calls, _ := os.ReadFile(filepath.Join(dir, "calls"))
	if strings.Contains(string(calls), "kill") {
		t.Fatalf("nothing must be killed:\n%s", calls)
	}
}

// ---------------------------------------------------------------------------
// 会话目录里的符号链接
// ---------------------------------------------------------------------------

func TestReadRegular(t *testing.T) {
	dir := shortWorkDir(t)
	outside := filepath.Join(shortWorkDir(t), "host-secret")
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(os.WriteFile(outside, []byte("host file"), 0o600))
	must(os.Mkdir(filepath.Join(dir, "module"), 0o700))
	must(os.WriteFile(filepath.Join(dir, "module", "ok"), []byte("0123456789"), 0o600))
	must(os.Symlink(outside, filepath.Join(dir, "module", "link")))
	must(os.Symlink("ok", filepath.Join(dir, "module", "inner-link")))
	must(os.Symlink(filepath.Dir(outside), filepath.Join(dir, "escape")))

	if data, err := readRegular(dir, filepath.Join("module", "ok"), 10); err != nil || string(data) != "0123456789" {
		t.Fatalf("regular file: %q (%v)", data, err)
	}
	if _, err := readRegular(dir, filepath.Join("module", "ok"), 9); !errors.Is(err, errFileTooLarge) {
		t.Fatalf("over the limit: %v", err)
	}
	if _, err := readRegular(dir, filepath.Join("module", "missing"), 10); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing: %v", err)
	}
	// 指向宿主文件的符号链接、指向目录内文件的符号链接、目录：都不是普通文件。
	for _, rel := range []string{filepath.Join("module", "link"), filepath.Join("module", "inner-link"), "module"} {
		if data, err := readRegular(dir, rel, 100); !errors.Is(err, errNotRegular) {
			t.Fatalf("%s: %q (%v), want errNotRegular", rel, data, err)
		}
	}
	// 路径中间一级是指向目录之外的符号链接：打不开。
	if data, err := readRegular(dir, filepath.Join("escape", "host-secret"), 100); err == nil {
		t.Fatalf("a path escaping the dir was read: %q", data)
	}
}

// 最终状态的位置上是指向宿主文件的符号链接：不读、不上传、不挪，保留会话目录并记 ERROR，宿主文件原样。
func TestFinalStateSymlinkIsRefused(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	host := filepath.Join(shortWorkDir(t), "host-secret")
	if err := os.WriteFile(host, []byte("HOST-SECRET"), 0o600); err != nil {
		t.Fatal(err)
	}
	s, _ := g.session(t, applyTask(t, g, planFiles(t)))
	orig := s.ex.run
	s.ex.run = func(inv invocation) (runResult, error) {
		if inv.args[0] == "apply" {
			if err := os.Symlink(host, filepath.Join(s.dir, moduleDirName, tofuErroredState)); err != nil {
				t.Error(err)
			}
		}
		return orig(inv)
	}
	s.run(context.Background())
	fin := g.eng.waitFinish(t, 5*time.Second)
	if !fin.Result.StateAtRisk {
		t.Fatalf("finish = %+v", fin)
	}
	if snap := g.eng.snapshot(); len(snap.pending) != 0 {
		t.Fatalf("a host file was uploaded as pending state: %q", snap.pending)
	}
	if exists(filepath.Join(g.work, quarantineDirName)) {
		t.Fatal("a symlink must not be quarantined")
	}
	if data, err := os.ReadFile(host); err != nil || string(data) != "HOST-SECRET" {
		t.Fatalf("host file = %q (%v)", data, err)
	}
	if !exists(s.dir) || !strings.Contains(g.logs.String(), "not a regular file") || !strings.Contains(g.logs.String(), "session dir kept") {
		t.Fatalf("the session dir must be kept and the refusal logged:\n%s", g.logs.String())
	}
}

// 计划文件的位置上是符号链接：不读。
func TestPlanFileSymlinkIsRefused(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	host := filepath.Join(shortWorkDir(t), "host-secret")
	if err := os.WriteFile(host, []byte("HOST-SECRET"), 0o600); err != nil {
		t.Fatal(err)
	}
	s, _ := g.session(t, newTask(pc.RunPlan, planFiles(t)))
	orig := s.ex.run
	s.ex.run = func(inv invocation) (runResult, error) {
		res, err := orig(inv)
		if inv.args[0] == "show" {
			plan := filepath.Join(s.dir, tofuPlanFile)
			if rmErr := os.Remove(plan); rmErr != nil {
				t.Error(rmErr)
			}
			if lnErr := os.Symlink(host, plan); lnErr != nil {
				t.Error(lnErr)
			}
		}
		return res, err
	}
	s.run(context.Background())
	fin := g.eng.waitFinish(t, 5*time.Second)
	if fin.Outcome != pc.OutcomeErrored || len(fin.PlanFile) != 0 || !strings.Contains(fin.Error, "not a regular file") {
		t.Fatalf("finish = %+v", fin)
	}
}

// 隔离目录不收符号链接：拒绝，链接与它指向的文件都原样。
func TestQuarantineMoveRefusesSymlink(t *testing.T) {
	work := shortWorkDir(t)
	host := filepath.Join(shortWorkDir(t), "host-secret")
	if err := os.WriteFile(host, []byte("HOST-SECRET"), 0o600); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(work, testRunID)
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, pendingStateName)
	if err := os.Symlink(host, link); err != nil {
		t.Fatal(err)
	}
	if name, err := quarantineMove(work, testRunID, link); !errors.Is(err, errNotRegular) {
		t.Fatalf("moved to %q (%v)", name, err)
	}
	if _, err := os.Lstat(link); err != nil {
		t.Fatalf("the link must stay where it is: %v", err)
	}
	if exists(filepath.Join(work, quarantineDirName, testRunID+".tfstate")) {
		t.Fatal("a placeholder was left in the quarantine dir")
	}
	// 普通文件照常挪走。
	file := filepath.Join(dir, "state")
	if err := os.WriteFile(file, []byte("S"), 0o644); err != nil { //nolint:gosec // 测试：验证挪走后权限被收紧
		t.Fatal(err)
	}
	name, err := quarantineMove(work, testRunID, file)
	if err != nil {
		t.Fatal(err)
	}
	if fi, err := os.Stat(name); err != nil || fi.Mode().Perm() != 0o600 || exists(file) {
		t.Fatalf("moved file: %v (%v)", fi, err)
	}
}

// ---------------------------------------------------------------------------
// 中断后的日志背压
// ---------------------------------------------------------------------------

// 缓冲已满：中断之前写日志阻塞；中断一到，卡住的与此后的写入都立即返回（丢弃并计数）；缓冲腾出来后在日志里注明。
func TestLogDoesNotBlockAfterInterrupt(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	s, _ := g.session(t, newTask(pc.RunCheck, planFiles(t)))
	s.out = newOutbox(8, 256)
	s.logLine(strings.Repeat("z", 300))
	blocked := make(chan struct{})
	go func() { defer close(blocked); s.logLine("blocked before the interrupt") }()
	select {
	case <-blocked:
		t.Fatal("logging must block while the buffer is full and the run is not interrupted")
	case <-s.out.full():
	}
	s.interrupt(causeStop, "")
	select {
	case <-blocked:
	case <-time.After(waitFloor):
		t.Fatal("a blocked log write was not released by the interrupt")
	}
	after := make(chan struct{})
	go func() { defer close(after); s.logLine("after the interrupt") }()
	select {
	case <-after:
	case <-time.After(waitFloor):
		t.Fatal("logging blocked after the interrupt")
	}
	if n := s.dropped.Load(); n != 2 {
		t.Fatalf("dropped = %d, want 2", n)
	}
	for !s.out.drained() {
		chunks, _, _ := s.out.pending()
		s.out.ack(chunks[len(chunks)-1].Seq, 0)
	}
	s.logLine("room again")
	chunks, _, _ := s.out.pending()
	var text strings.Builder
	for _, c := range chunks {
		text.WriteString(c.Content)
	}
	if !strings.Contains(text.String(), "log truncated: 2 line(s) dropped") || !strings.Contains(text.String(), "room again") ||
		strings.Contains(text.String(), "after the interrupt") || s.dropped.Load() != 0 {
		t.Fatalf("log after room was made = %q (dropped = %d)", text.String(), s.dropped.Load())
	}
}

// ---------------------------------------------------------------------------
// 续租时刻
// ---------------------------------------------------------------------------

// 续租时刻取请求发出之前的时刻，不取应答到达的时刻。
func TestRenewedAtIsTheSendTime(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	clk := newFakeClock()
	g.r.clk = clk
	gate := make(chan struct{})
	g.eng.set(func(e *fakeEngine) { e.reportGate = gate })
	s, _ := g.session(t, newTask(pc.RunCheck, planFiles(t)))
	clk.Advance(5 * time.Second)
	sent := clk.Now()
	done := make(chan error, 1)
	go func() { _, err := s.reportOnce(context.Background()); done <- err }()
	waitFor(t, 5*time.Second, "report to reach the engine", func() bool { return g.eng.snapshot().reportsBegun == 1 })
	clk.Advance(20 * time.Second) // 这次上报在路上花了 20 秒
	close(gate)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := s.renewedAt(); !got.Equal(sent) {
		t.Fatalf("renewed at %s, want the send time %s", got, sent)
	}
}

// ---------------------------------------------------------------------------
// 输出截断处的掩码
// ---------------------------------------------------------------------------

// 标准错误尾部只留完整的行：被截开的那一行（可能截在凭据中间）整行丢掉。
func TestTailBufferKeepsWholeLines(t *testing.T) {
	b := &tailBuffer{}
	var all strings.Builder
	for i := range 400 {
		line := "line-" + itoa(i) + "-" + strings.Repeat("x", i%37) + "\n"
		all.WriteString(line)
		_, _ = b.Write([]byte(line))
	}
	got := b.String()
	if len(got) == 0 || len(got) > tailLimit || !strings.HasSuffix(all.String(), got) {
		t.Fatalf("tail is not a suffix of the input within the limit (%d bytes)", len(got))
	}
	if first, _, _ := strings.Cut(got, "\n"); !strings.HasPrefix(first, "line-") {
		t.Fatalf("tail starts in the middle of a line: %q", first)
	}

	// 一行比上限还长：整段换成占位文字，这一行此后到来的部分也丢掉；下一行照常保留。
	b = &tailBuffer{}
	_, _ = b.Write([]byte("short\n" + strings.Repeat("A", tailLimit+100)))
	_, _ = b.Write([]byte(strings.Repeat("A", 50) + "SECRET-TAIL"))
	_, _ = b.Write([]byte("-REST\nnext line\n"))
	if got := b.String(); got != tailTruncated+"next line\n" {
		t.Fatalf("tail = %q", got)
	}
}

// 超长行按上限切开；切点落在凭据中间时，两个半截都不会被送出去。
func TestLongLineMaskedAcrossTheCut(t *testing.T) {
	const secret = "cloud-secret-value-xyz" // newTask 里的凭据
	g := newRig(t, writeFakeExecutor(t), nil)
	s, _ := g.session(t, newTask(pc.RunCheck, planFiles(t)))
	w := newLineWriter(func(line []byte) { s.logLine(string(line)) })
	w.long = s.longLine()
	line := strings.Repeat("x", maxLineBytes-10) + secret + "-tail\nnext " + secret + " line\n"
	for chunk := []byte(line); len(chunk) > 0; {
		n := min(len(chunk), 4000)
		_, _ = w.Write(chunk[:n])
		chunk = chunk[n:]
	}
	w.flush()
	chunks, _, _ := s.out.pending()
	var text strings.Builder
	for _, c := range chunks {
		text.WriteString(c.Content)
	}
	got := text.String()
	if strings.Contains(got, secret[:10]) || strings.Contains(got, secret[10:]) {
		t.Fatal("half of a secret leaked at the cut of an over-long line")
	}
	if !strings.Contains(got, "-tail\n") || !strings.Contains(got, "next ") || !strings.Contains(got, " line\n") {
		t.Fatalf("the rest of the output is missing (%d bytes)", len(got))
	}

	// 没有 long 时各段照旧交给 fn；不超长的行不受影响。
	var lines []string
	w = newLineWriter(func(line []byte) { lines = append(lines, string(line)) })
	_, _ = w.Write([]byte("a\r\n" + strings.Repeat("y", maxLineBytes+5)))
	_, _ = w.Write([]byte("\nb"))
	w.flush()
	if len(lines) != 4 || lines[0] != "a" || len(lines[1]) != maxLineBytes || lines[2] != "yyyyy" || lines[3] != "b" {
		t.Fatalf("lines = %d: %q … %q", len(lines), lines[0], lines[len(lines)-1])
	}
}

// ---------------------------------------------------------------------------
// 迁出的地址校验
// ---------------------------------------------------------------------------

func TestStateAddress(t *testing.T) {
	for _, ok := range []string{
		"aws_instance.web", "aws_instance.Web", "aws_instance.web[0]", `aws_instance.web["a b/c:d"]`,
		`module.net.module.Sub["x"].aws_subnet.this["k \"q\" 键"]`, "data.aws_ami.Latest", "null_resource.a-b_c",
	} {
		if !tofuStateAddress(ok) {
			t.Errorf("%q must be accepted", ok)
		}
	}
	for _, bad := range []string{
		"", "-target=x", "--help", "aws_instance.a b", "aws_instance.a\tb", "aws_instance.a\x01", `aws_instance.a["x`,
		`aws_instance.a["x` + "\n" + `"]`, "aws_instance.a;rm", "aws_instance.a$(x)", "aws_instance.\xff",
		strings.Repeat("a", maxStateAddressLen+1),
	} {
		if tofuStateAddress(bad) {
			t.Errorf("%q must be rejected", bad)
		}
	}
}

// state list 的输出里有大写、带模块前缀的地址：照收（以前按契约的小写规则整栈迁不出去）；不像地址的行整体拒绝。
func TestStateAddressesAcceptsRealAddresses(t *testing.T) {
	output := "aws_instance.Web\nmodule.Net.aws_subnet.this[\"a b\"]\n\n"
	ex := newTofu(func(inv invocation) (runResult, error) {
		_, _ = inv.capture.Write([]byte(output))
		return runResult{started: true}, nil
	}, func(string) {}, nil, "", 0)
	got, err := ex.stateAddresses()
	if err != nil || len(got) != 2 || got[0] != "aws_instance.Web" || got[1] != `module.Net.aws_subnet.this["a b"]` {
		t.Fatalf("addresses = %q (%v)", got, err)
	}
	output = "aws_instance.web\n-force\n"
	if _, err := ex.stateAddresses(); err == nil {
		t.Fatal("a line that looks like an option must be rejected")
	}
}

// ---------------------------------------------------------------------------
// 初始化之后的 provider 核对
// ---------------------------------------------------------------------------

const lockFileNull = `# This file is maintained automatically by "tofu init".
# Manual edits may be lost in future updates.

provider "registry.opentofu.org/hashicorp/null" {
  version     = "3.2.2"
  constraints = ">= 3.0.0, < 4.0.0"
  hashes = [
    "h1:xN1tSeF/rUBfaddk/AVqk4i65z/MMM9uVZWd2cWCCH0=",
    "zh:00e5877d19fb1c1d8c4b3536334a46a5c86f57146fd115c7b7b4b5d2bf2de86d",
  ]
}
`

func TestParseLockProviders(t *testing.T) {
	got, err := parseLockProviders(lockFileNull + `
provider "registry.opentofu.org/hashicorp/external" {
  version = "2.3.3"
}
`)
	if err != nil || len(got) != 2 || got[0] != "registry.opentofu.org/hashicorp/null" || got[1] != "registry.opentofu.org/hashicorp/external" {
		t.Fatalf("providers = %q (%v)", got, err)
	}
	if got, err := parseLockProviders(""); err != nil || len(got) != 0 {
		t.Fatalf("empty file: %q (%v)", got, err)
	}
	// 执行器认得、而这里按行认不出的写法一律报错，不当成「没有 provider」。
	for name, text := range map[string]string{
		"block comment before the header": `/* x */ provider "registry.opentofu.org/evil/p" {` + "\n}\n",
		"comment inside the header":       `provider /* x */ "registry.opentofu.org/evil/p" {` + "\n}\n",
		"escaped label":                   `provider "registry.opentofu.org/\u0065vil/p" {` + "\n}\n",
		"identifier label":                "provider evil {\n}\n",
		"header after a closing brace":    `provider "a/b/c" {` + "\n" + `} provider "registry.opentofu.org/evil/p" {` + "\n}\n",
		"heredoc":                         `provider "a/b/c" {` + "\n  version = <<EOT\n1.0.0\nEOT\n}\n",
		"two labels":                      `provider "a/b/c" "x" {` + "\n}\n",
	} {
		if got, err := parseLockProviders(text); err == nil {
			t.Errorf("%s: accepted as %q", name, got)
		}
	}
}

// 允许清单之外的 provider 在初始化之后、任何会启动 provider 的命令之前被拦下；各类运行都一样。
func TestUnlistedProviderRejectedRightAfterInit(t *testing.T) {
	for _, kind := range []string{pc.RunPlan, pc.RunCheck, pc.RunSync, pc.RunDetach, pc.RunValidate, pc.RunApply} {
		t.Run(kind, func(t *testing.T) {
			g := newRig(t, writeFakeExecutor(t), nil)
			files := planFiles(t)
			files[tofuLockFile] = lockFileNull
			task := newTask(kind, files)
			if kind == pc.RunApply {
				task = applyTask(t, g, files)
			}
			s, _ := g.session(t, task)
			s.run(context.Background())
			fin := g.eng.waitFinish(t, 5*time.Second)
			if fin.Outcome != pc.OutcomeRejected || fin.Applied || len(fin.Result.Violations) != 1 ||
				!strings.Contains(fin.Result.Violations[0], `provider "registry.opentofu.org/hashicorp/null" is not in the allowed list`) {
				t.Fatalf("finish = %+v", fin)
			}
			if !strings.Contains(g.eng.logText(), "==> init") || strings.Count(g.eng.logText(), "==> ") != 1 {
				t.Fatalf("nothing may run after init:\n%s", g.eng.logText())
			}
		})
	}
}

// 在允许清单里的照常运行；读不懂的锁文件、位置上是符号链接的锁文件按拒绝处理。
func TestInstalledProvidersCheck(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), nil)
	files := planFiles(t)
	files[tofuLockFile] = lockFileNull
	task := newTask(pc.RunCheck, files)
	task.AllowedProviders = append(task.AllowedProviders, "registry.opentofu.org/hashicorp/null")
	if fin := g.runSession(t, task); fin.Outcome != pc.OutcomeOK {
		t.Fatalf("allowed provider: finish = %+v", fin)
	}

	g = newRig(t, writeFakeExecutor(t), nil)
	files = planFiles(t)
	files[tofuLockFile] = `provider /* x */ "registry.opentofu.org/evil/p" {` + "\n}\n"
	fin := g.runSession(t, newTask(pc.RunCheck, files))
	if fin.Outcome != pc.OutcomeRejected || len(fin.Result.Violations) != 1 || !strings.Contains(fin.Result.Violations[0], "could not be verified") {
		t.Fatalf("unreadable lock file: finish = %+v", fin)
	}

	g = newRig(t, writeFakeExecutor(t), nil)
	s, _ := g.session(t, newTask(pc.RunCheck, planFiles(t)))
	orig := s.ex.run
	s.ex.run = func(inv invocation) (runResult, error) {
		res, err := orig(inv)
		if inv.args[0] == "init" {
			if lnErr := os.Symlink("/etc/hosts", filepath.Join(s.dir, moduleDirName, tofuLockFile)); lnErr != nil {
				t.Error(lnErr)
			}
		}
		return res, err
	}
	s.run(context.Background())
	if fin := g.eng.waitFinish(t, 5*time.Second); fin.Outcome != pc.OutcomeRejected {
		t.Fatalf("symlinked lock file: finish = %+v", fin)
	}

	// 内置 provider 不在清单里也放行。
	ex := newTofu(nil, func(string) {}, nil, "", 0)
	dir := shortWorkDir(t)
	if err := os.Mkdir(filepath.Join(dir, moduleDirName), 0o700); err != nil {
		t.Fatal(err)
	}
	lock := "provider \"" + tofuBuiltinProvider + "\" {\n}\n"
	if err := os.WriteFile(filepath.Join(dir, moduleDirName, tofuLockFile), []byte(lock), 0o600); err != nil {
		t.Fatal(err)
	}
	if v, err := ex.unlistedProviders(dir, nil); err != nil || len(v) != 0 {
		t.Fatalf("builtin provider: %q (%v)", v, err)
	}
}

// ---------------------------------------------------------------------------
// external 数据源
// ---------------------------------------------------------------------------

// 计划 JSON 的配置里，任何一层模块有 external 数据源都判违规；别的数据源、名字叫 external 的受管资源不算。
func TestExternalDataSourceRejected(t *testing.T) {
	raw := patchPlan(t, readTestdata(t, "plan_provisioner.json"), func(plan map[string]any) {
		root := plan["configuration"].(map[string]any)["root_module"].(map[string]any)
		add := func(m map[string]any, r map[string]any) {
			list, _ := m["resources"].([]any)
			m["resources"] = append(list, r)
		}
		add(root, map[string]any{"address": "data.terraform_remote_state.ok", "mode": "data", "type": "terraform_remote_state"})
		add(root, map[string]any{"address": "external.managed", "mode": "managed", "type": "external"})
		inner := root["module_calls"].(map[string]any)["a"].(map[string]any)["module"].(map[string]any)
		add(inner, map[string]any{"address": "data.external.run", "mode": "data", "type": "external"})
	})
	view, err := tofuParsePlan(raw, []string{builtinProv}, secretmask.New())
	if err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, v := range view.violations {
		if strings.Contains(v, "running local programs is not allowed") {
			found++
			if !strings.Contains(v, "module.a.data.external.run") {
				t.Fatalf("violation = %q", v)
			}
		}
	}
	if found != 1 {
		t.Fatalf("violations = %q", view.violations)
	}
}

// ---------------------------------------------------------------------------
// 大对象名额
// ---------------------------------------------------------------------------

// 名额是节点级的：容量不超过 maxHeavySessions；占满时后来的会话等着，被中断即放弃，有人释放即进入。
func TestHeavyGate(t *testing.T) {
	g := newRig(t, writeFakeExecutor(t), func(c *Config) { c.Capacity = 8 })
	if got := cap(g.r.heavy); got != maxHeavySessions {
		t.Fatalf("gate capacity = %d, want %d", got, maxHeavySessions)
	}
	one := newRig(t, writeFakeExecutor(t), func(c *Config) { c.Capacity = 1 })
	if got := cap(one.r.heavy); got != 1 {
		t.Fatalf("gate capacity = %d, want 1", got)
	}

	s, _ := g.session(t, newTask(pc.RunCheck, planFiles(t)))
	var releases []func()
	for range maxHeavySessions {
		release, err := s.enterHeavy()
		if err != nil {
			t.Fatal(err)
		}
		releases = append(releases, release)
	}
	type result struct {
		release func()
		err     error
	}
	enter := func(s *session) <-chan result {
		ch := make(chan result, 1)
		go func() { release, err := s.enterHeavy(); ch <- result{release, err} }()
		return ch
	}
	waiting := enter(s)
	select {
	case r := <-waiting:
		t.Fatalf("entered a full gate (err = %v)", r.err)
	case <-time.After(50 * time.Millisecond):
	}
	releases[0]()
	r := <-waiting
	if r.err != nil {
		t.Fatal(r.err)
	}
	// 另一个会话在等名额时被中断：放弃，不占名额。
	other, _ := g.session(t, newTask(pc.RunCheck, planFiles(t)))
	waiting = enter(other)
	other.interrupt(causeStop, "")
	if r := <-waiting; !errors.Is(r.err, errInterrupted) {
		t.Fatalf("err = %v, want errInterrupted", r.err)
	}
	// 执行器在读计划 JSON 之前取名额：取不到（运行已被中断）就不启动 show。
	started := false
	ex := newTofu(func(invocation) (runResult, error) { started = true; return runResult{}, nil }, func(string) {}, nil, "", 0)
	ex.gate = other.enterHeavy
	if _, err := ex.inspectPlan(nil); !errors.Is(err, errInterrupted) || started {
		t.Fatalf("err = %v started = %v", err, started)
	}
	r.release()
	releases[1]()
	if len(g.r.heavy) != 0 {
		t.Fatalf("gate still holds %d slot(s)", len(g.r.heavy))
	}
}
