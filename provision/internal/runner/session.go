package runner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lanyulei/reborn/backend/kit/idgen"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/secretmask"
)

const (
	// defaultLeaseSeconds 任务未带租约秒数时的保守取值。
	defaultLeaseSeconds = 60
	// finishGiveUp 结束请求连续被引擎以「不可重试」的错误拒绝多少次后放弃。
	finishGiveUp = 10
	// maxLineBytes 单行输出的上限：更长的行按这个长度切开。
	maxLineBytes = 256 << 10
	// tailLimit 标准错误保留的尾部长度，只用于拼失败原因。
	tailLimit = 4 << 10
	// pendingStateName 隔离目录也写不进去时，内存里的未采纳状态落在会话目录里的文件名（下次启动时再挪）。
	pendingStateName = "pending.tfstate"
	// quarantineDirName 工作目录下的隔离目录：上传不了的最终状态挪到这里，等人处理。
	quarantineDirName = "quarantine"
	// tailTruncated 标准错误尾部里，开头被截掉的那一行的替身。
	tailTruncated = "[earlier output truncated]\n"
)

// cause 向执行器发中断的原因。
type cause int

const (
	causeNone      cause = iota
	causeStop            // 引擎转达的紧急停止
	causeLost            // 租约或围栏失效（409）：运行作废，不再上报，不报结束
	causeLease           // 距上次成功续租已过租约的 3/4：节点自停
	causeDeadline        // 超过运行时限
	causeShutdown        // 节点停止，排空等待期已过
	causeViolation       // 执行中出现已批准变更集不允许的动作
)

func (c cause) String() string {
	switch c {
	case causeStop:
		return "emergency stop requested"
	case causeLost:
		return "run lease lost"
	case causeLease:
		return "lease could not be renewed in time, the node interrupted the executor"
	case causeDeadline:
		return "run exceeded its time limit"
	case causeShutdown:
		return "runner is shutting down (drain timeout reached)"
	case causeViolation:
		return "unplanned action"
	}
	return "none"
}

// errInterrupted 命令因运行被中断而终止。
var errInterrupted = errors.New("interrupted")

// errNotStarted 运行在命令启动之前已被中断：这条命令没有启动。errors.Is(err, errInterrupted) 同样为真。
var errNotStarted = fmt.Errorf("%w before the command started", errInterrupted)

// rejectError 运行因静态检查不通过而不再往下走（初始化之后发现允许清单之外的 provider）。
type rejectError struct{ violations []string }

func (e *rejectError) Error() string {
	return fmt.Sprintf("static checks failed: %d violation(s)", len(e.violations))
}

// startError 沙箱没能把执行器启动起来。
type startError struct{ err error }

func (e *startError) Error() string { return "start executor: " + e.err.Error() }
func (e *startError) Unwrap() error { return e.err }

// errBadTask 任务的运行 ID、领取令牌或类型不合法：无法为它建目录，也无法向引擎报结束。
var errBadTask = errors.New("task has an invalid run id, lease token or kind")

// session 一次运行：独占一个会话目录、一个状态转发口、一个待上报缓冲，一条上报 goroutine 与一条看门 goroutine。
type session struct {
	deps
	task *pc.Task
	id   lease
	dir  string
	mask *secretmask.Masker
	// secrets 掩码目标的明文（与 mask 同一份）：超长行要用流式掩码，每条输出流另建一个实例。只读。
	secrets []string
	out     *outbox
	ex      *tofu
	// lease / deadline 租约与运行时限（deadline 为 0 = 不限）。
	lease    time.Duration
	deadline time.Duration
	// begin 运行开始的时刻（单调时钟读数，只用于量间隔）。
	begin time.Time
	// hard 节点硬停止时关闭：放弃一切等待。
	hard <-chan struct{}

	// mu 保护 why、detail、lost、renewed；intr 在第一次中断时关闭（只关一次）。
	mu      sync.Mutex
	why     cause
	detail  string
	lost    bool
	renewed time.Time
	intr    chan struct{}

	// mute 关闭后日志不再背压：缓冲满就丢。运行被中断或节点硬停止时关闭（只关一次）——中断之后执行器要尽快
	// 收尾写状态，不能让它卡在写不出去的输出上。dropped 是因此丢掉、还没在日志里注明的行数。
	mute     chan struct{}
	muteOnce sync.Once
	dropped  atomic.Int64

	// proxySecret 状态转发口地址路径里的随机数。
	proxySecret string

	// 以下只由运行会话的那个 goroutine 读写。
	proxy   *stateProxy
	seq     int
	madeDir bool
	keepDir bool
	// stateAtRisk 有一条会写状态的命令不是自己退出的（被强杀、被信号结束、容器被停掉）：执行器可能没来得及
	// 写状态，也没留下最终状态文件。
	stateAtRisk bool
}

// newSession 构造会话。运行 ID 会拼进会话目录的路径（结束时整个删除），所以在拼路径之前就校验。
func newSession(d deps, task *pc.Task, hard <-chan struct{}) (*session, error) {
	if !idgen.IsUUID(task.RunID) || task.LeaseToken == "" || !pc.ValidRunKind(task.Kind) {
		return nil, errBadTask
	}
	leaseSeconds := task.LeaseSeconds
	if leaseSeconds <= 0 {
		leaseSeconds = defaultLeaseSeconds
	}
	proxySecret, err := newProxySecret()
	if err != nil {
		return nil, err
	}
	now := d.clk.Now()
	d.log = d.log.With("run_id", task.RunID, "kind", task.Kind)
	// 转发口地址里的随机数也是掩码目标：执行器连不上状态后端时会把整个地址打进输出。
	secrets := append(taskSecrets(task, d.cfg.Token), proxySecret)
	s := &session{
		deps: d, task: task,
		id:          lease{runID: task.RunID, token: task.LeaseToken, fence: task.FenceToken},
		dir:         filepath.Join(d.cfg.WorkDir, task.RunID),
		mask:        secretmask.New(secrets...),
		secrets:     secrets,
		proxySecret: proxySecret,
		out:         newOutbox(chunkTarget, bufferLimit),
		lease:       time.Duration(leaseSeconds) * time.Second,
		deadline:    time.Duration(max(task.DeadlineSeconds, 0)) * time.Second,
		begin:       now, renewed: now, hard: hard,
		intr: make(chan struct{}), mute: make(chan struct{}),
	}
	// 变更集的打码只用敏感变量取值（两次运行相同），不用 s.mask（含本次运行才有的凭据与令牌）。
	s.ex = newTofu(s.runCmd, s.logLine, secretmask.New(variableSecrets(task)...), d.cfg.ProviderMirror, task.Parallelism)
	s.ex.gate = s.enterHeavy
	return s, nil
}

// enterHeavy 取一个节点级的大对象名额（见 deps.heavy）；等待期间运行被中断或节点硬停止返回 errInterrupted。
func (s *session) enterHeavy() (release func(), err error) {
	if s.heavy == nil {
		return func() {}, nil
	}
	if s.interrupted() {
		return nil, errInterrupted
	}
	select {
	case s.heavy <- struct{}{}:
		return func() { <-s.heavy }, nil
	case <-s.intr:
	case <-s.hard:
	}
	return nil, errInterrupted
}

// muteLogs 此后日志不再背压（缓冲满就丢）。可重复调用。
func (s *session) muteLogs() { s.muteOnce.Do(func() { close(s.mute) }) }

// interrupt 记下中断原因并通知正在运行的命令。第一个原因生效；租约失效另外把运行标为作废并丢弃待上报内容。
func (s *session) interrupt(c cause, detail string) {
	s.mu.Lock()
	first := s.why == causeNone
	if first {
		s.why, s.detail = c, detail
		close(s.intr)
	}
	if c == causeLost {
		s.lost = true
	}
	s.mu.Unlock()
	s.muteLogs()
	if c == causeLost {
		s.out.discard()
	}
	if first {
		s.log.Warn("interrupting the run", "cause", c.String())
	}
}

func (s *session) cause() (cause, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.why, s.detail
}

func (s *session) isLost() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lost
}

func (s *session) interrupted() bool {
	select {
	case <-s.intr:
		return true
	default:
		return false
	}
}

// run 执行一次运行并收尾：交完日志与事件、安顿没写进引擎的最终状态、报结束、删除会话目录。
// ctx 只在节点硬停止时取消。
//
// 先安顿最终状态再报结束：结束上报要带上「引擎里的状态版本是不是执行器最后的状态」（StateAtRisk），core 据此
// 在释放栈之前把它置为需要核对；反过来先报结束，栈已经放开、下一次运行已经可以开始，未采纳状态才传上去。
// 安顿状态（上传可以重试几分钟）与报结束期间一直续租。租约已失效的运行不报结束，但最终状态照样安顿。
func (s *session) run(ctx context.Context) {
	defer s.cleanup()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	// 上报与看门 goroutine：stop 关闭（运行结束）或 ctx 取消即结束。
	wg.Go(func() { s.reportLoop(ctx, stop) })
	wg.Go(func() { s.watchdog(stop) })
	// 硬停止时放开日志背压（否则卡在写日志上的输出管道会拖住执行器的强制结束）：stop 关闭或硬停止即结束。
	wg.Go(func() {
		select {
		case <-s.hard:
			s.muteLogs()
		case <-stop:
		}
	})
	req := s.execute(ctx)
	close(stop)
	wg.Wait()
	s.noteDropped()
	if s.isLost() {
		s.settleState(ctx)
		s.log.Warn("run lease lost, the run is dropped without a finish report", "outcome", req.Outcome, "applied", req.Applied)
		return
	}
	s.flush(ctx)
	s.underLease(ctx, func() {
		unsettled := s.settleState(ctx)
		if s.isLost() {
			s.log.Warn("run lease lost, the run is dropped without a finish report", "outcome", req.Outcome, "applied", req.Applied)
			return
		}
		// 只读类运行（计划、核对、校验）不写状态，没有「最终状态」可言。
		if pc.RunWritesState(s.task.Kind) && (unsettled || s.stateAtRisk) {
			req.Result.StateAtRisk = true
			s.log.Error("the state in the engine may not be the executor's last state, reporting it", "unsettled_final_state", unsettled, "executor_killed", s.stateAtRisk)
		}
		s.reportFinish(ctx, req)
	})
}

// cleanup 关闭转发口并删除会话目录（其中有变量取值与计划文件）。最终状态没能安顿好时保留目录。
func (s *session) cleanup() {
	if s.proxy != nil {
		s.proxy.close()
	}
	if !s.madeDir {
		return
	}
	if s.keepDir {
		s.log.Error("session dir kept: it holds a final state that could not be uploaded or quarantined", "dir", s.dir)
		return
	}
	if err := os.RemoveAll(s.dir); err != nil {
		s.log.Error("remove session dir failed", "error", err)
	}
}

// ---------------------------------------------------------------------------
// 准备
// ---------------------------------------------------------------------------

// validModulePath 报告模块文件路径是否安全：相对、已规整、不含 ..、不含反斜杠与控制字符。
func validModulePath(p string) bool {
	if p == "" || len(p) > 512 || strings.HasPrefix(p, "/") || path.Clean(p) != p || p == "." {
		return false
	}
	for _, seg := range strings.Split(p, "/") {
		if seg == ".." || seg == "." || seg == "" {
			return false
		}
	}
	for _, c := range p {
		if c < 0x20 || c == 0x7f || c == '\\' {
			return false
		}
	}
	return true
}

// prepare 核对任务、建会话目录、写模块文件与平台文件、起状态转发口。
func (s *session) prepare(ctx context.Context) error {
	t := s.task
	if pc.FilesDigest(t.Files) != t.FilesSHA256 {
		return errors.New("module files do not match their digest")
	}
	if len(t.Files) == 0 || len(t.Files) > pc.MaxTemplateFiles {
		return fmt.Errorf("module must have between 1 and %d files", pc.MaxTemplateFiles)
	}
	total := 0
	for p, content := range t.Files {
		if !validModulePath(p) {
			return fmt.Errorf("module file path %q is not allowed", truncate(p, 100))
		}
		total += len(content)
	}
	if total > pc.MaxTemplateBytes {
		return fmt.Errorf("module files exceed %d bytes", pc.MaxTemplateBytes)
	}
	if err := checkTaskEnv(t.Env); err != nil {
		return err
	}
	if err := s.ex.checkTask(t.Files, t.Env); err != nil {
		return err
	}

	// 全新的私有目录：已存在说明同一运行被领取了两次或上次清理失败，不在别人的目录上动手。
	if err := os.Mkdir(s.dir, 0o700); err != nil {
		return fmt.Errorf("create session dir: %w", err)
	}
	s.madeDir = true
	moduleDir := filepath.Join(s.dir, moduleDirName)
	if err := os.Mkdir(moduleDir, 0o700); err != nil {
		return fmt.Errorf("create module dir: %w", err)
	}
	for p, content := range t.Files {
		if err := writePrivate(filepath.Join(moduleDir, filepath.FromSlash(p)), []byte(content)); err != nil {
			return fmt.Errorf("write module file: %w", err)
		}
	}

	// 状态转发口只有属于栈的运行才起：模板校验不读写状态，没有状态后端。
	stateURL := ""
	if pc.RunNeedsStack(t.Kind) {
		listen, advertise := "127.0.0.1", "127.0.0.1"
		if !s.cfg.AllowNoContainer {
			listen, advertise = s.cfg.ProxyListen, s.cfg.ProxyAdvertise
		}
		proxy, err := newStateProxy(ctx, proxyOptions{
			eng: s.eng, id: s.id, secret: s.proxySecret, writable: pc.RunWritesState(t.Kind), listen: listen, advertise: advertise,
			attempts: s.tn.stateAttempts, wait: s.tn.retryBase, onLost: func() { s.interrupt(causeLost, "") }, log: s.log,
		})
		if err != nil {
			return err
		}
		s.proxy = proxy
		stateURL = proxy.address()
	}

	moduleFiles, sessionFiles, err := s.ex.layout(t, stateURL)
	if err != nil {
		return err
	}
	for name, content := range moduleFiles {
		if err := writePrivate(filepath.Join(moduleDir, name), content); err != nil {
			return fmt.Errorf("write platform file %s: %w", name, err)
		}
	}
	for name, content := range sessionFiles {
		if err := writePrivate(filepath.Join(s.dir, name), content); err != nil {
			return fmt.Errorf("write platform file %s: %w", name, err)
		}
	}
	return nil
}

// writePrivate 以 0600 新建文件（父目录 0700）；文件已存在即失败——平台文件不覆盖模块自己的文件。
func writePrivate(name string, content []byte) error {
	if err := os.MkdirAll(filepath.Dir(name), 0o700); err != nil {
		return err
	}
	f, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600) //nolint:gosec // 路径在会话目录内，已校验
	if err != nil {
		return err
	}
	if _, err := f.Write(content); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

// ---------------------------------------------------------------------------
// 运行命令
// ---------------------------------------------------------------------------

// emit 一条资源级进度事件（message 在这里掩码）。
func (s *session) emit(address, action, phase, message string) {
	s.out.addEvent(pc.ProgressEvent{
		Address: address, Action: action, Phase: phase,
		Message:       maskedError(s.mask, message),
		ElapsedMillis: s.clk.Now().Sub(s.begin).Milliseconds(),
	})
}

// runCmd 在沙箱里运行一条执行器命令并等它结束（实现 runFunc）。运行已被中断时不再启动新命令（errNotStarted）。
// 命令运行期间被中断：向执行器发一次中断，等它收尾至多 StopGrace，到期强制结束。
// 会写状态的命令不是自己退出的（见 runResult.killed）时记下 stateAtRisk。
func (s *session) runCmd(inv invocation) (runResult, error) {
	if s.interrupted() {
		return runResult{exit: -1}, errNotStarted
	}
	s.seq++
	env := maps.Clone(s.task.Env)
	if env == nil {
		env = map[string]string{}
	}
	maps.Copy(env, inv.env) // 执行器自己的开关优先于任务给的同名变量

	tail := &tailBuffer{}
	errLines := newLineWriter(func(line []byte) { s.logLine(string(line)) })
	errLines.long = s.longLine()
	var stdout io.Writer
	var outLines *lineWriter
	if inv.capture != nil {
		stdout = inv.capture
	} else {
		fn := inv.onLine
		if fn == nil {
			fn = func(line []byte) { s.logLine(string(line)) }
		}
		outLines = newLineWriter(fn)
		outLines.long = s.longLine()
		stdout = outLines
	}
	p, err := s.sb.start(command{
		name: s.task.RunID + "-" + strconv.Itoa(s.seq), dir: s.dir, args: inv.args, env: env,
		stdout: stdout, stderr: io.MultiWriter(tail, errLines),
	})
	if err != nil {
		return runResult{exit: -1}, &startError{err: err}
	}
	// forced 命令是被节点强制结束的（宽限期到、硬停止，或容器在客户端退出后还留着）。
	interrupted, forced := false, false
	select {
	case <-p.done:
	case <-s.intr:
		interrupted = true
		p.interrupt()
		select {
		case <-p.done:
			// 客户端退出不等于容器结束：还留着的容器由下面的 forceKill 结束，按强制结束算。
			forced = s.leftRunning(p)
		case <-s.clk.After(s.cfg.StopGrace):
			s.log.Error("executor did not stop within the grace period, killing it", "grace", s.cfg.StopGrace)
			forced = true
		case <-s.hard:
			forced = true
		}
		p.forceKill()
	case <-s.hard:
		interrupted, forced = true, true
		s.muteLogs() // 卡在写日志上的输出管道会拖住下面的强制结束
		p.forceKill()
	}
	if !interrupted && p.exitCode() != 0 && s.leftRunning(p) {
		// 运行时客户端自己退出了（被杀、与运行时断开），容器却还在跑、还在改云上资源：停掉它再收尾。
		forced = true
		s.stopLeftover(p)
	}
	if outLines != nil {
		outLines.flush()
	}
	errLines.flush()
	res := runResult{exit: p.exitCode(), errTail: tail.String(), started: true}
	res.killed = forced || p.signaled() || res.exit > 128
	if inv.mutates && res.killed {
		s.stateAtRisk = true
		s.log.Error("a command that writes state did not exit on its own: the executor may not have saved its last state", "exit", res.exit, "forced", forced)
	}
	if interrupted && res.exit != 0 {
		return res, errInterrupted
	}
	return res, nil
}

// leftRunning 命令的进程已经退出之后，它的容器是否还在运行。子进程方式下恒为假（进程即执行器）。
// 运行时答不上来时按「还在」处理：宁可多停一次、多标一次，也不把一个还在改云上资源的容器当成已经结束。
func (s *session) leftRunning(p *proc) bool {
	if p.lingers == nil {
		return false
	}
	alive, err := p.lingers()
	if err != nil {
		s.log.Error("could not confirm that the executor container is gone, treating it as still running", "error", err)
		return true
	}
	return alive
}

// stopLeftover 停掉客户端已退出、自己还在运行的容器：与运行被中断时同一条路——发一次中断，等它收尾至多
// StopGrace（节点硬停止则不再等），然后强制结束。
func (s *session) stopLeftover(p *proc) {
	s.log.Error("the container runtime client exited but the executor container is still running, stopping it", "grace", s.cfg.StopGrace)
	p.interrupt()
	start := s.clk.Now()
wait:
	for s.clk.Now().Sub(start) < s.cfg.StopGrace {
		if alive, err := p.lingers(); err == nil && !alive {
			break
		}
		select {
		case <-s.clk.After(s.tn.interruptRetry):
		case <-s.hard:
			break wait
		}
	}
	p.forceKill()
}

// ---------------------------------------------------------------------------
// 各类运行的流程
// ---------------------------------------------------------------------------

// execute 按运行类型走完流程，返回结束请求（尚未掩码失败原因，由 finish 统一处理）。
func (s *session) execute(ctx context.Context) *pc.FinishRequest {
	req := &pc.FinishRequest{RunID: s.task.RunID, LeaseToken: s.task.LeaseToken}
	// 记下这次运行用的执行镜像（按摘要固定）：事后能查出某次运行用的是哪一份 OpenTofu 与 provider。
	req.ExecutorImage = s.cfg.ContainerImage
	if err := s.prepare(ctx); err != nil {
		return s.end(req, pc.OutcomeError, err.Error())
	}
	switch s.task.Kind {
	case pc.RunPlan:
		return s.doPlan(req)
	case pc.RunCheck:
		return s.doCheck(req)
	case pc.RunSync:
		return s.doSync(req)
	case pc.RunValidate:
		return s.doValidate(req)
	case pc.RunDetach:
		return s.doDetach(req)
	default:
		return s.doApply(req)
	}
}

// end 填上结束方式与失败原因，并把原因归类（页面据此给出常见原因的说明；原文照留）。
func (s *session) end(req *pc.FinishRequest, outcome, errText string) *pc.FinishRequest {
	req.Outcome, req.Error = outcome, errText
	req.Result.ErrorCategory = failureCategory(errText)
	return req
}

// endErr 由命令的错误决定结束方式：静态检查不通过 → 已拒绝；被中断 → 已中断（附原因）；沙箱起不来 → 未能启动；
// 其余 → 执行器报错。
func (s *session) endErr(req *pc.FinishRequest, err error) *pc.FinishRequest {
	var se *startError
	var re *rejectError
	switch {
	case errors.As(err, &re):
		return s.rejected(req, re.violations)
	case errors.Is(err, errInterrupted):
		return s.end(req, pc.OutcomeInterrupted, s.interruptText())
	case errors.As(err, &se):
		return s.end(req, pc.OutcomeError, err.Error())
	}
	return s.end(req, pc.OutcomeErrored, err.Error())
}

func (s *session) interruptText() string {
	c, detail := s.cause()
	if detail != "" {
		return detail
	}
	return c.String()
}

// rejected 静态检查不通过。
func (s *session) rejected(req *pc.FinishRequest, violations []string) *pc.FinishRequest {
	req.Result.Violations = violations
	return s.end(req, pc.OutcomeRejected, fmt.Sprintf("static checks failed: %d violation(s)", len(violations)))
}

// initExecutor 初始化执行器。带豁免时再校验一遍配置：覆盖文件引用的资源或属性已不在模板里（模板升级之后）会让
// 配置加载失败，那样这个栈的每一次运行都会失败。此时丢弃全部豁免重新初始化，照常运行并在结果里写明——
// 宁可多报差异、让人看见豁免失效，也不让一条过时的豁免把栈卡死。
//
// 每次初始化之后、任何会启动 provider 的命令（含这里的 validate）之前，先核对实际装上的 provider 都在允许清单里
// （见 initChecked）；不在即返回 *rejectError，各类运行都经 endErr 以 OutcomeRejected 结束。
func (s *session) initExecutor(req *pc.FinishRequest) error {
	err := s.initChecked()
	if len(s.ex.waivers) == 0 {
		return err
	}
	if err == nil {
		err = s.ex.validate()
	}
	var se *startError
	var re *rejectError
	if err == nil || errors.Is(err, errInterrupted) || errors.As(err, &se) || errors.As(err, &re) {
		return err
	}
	if rmErr := os.Remove(filepath.Join(s.dir, moduleDirName, tofuWaiverFile)); rmErr != nil {
		return err
	}
	s.ex.waivers = nil
	s.logLine("==> waivers dropped: the configuration does not load with them; continuing without waivers")
	if again := s.initChecked(); again != nil {
		// 没有豁免也初始化不了：问题不在豁免，按原样报错。
		return again
	}
	req.Result.WaiversDropped = truncate(maskedError(s.mask, err.Error()), pc.MaxErrorLen)
	return nil
}

// initChecked 初始化执行器，随后核对实际解析到的 provider 来源都在任务下发的允许清单里。初始化只下载 provider、
// 不运行它；之后的 validate / plan / refresh / apply 都会把它启动起来，而计划 JSON 里的事后检查那时已经晚了
// （核对、同步、迁出、校验在退出码为 0 时根本不看计划 JSON）。清单之外的、或锁文件读不懂的，返回 *rejectError。
func (s *session) initChecked() error {
	if err := s.ex.init(); err != nil {
		return err
	}
	violations, err := s.ex.unlistedProviders(s.dir, s.task.AllowedProviders)
	if err != nil {
		violations = []string{truncate(maskedError(s.mask, "installed providers could not be verified: "+err.Error()), 300)}
	}
	if len(violations) > 0 {
		return &rejectError{violations: violations}
	}
	return nil
}

// readDrift 初始化之后的只读核对：读出实际与状态的差异（已去掉豁免的属性）。done 非 nil 表示出错或静态检查
// 不通过，应直接上报。
func (s *session) readDrift(req *pc.FinishRequest) (drift *pc.ChangeSet, done *pc.FinishRequest) {
	drift, violations, err := s.ex.drift(s.task.AllowedProviders)
	switch {
	case err != nil:
		return nil, s.endErr(req, err)
	case len(violations) > 0:
		return nil, s.rejected(req, violations)
	}
	return drift, nil
}

// checkDrift 只读核对，有差异即结束。返回 nil 表示没有差异、可以继续；否则是该直接上报的结束请求。
func (s *session) checkDrift(req *pc.FinishRequest) *pc.FinishRequest {
	drift, done := s.readDrift(req)
	switch {
	case done != nil:
		return done
	case !drift.Empty():
		req.Drift = drift
		return s.end(req, pc.OutcomeDrifted, "")
	}
	return nil
}

// sameDrift 两份差异是否相同（按摘要）。
func sameDrift(a, b *pc.ChangeSet) bool {
	if a.Empty() || b.Empty() {
		return a.Empty() && b.Empty()
	}
	da, _, err1 := digestOf(a)
	db, _, err2 := digestOf(b)
	return err1 == nil && err2 == nil && da == db
}

// doPlan 计划类：先只读核对，无差异才生成计划。回滚计划（Task.Revert）有差异也照常生成：这份计划就是要让实际
// 回到声明，读到的差异随结果上报，审批人看得到要被覆盖的带外改动。
func (s *session) doPlan(req *pc.FinishRequest) *pc.FinishRequest {
	if err := s.initExecutor(req); err != nil {
		return s.endErr(req, err)
	}
	seen, done := s.readDrift(req)
	if done != nil {
		return done
	}
	if !seen.Empty() {
		req.Drift = seen
		if !s.task.Revert {
			return s.end(req, pc.OutcomeDrifted, "")
		}
	}
	changed, err := s.ex.plan(s.task.Destroy)
	if err != nil {
		return s.endErr(req, err)
	}
	if !changed {
		return s.end(req, pc.OutcomeNoChanges, "")
	}
	view, err := s.ex.inspectPlan(s.task.AllowedProviders)
	switch {
	case err != nil:
		return s.endErr(req, err)
	case len(view.violations) > 0:
		return s.rejected(req, view.violations)
	case !sameDrift(view.drift, seen):
		// 两次刷新之间实际又变了：按有差异处理，不生成计划（回滚计划同样——它要覆盖的改动必须是人看到的那些）。
		req.Drift = view.drift
		return s.end(req, pc.OutcomeDrifted, "the actual resources changed again while the plan was being made")
	}
	file, err := readRegular(s.dir, tofuPlanFile, pc.MaxPlanFileBytes)
	if err != nil {
		return s.end(req, pc.OutcomeErrored, "read plan file: "+err.Error())
	}
	digest, size, err := digestOf(view.changes)
	if err != nil {
		return s.end(req, pc.OutcomeErrored, "change set digest: "+err.Error())
	}
	if size > pc.MaxChangeSetBytes {
		return s.end(req, pc.OutcomeErrored, fmt.Sprintf("change set exceeds %d bytes", pc.MaxChangeSetBytes))
	}
	sum := sha256.Sum256(file)
	req.ChangeSet, req.ChangeSetDigest = view.changes, digest
	req.PlanFile, req.PlanFileSHA256 = file, hex.EncodeToString(sum[:])
	req.Result.Counts = view.changes.Counts()
	return s.end(req, pc.OutcomeOK, "")
}

// doValidate 模板校验：初始化（不配置状态后端）后 validate。有错误级诊断即不通过（OutcomeRejected，诊断随结果上报）；
// 只有警告算通过。不读云、不写状态。
func (s *session) doValidate(req *pc.FinishRequest) *pc.FinishRequest {
	if err := s.initExecutor(req); err != nil {
		return s.endErr(req, err)
	}
	diags, err := s.ex.check()
	if err != nil {
		return s.endErr(req, err)
	}
	req.Result.Diagnostics = diags
	errs, warns := 0, 0
	for _, d := range diags {
		if d.Severity == "error" {
			errs++
		} else {
			warns++
		}
	}
	if errs > 0 {
		return s.end(req, pc.OutcomeRejected, fmt.Sprintf("validation failed: %d error(s), %d warning(s)", errs, warns))
	}
	if warns > 0 {
		s.logLine(fmt.Sprintf("==> validation passed with %d warning(s)", warns))
	}
	return s.end(req, pc.OutcomeOK, "")
}

// doDetach 迁出平台：把状态里的全部资源移出状态而不销毁（tofu state rm）。只写状态，不调用任何云接口。
// 开始改状态之后失败，状态里可能还剩一部分资源：由 core 把栈置为「需要核对」。
func (s *session) doDetach(req *pc.FinishRequest) *pc.FinishRequest {
	if err := s.initExecutor(req); err != nil {
		return s.endErr(req, err)
	}
	addresses, err := s.ex.stateAddresses()
	if err != nil {
		return s.endErr(req, err)
	}
	if len(addresses) > 0 {
		if s.interrupted() {
			return s.end(req, pc.OutcomeInterrupted, s.interruptText())
		}
		req.Applied = true
		if err := s.ex.forget(addresses); err != nil {
			if errors.Is(err, errNotStarted) {
				req.Applied = false // 第一条 state rm 没有启动：状态没动过
			}
			return s.endErr(req, err)
		}
	}
	req.Result.Detached = int32(min(len(addresses), 1<<30))
	return s.end(req, pc.OutcomeOK, "")
}

// doCheck 核对类：只做只读核对。
func (s *session) doCheck(req *pc.FinishRequest) *pc.FinishRequest {
	if err := s.initExecutor(req); err != nil {
		return s.endErr(req, err)
	}
	if done := s.checkDrift(req); done != nil {
		return done
	}
	return s.end(req, pc.OutcomeOK, "")
}

// applySink 执行期间的回调：进度事件进待上报缓冲；出现计划外动作立即中断。
func (s *session) applySink() applySink {
	return applySink{
		event:   s.emit,
		violate: func(detail string) { s.interrupt(causeViolation, detail) },
	}
}

// doSync 状态跟随实际：把实际值写进状态（经转发口），不改任何云上资源。
func (s *session) doSync(req *pc.FinishRequest) *pc.FinishRequest {
	if err := s.initExecutor(req); err != nil {
		return s.endErr(req, err)
	}
	out, err := s.ex.sync(s.applySink())
	return s.applyResult(req, out, err)
}

// doApply 执行类：核对计划文件摘要 → 从计划文件重新导出变更集并与审批时的摘要比对 → 静态检查 → 只读核对 →
// 执行。前面任何一步对不上都不动手。
func (s *session) doApply(req *pc.FinishRequest) *pc.FinishRequest {
	plan := s.task.Plan
	if plan == nil || len(plan.File) == 0 {
		return s.end(req, pc.OutcomeError, "apply task carries no plan")
	}
	if len(plan.File) > pc.MaxPlanFileBytes {
		return s.end(req, pc.OutcomeError, "plan file exceeds the size limit")
	}
	if sum := sha256.Sum256(plan.File); hex.EncodeToString(sum[:]) != plan.FileSHA256 {
		return s.end(req, pc.OutcomeStale, "plan file does not match its digest")
	}
	if err := writePrivate(s.ex.planFilePath(s.dir), plan.File); err != nil {
		return s.end(req, pc.OutcomeError, "write plan file: "+err.Error())
	}
	if err := s.initExecutor(req); err != nil {
		return s.endErr(req, err)
	}
	view, err := s.ex.inspectPlan(s.task.AllowedProviders)
	if err != nil {
		return s.endErr(req, err)
	}
	digest, _, err := digestOf(view.changes)
	if err != nil {
		return s.end(req, pc.OutcomeErrored, "change set digest: "+err.Error())
	}
	if digest != plan.ChangeSetDigest {
		return s.end(req, pc.OutcomeStale, "the change set derived from the plan file does not match the approved digest")
	}
	if len(view.violations) > 0 {
		return s.rejected(req, view.violations)
	}
	if done := s.checkBeforeApply(req, plan); done != nil {
		return done
	}
	if s.interrupted() {
		return s.end(req, pc.OutcomeInterrupted, s.interruptText())
	}
	req.Applied = true
	out, err := s.ex.apply(view.changes, s.applySink())
	var se *startError
	if errors.As(err, &se) || errors.Is(err, errNotStarted) {
		// 执行命令根本没有启动：沙箱起不来，或中断恰好落在上面的检查与命令启动之间。
		req.Applied = false
	}
	req = s.applyResult(req, out, err)
	if req.Outcome == pc.OutcomeStale {
		req.Applied = false // 执行器在动手之前就认定计划已过期
	}
	return req
}

// checkBeforeApply 执行前的只读核对。普通计划：有任何差异都不执行。回滚计划（带 DriftDigest）：此刻读到的差异
// 必须与生成计划时的那一份完全相同——多了，是审批之后又出现了没人看过的带外改动；少了或没了，是有人已经在
// 平台之外改回去，计划文件里的动作已经不对。两种都不执行。
func (s *session) checkBeforeApply(req *pc.FinishRequest, plan *pc.TaskPlan) *pc.FinishRequest {
	drift, done := s.readDrift(req)
	if done != nil {
		return done
	}
	if plan.DriftDigest == "" {
		if !drift.Empty() {
			req.Drift = drift
			return s.end(req, pc.OutcomeDrifted, "")
		}
		return nil
	}
	if drift.Empty() {
		return s.end(req, pc.OutcomeStale, "the out-of-band changes this plan was made to revert are gone")
	}
	digest, _, err := digestOf(drift)
	switch {
	case err != nil:
		return s.end(req, pc.OutcomeErrored, "drift digest: "+err.Error())
	case digest != plan.DriftDigest:
		req.Drift = drift
		return s.end(req, pc.OutcomeDrifted, "the out-of-band changes differ from the ones this plan was approved to revert")
	}
	return nil
}

// applyResult 把执行 / 状态同步的结果翻译成结束请求。
func (s *session) applyResult(req *pc.FinishRequest, out applyOutcome, err error) *pc.FinishRequest {
	req.Result.Counts = out.counts
	for _, f := range out.failures {
		// 归类看的是打码后的原因：打码只是把凭据换成占位，不影响报错里的错误码与关键词。
		message := maskedError(s.mask, f.Message)
		req.Result.Failures = append(req.Result.Failures, pc.ResourceFailure{
			Address: f.Address, Message: message, Category: failureCategory(message),
		})
	}
	errText := out.errText
	if errText == "" && len(out.failures) > 0 {
		errText = fmt.Sprintf("%d resource(s) failed, first: %s: %s", len(out.failures), out.failures[0].Address, out.failures[0].Message)
	}
	var se *startError
	c, detail := s.cause()
	switch {
	case c == causeViolation:
		// 计划外动作：无论执行器最后怎么退出，都按已中断上报并写明原因。
		return s.end(req, pc.OutcomeInterrupted, strings.TrimSpace(detail+"; "+errText))
	case errors.As(err, &se):
		return s.end(req, pc.OutcomeError, err.Error())
	case err == nil && out.exit == 0:
		return s.end(req, pc.OutcomeOK, "")
	case out.stale:
		return s.end(req, pc.OutcomeStale, errText)
	case errors.Is(err, errInterrupted):
		return s.end(req, pc.OutcomeInterrupted, strings.TrimSuffix(s.interruptText()+"; "+errText, "; "))
	}
	if errText == "" {
		errText = fmt.Sprintf("executor failed (exit code %d)", out.exit)
	}
	s.end(req, pc.OutcomeErrored, errText)
	if req.Result.ErrorCategory == "" && len(req.Result.Failures) > 0 {
		// 整体没有可归类的原因文本时，沿用第一个失败资源的归类。
		req.Result.ErrorCategory = req.Result.Failures[0].Category
	}
	return req
}

// digestOf 变更集（已规范化）的摘要与序列化后的字节数。
func digestOf(cs *pc.ChangeSet) (digest string, size int, err error) {
	if digest, err = cs.Digest(); err != nil {
		return "", 0, err
	}
	b, err := json.Marshal(cs)
	if err != nil {
		return "", 0, err
	}
	return digest, len(b), nil
}

// ---------------------------------------------------------------------------
// 收尾：报结束、安顿最终状态
// ---------------------------------------------------------------------------

// backoff 第 n 次失败后的等待：从 retryBase 翻倍到 retryMax。
func (s *session) backoff(failures int) time.Duration {
	return min(s.tn.retryBase<<min(max(failures-1, 0), 10), s.tn.retryMax)
}

// sleep 等 d；节点硬停止返回 false。
func (s *session) sleep(d time.Duration) bool {
	select {
	case <-s.clk.After(d):
		return true
	case <-s.hard:
		return false
	}
}

// underLease 在持续续租的情况下执行 fn（收尾阶段：安顿最终状态、报结束）。
//
// 周期上报在运行结束时已经停了，而未采纳状态的上传可以重试几分钟，一次结束请求可以带着几十兆的计划文件、
// 重试也可以持续数分钟。这期间不续租，租约到期后引擎的清扫会把一次已经做完的运行记成「结果未知」并围栏整个栈。
func (s *session) underLease(ctx context.Context, fn func()) {
	done := make(chan struct{})
	var wg sync.WaitGroup
	// 续租 goroutine：done 关闭（fn 返回）、ctx 取消或租约失效即结束。
	wg.Go(func() { s.keepLease(ctx, done) })
	defer func() {
		close(done)
		wg.Wait()
	}()
	fn()
}

// finish 在续租的情况下报结束（见 underLease、reportFinish）。
func (s *session) finish(ctx context.Context, req *pc.FinishRequest) {
	s.underLease(ctx, func() { s.reportFinish(ctx, req) })
}

// reportFinish 报结束（引擎侧幂等）：一直重试到成功、租约失效、连续被判不可重试，或超过时限。调用方负责续租。
func (s *session) reportFinish(ctx context.Context, req *pc.FinishRequest) {
	req.Error = maskedError(s.mask, req.Error)
	start := s.clk.Now()
	rejected := 0
	for failures := 1; ; failures++ {
		err := s.eng.finish(ctx, req)
		switch {
		case err == nil:
			s.log.Info("run finished", "outcome", req.Outcome, "applied", req.Applied)
			return
		case errors.Is(err, errLeaseLost):
			s.log.Warn("finish rejected: run lease lost", "outcome", req.Outcome, "applied", req.Applied)
			return
		case permanent(err):
			if rejected++; rejected >= finishGiveUp {
				s.log.Error("finish report abandoned: the engine keeps rejecting it", "error", err, "outcome", req.Outcome, "applied", req.Applied)
				return
			}
			if rejected == 1 && contentRejected(err) {
				// 引擎认定这份结束请求的内容不合法（变更集或差异超限、含不被接受的字符）：原样重发不会好转，最后
				// 只会被租约清扫记成「结果未知」并围栏整个栈，真实原因也丢了。改报一份不带大字段的失败结束。
				s.log.Error("finish report rejected by the engine, reporting a plain failure instead", "error", err, "outcome", req.Outcome, "applied", req.Applied)
				req = plainFailure(req, err)
			}
		}
		if failures == 1 {
			s.log.Error("finish report failed, retrying", "error", err)
		}
		if s.clk.Now().Sub(start) >= s.tn.finishTimeout || !s.sleep(s.backoff(failures)) {
			s.log.Error("finish report abandoned", "error", err, "outcome", req.Outcome, "applied", req.Applied)
			return
		}
	}
}

// contentRejected 引擎是否因请求内容而拒绝（400 / 413 / 422）；令牌被拒、节点停用不算——换内容也没有用。
func contentRejected(err error) bool {
	if errors.Is(err, errRejected) {
		return true
	}
	var se *statusError
	return errors.As(err, &se) && (se.code == http.StatusBadRequest || se.code == http.StatusRequestEntityTooLarge)
}

// plainFailure 结束请求被引擎拒绝后改报的那一份：只留运行身份、是否已经动手、执行镜像与原因，结束方式记为
// 执行器报错。Applied 原样保留——已经动过手的执行，栈要按「部分完成」处理，不能因为上报失败而被当成没动过。
func plainFailure(req *pc.FinishRequest, cause error) *pc.FinishRequest {
	reason := fmt.Sprintf("the engine rejected the finish report (%v); the run had ended as %q", cause, req.Outcome)
	if req.Error != "" {
		reason += ": " + req.Error
	}
	out := &pc.FinishRequest{
		RunID: req.RunID, LeaseToken: req.LeaseToken, Outcome: pc.OutcomeErrored, Applied: req.Applied,
		Error: truncate(reason, pc.MaxErrorLen), ExecutorImage: req.ExecutorImage,
	}
	// 「状态可能不是最新」同样原样保留：它决定栈要不要被置为需要核对。
	out.Result.StateAtRisk = req.Result.StateAtRisk
	return out
}

// keepLease 收尾期间（安顿最终状态、报结束）的续租：每 lease/4 发一次不带内容的上报，直到 done 关闭、节点硬停止或租约失效。
// 只为续租：应答里的停止要求与确认序号都不再有意义（执行已经结束），失败了下一轮再发。
func (s *session) keepLease(ctx context.Context, done <-chan struct{}) {
	for {
		select {
		case <-done:
			return
		case <-ctx.Done():
			return
		case <-s.clk.After(s.lease / 4):
		}
		_, err := s.eng.report(ctx, &pc.ReportRequest{RunID: s.task.RunID, LeaseToken: s.task.LeaseToken})
		if errors.Is(err, errLeaseLost) {
			// 租约已失效，或结束请求刚刚被接受（已结束的运行不再续租）：两种情况都不必再发。
			return
		}
	}
}

// settleState 安顿没写进引擎的最终状态：优先取执行器留在工作目录里的那份（它是完整的最终状态），否则取转发口
// 记下的最后一次失败写入。上传为未采纳状态，有限期重试；仍然失败就挪进隔离目录并记 ERROR。
// 最终状态绝不悄悄删除：连隔离目录都写不进去时保留会话目录。
//
// unsettled 报告是否存在「没被引擎接受为状态版本的最终状态」——无论它随后上传成功、进了隔离目录还是留在会话
// 目录里：引擎里当前的状态版本都不是执行器最后的状态。调用方须在续租的情况下调用（上传可以重试几分钟）。
//
// 执行器留下的文件经 readRegular 读：容器里的代码可以把它换成指向宿主文件的符号链接，照着读会把宿主上的文件
// 当成状态传给引擎。不是普通文件的不读、不挪，保留会话目录等人处理。
func (s *session) settleState(ctx context.Context) (unsettled bool) {
	if !s.madeDir {
		return false
	}
	body, err := readRegular(s.dir, s.ex.finalStateRel(), pc.MaxStateBytes)
	switch {
	case err == nil:
		unsettled = true
	case errors.Is(err, os.ErrNotExist):
	case errors.Is(err, errNotRegular):
		s.log.Error("final state left by the executor is not a regular file, refusing to read or move it", "error", err)
		s.keepDir = true
		unsettled = true
	case errors.Is(err, errFileTooLarge):
		s.log.Error("final state left by the executor exceeds the size limit, quarantining it", "error", err)
		s.quarantineFile(s.ex.finalStatePath(s.dir))
		return true
	default:
		s.log.Error("read final state left by the executor failed, quarantining it", "error", err)
		s.quarantineFile(s.ex.finalStatePath(s.dir))
		return true
	}
	if len(body) == 0 && s.proxy != nil {
		body = s.proxy.unsavedState()
	}
	if len(body) == 0 {
		return unsettled
	}
	if err := s.uploadPending(ctx, body); err != nil {
		s.log.Error("pending state upload failed, quarantining the final state", "error", err, "bytes", len(body))
		s.quarantine(body)
		return true
	}
	s.log.Warn("final state uploaded as pending state: it was not accepted as a state version", "bytes", len(body))
	return true
}

// uploadPending 上传未采纳状态：可重试的错误按退避重试至多 pendingTimeout。
func (s *session) uploadPending(ctx context.Context, body []byte) error {
	start := s.clk.Now()
	for failures := 1; ; failures++ {
		err := s.eng.putPendingState(ctx, s.id, body)
		if err == nil || errors.Is(err, errLeaseLost) || permanent(err) {
			return err
		}
		if s.clk.Now().Sub(start) >= s.tn.pendingTimeout || !s.sleep(s.backoff(failures)) {
			return err
		}
	}
}

// quarantine 把一份最终状态写进隔离目录；写不进去就落在会话目录里并保留该目录。
func (s *session) quarantine(body []byte) {
	name, err := quarantineWrite(s.cfg.WorkDir, s.task.RunID, body)
	if err == nil {
		s.log.Error("final state quarantined: review it and adopt it manually", "file", name)
		return
	}
	s.log.Error("quarantine failed", "error", err)
	s.keepDir = true
	if err := writePrivate(filepath.Join(s.dir, pendingStateName), body); err != nil && !errors.Is(err, os.ErrExist) {
		s.log.Error("could not keep the final state in the session dir either", "error", err)
	}
}

// quarantineFile 把会话目录里的一份最终状态文件挪进隔离目录；挪不动（含它不是普通文件）就保留会话目录。
func (s *session) quarantineFile(file string) {
	name, err := quarantineMove(s.cfg.WorkDir, s.task.RunID, file)
	if err != nil {
		s.log.Error("quarantine failed", "error", err)
		s.keepDir = true
		return
	}
	s.log.Error("final state quarantined: review it and adopt it manually", "file", name)
}
