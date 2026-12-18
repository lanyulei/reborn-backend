package runner

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lanyulei/reborn/backend/kit/idgen"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// claimBackoffMax 领取失败后的退避上限。
const claimBackoffMax = 30 * time.Second

// deps 节点级的共享依赖：节点与它的每个会话各持一份（会话的 log 另带运行 ID）。
type deps struct {
	cfg Config
	tn  tuning
	eng *client
	sb  sandbox
	clk clock
	log *slog.Logger
	// heavy 节点级的大对象名额（容量 = min(Capacity, maxHeavySessions)）：会话在缓冲并解码执行器的大段 JSON
	// 输出（show -json 至多 128MiB，解码后还要再占一份）期间占一个，同时处在这一阶段的会话数因此有上限，
	// 不随 Capacity 线性放大内存峰值。各会话共用同一个通道；nil = 不限。
	heavy chan struct{}
}

// maxHeavySessions 同一节点上同时处在大对象阶段的会话数上限。
const maxHeavySessions = 2

// Runner 执行节点：心跳循环 + 领取循环 + 每个运行一组 goroutine。Start / Stop 的形状与 kratos 的
// transport.Server 一致，可直接挂进进程骨架。
type Runner struct {
	deps
	version string

	// enabled 最近一次心跳得到的启用状态；从未成功心跳时为 false（不领取）。
	enabled atomic.Bool
	// draining 节点正在排空：不再领取，心跳带 Draining。
	draining atomic.Bool
	// beat 请求立即心跳一次（开始排空时）。容量 1。
	beat chan struct{}

	// mu 保护 sessions、cancel、hard、done、stopped、lock。不变式：sessions 里是已领取、尚未收尾完的运行。
	mu       sync.Mutex
	sessions map[string]*session
	cancel   context.CancelFunc // 停止领取循环
	hard     context.CancelFunc // 硬停止：放弃在途运行的一切等待
	done     chan struct{}      // Start 返回后关闭
	wg       sync.WaitGroup     // 在途运行
	lock     *os.File           // 工作目录的独占锁
	// stopped Stop 已到达。先于 Start 到达时靠它让 Start 立即返回。
	stopped bool
}

// New 校验配置并构造执行节点。agentVersion 随心跳上报，空则报 dev。错误信息不含接入令牌。
func New(cfg Config, agentVersion string, logger *slog.Logger) (*Runner, error) {
	if logger == nil {
		return nil, errors.New("runner: logger is required")
	}
	cfg.applyDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if cfg.plaintextEngine() {
		// 不拒绝启动（内网、同机容器网络里确有这样部署的），但要让人看得见：接入令牌、云凭据、状态文件都走这条连接。
		logger.Warn("the engine url is plain http to a non-loopback host: the runner token, cloud credentials and state files travel unencrypted; use https")
	}
	eng, err := newClient(&cfg)
	if err != nil {
		return nil, err
	}
	if agentVersion == "" {
		agentVersion = devVersion
	}
	tn := defaultTuning()
	r := &Runner{
		deps: deps{
			cfg: cfg, tn: tn, eng: eng, clk: realClock{}, log: logger,
			heavy: make(chan struct{}, max(1, min(cfg.Capacity, maxHeavySessions))),
		},
		version: agentVersion, beat: make(chan struct{}, 1), sessions: map[string]*session{},
	}
	if cfg.AllowNoContainer {
		logger.Warn("runner runs the executor WITHOUT a container: module code and providers run as this user with no isolation (development only)")
		r.sb = newProcessSandbox(&r.cfg)
	} else {
		r.sb = newContainerSandbox(&r.cfg, tn.interruptRetry, logger)
	}
	return r, nil
}

// running 在途运行数。
func (r *Runner) running() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.sessions)
}

// Start 阻塞运行直至 Stop 完成。Stop 已先到达则立即返回。
func (r *Runner) Start(ctx context.Context) error {
	// 循环与运行的 ctx 都脱离调用方的启动 ctx：停止由 Stop 编排（先停领取，再等运行）。
	base := context.WithoutCancel(ctx)
	loopCtx, cancel := context.WithCancel(base)
	hardCtx, hard := context.WithCancel(base)
	done := make(chan struct{})
	r.mu.Lock()
	if r.stopped || r.done != nil {
		started := r.done != nil
		r.mu.Unlock()
		cancel()
		hard()
		if started {
			return errors.New("runner: already started")
		}
		return nil
	}
	r.cancel, r.hard, r.done = cancel, hard, done
	r.mu.Unlock()
	defer close(done)
	defer hard()
	defer cancel()

	if err := r.prepareWorkDir(loopCtx); err != nil {
		return err
	}
	r.log.Info("runner started", "engine", r.cfg.EngineURL, "capacity", r.cfg.Capacity, "work_dir", r.cfg.WorkDir,
		"version", r.version, "container", !r.cfg.AllowNoContainer)
	hbDone := make(chan struct{})
	// 心跳 goroutine：hardCtx 取消即结束（停止领取之后仍要心跳，引擎才看得到在途运行数与排空状态）。
	go func() {
		defer close(hbDone)
		r.heartbeatLoop(hardCtx)
	}()
	r.claimLoop(loopCtx, hardCtx)
	// 领取已停：等在途运行收尾（Stop 负责等待期与中断），再停心跳。
	r.wg.Wait()
	hard()
	<-hbDone
	r.log.Info("runner stopped")
	return nil
}

// Stop 排空并停止：不再领取、心跳带排空标记 → 等在途运行自行结束至多 DrainTimeout → 向剩下的运行的执行器
// 发中断，等它们收尾 StopGrace + 收尾时长 → 硬停止。节点升级不会在排空等待期之内打断执行中的运行。
//
// 每一段都按配置自己计时，不看传入 ctx 的时限：上层应把停机总时限设成 Config.StopTimeout。
// 幂等；先于 Start 到达时记下来，让之后的 Start 立即返回。
func (r *Runner) Stop(_ context.Context) error {
	r.mu.Lock()
	cancel, hard, done := r.cancel, r.hard, r.done
	r.stopped = true
	r.mu.Unlock()
	if cancel == nil {
		return nil
	}
	r.draining.Store(true)
	cancel()
	signal(r.beat)
	if n := r.running(); n > 0 {
		r.log.Info("runner draining: waiting for running sessions to finish on their own", "sessions", n, "drain_timeout", r.cfg.DrainTimeout)
	}
	if waitDone(done, r.cfg.DrainTimeout) {
		return nil
	}
	r.mu.Lock()
	for _, s := range r.sessions {
		s.interrupt(causeShutdown, "")
	}
	n := len(r.sessions)
	r.mu.Unlock()
	r.log.Warn("runner stopping: drain timeout reached, interrupting running sessions", "sessions", n, "stop_grace", r.cfg.StopGrace)
	if waitDone(done, r.cfg.StopGrace+r.tn.finalizeSlack) {
		return nil
	}
	r.log.Error("runner stopping: sessions did not finalize in time, forcing stop")
	hard()
	<-done
	return nil
}

// waitDone 等 done 关闭，至多 d。
func waitDone(done <-chan struct{}, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-done:
		return true
	case <-t.C:
		return false
	}
}

// prepareWorkDir 建工作目录并收拾上次进程崩溃（或被强杀）留下的东西：先让残留的执行器容器收尾并结束，
// 再把残留会话目录里的最终状态挪进隔离目录，最后删目录（其中有变量取值与计划文件）。
// 工作目录由一个节点进程独占。
func (r *Runner) prepareWorkDir(ctx context.Context) error {
	if err := os.MkdirAll(r.cfg.WorkDir, 0o700); err != nil {
		return fmt.Errorf("runner: create work dir: %w", err)
	}
	// 独占锁（进程退出即释放）：第二个节点进程用同一个工作目录启动，会把第一个的在途运行当成残留收拾掉。
	lock, err := os.OpenFile(filepath.Join(r.cfg.WorkDir, ".lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("runner: open work dir lock: %w", err)
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lock.Close()
		return fmt.Errorf("runner: work dir %s is in use by another runner process: %w", r.cfg.WorkDir, err)
	}
	r.mu.Lock()
	r.lock = lock // 持有到进程退出
	r.mu.Unlock()

	if n := r.sb.reap(ctx, r.cfg.StopGrace); n > 0 {
		r.log.Error("executors left by a previous runner process were stopped; their runs ended with an unknown result", "executors", n)
	}
	entries, err := os.ReadDir(r.cfg.WorkDir)
	if err != nil {
		return fmt.Errorf("runner: read work dir: %w", err)
	}
	for _, e := range entries {
		if !e.IsDir() || !idgen.IsUUID(e.Name()) {
			continue
		}
		dir := filepath.Join(r.cfg.WorkDir, e.Name())
		if !r.rescueStates(dir, e.Name()) {
			continue // 最终状态没挪走：目录留着，下次启动再试
		}
		if err := os.RemoveAll(dir); err != nil {
			return fmt.Errorf("runner: remove stale session dir: %w", err)
		}
		r.log.Warn("removed stale session dir left by a previous run", "dir", e.Name())
	}
	return nil
}

// rescueStates 把残留会话目录里的最终状态（执行器留下的，或上次没能隔离的）挪进隔离目录。
// 返回 false 表示有状态没能挪走，目录不能删。
func (r *Runner) rescueStates(dir, runID string) bool {
	ok := true
	for _, name := range []string{filepath.Join(dir, moduleDirName, tofuErroredState), filepath.Join(dir, pendingStateName)} {
		// Lstat：残留目录里的东西是上次的容器留下的，可以是指向宿主文件的符号链接——不跟过去；不是普通文件的由
		// quarantineMove 拒绝，目录留着等人处理。
		if _, err := os.Lstat(name); err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				r.log.Error("stat state left by a previous run failed", "run_id", runID, "error", err)
				ok = false
			}
			continue
		}
		dst, err := quarantineMove(r.cfg.WorkDir, runID, name)
		if err != nil {
			r.log.Error("quarantine of a final state left by a previous run failed", "run_id", runID, "error", err)
			ok = false
			continue
		}
		r.log.Error("final state left by a previous run quarantined: review it and adopt it manually", "run_id", runID, "file", dst)
	}
	return ok
}

// heartbeatLoop 周期心跳并记下引擎答复的启用状态。心跳失败保持上一次的状态。
func (r *Runner) heartbeatLoop(ctx context.Context) {
	t := time.NewTicker(r.cfg.HeartbeatInterval)
	defer t.Stop()
	failures := 0
	for {
		resp, err := r.eng.heartbeat(ctx, &pc.HeartbeatRequest{
			AgentVersion: r.version, Hostname: r.cfg.Hostname,
			Capacity: int32(r.cfg.Capacity), Running: int32(r.running()), //nolint:gosec // 并发数为个位到两位数
			Draining: r.draining.Load(), ContractVersion: pc.ContractVersion,
		})
		switch {
		case err == nil:
			if failures > 0 {
				r.log.Info("heartbeat recovered", "failures", failures)
			}
			failures = 0
			if was := r.enabled.Swap(resp.Enabled); was != resp.Enabled {
				r.log.Info("runner enabled state changed", "enabled", resp.Enabled)
			}
		case ctx.Err() != nil:
			return
		default:
			if errors.Is(err, errUnauthorized) || errors.Is(err, errDisabled) {
				// 令牌被拒或节点已停用：不再领取；在途运行照常进行。
				r.enabled.Store(false)
			}
			if failures++; failures == 1 || failures%30 == 0 {
				r.log.Error("heartbeat failed", "error", err, "failures", failures)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-r.beat:
		}
	}
}

// claimLoop 周期领取：有空位、未在排空且最近一次心跳说节点已启用才领取，领到即起一个运行。
// loopCtx 取消即停止领取；运行跑在 hardCtx 上。
func (r *Runner) claimLoop(loopCtx, hardCtx context.Context) {
	failures := 0
	for {
		wait := r.cfg.PollInterval
		if failures > 0 {
			wait = min(r.cfg.PollInterval<<min(failures, 5), claimBackoffMax)
		}
		select {
		case <-loopCtx.Done():
			return
		case <-time.After(wait):
		}
		for loopCtx.Err() == nil && !r.draining.Load() && r.enabled.Load() && r.running() < r.cfg.Capacity {
			// 领取请求不随 loopCtx 取消：请求已发出而应答被丢弃，引擎那边的运行就成了没人跑的「执行中」。
			task, err := r.eng.claim(hardCtx)
			if errors.Is(err, errDisabled) || errors.Is(err, errUnauthorized) {
				r.enabled.Store(false)
				r.log.Info("runner is disabled or its token was rejected, claiming paused")
				break
			}
			if err != nil {
				if failures++; failures == 1 || failures%30 == 0 {
					r.log.Error("claim failed", "error", err, "failures", failures)
				}
				break
			}
			failures = 0
			if task == nil {
				break
			}
			r.launch(hardCtx, task)
		}
	}
}

// launch 登记并启动一个运行。同一运行 ID 已在本节点运行（不应出现）时不重复启动。
// 运行 ID、领取令牌或类型不合法的任务直接丢弃：没法为它建目录，也没法拿一个假 ID 去报结束——
// 引擎那边按租约到期处理。
func (r *Runner) launch(ctx context.Context, task *pc.Task) {
	s, err := newSession(r.deps, task, ctx.Done())
	if err != nil {
		r.log.Error("claimed task dropped", "error", err, "run_id_len", len(task.RunID), "kind_len", len(task.Kind))
		return
	}
	r.mu.Lock()
	if _, dup := r.sessions[task.RunID]; dup {
		r.mu.Unlock()
		r.log.Error("claimed a run that is already running here, ignored", "run_id", task.RunID)
		return
	}
	r.sessions[task.RunID] = s
	r.wg.Add(1)
	r.mu.Unlock()
	r.log.Info("run claimed", "run_id", task.RunID, "kind", task.Kind, "stack_id", task.StackID, "destroy", task.Destroy)
	// 运行 goroutine：run 在收尾完成或硬停止后返回。数量受 Capacity 约束（领取前检查在途数）。
	go func() {
		defer r.wg.Done()
		defer func() {
			r.mu.Lock()
			delete(r.sessions, task.RunID)
			r.mu.Unlock()
		}()
		s.run(ctx)
	}()
}
